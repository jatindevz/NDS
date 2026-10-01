import net from 'node:net';
import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import request from 'supertest';
import type { Express } from 'express';
import { Queue, type Job, type Worker } from 'bullmq';
import type { Pool } from 'pg';
import type { Redis } from 'ioredis';
import { buildLogger } from '../../src/lib/logger.js';
import { createRedisClient } from '../../src/lib/redis.js';
import { createDbPool, closeDbPool, asQueryRunner } from '../../src/db/client.js';
import { runMigrations } from '../../src/db/migrate.js';
import { createApp } from '../../src/api/server.js';
import { createNotificationsWorker } from '../../src/worker/notifications-worker.js';
import { createPgJobsStore } from '../../src/db/jobs.repository.js';
import type { HandlerRegistry } from '../../src/worker/handlers.js';
import type { QueryRunner } from '../../src/db/jobs.repository.js';

/**
 * NFR4 acceptance test, end to end through the REAL stack:
 *
 *   POST /jobs → insert (pg) → enqueue (BullMQ) → worker fails twice →
 *   succeeds on attempt 3 → status writer mirrors everything →
 *   GET /jobs/:id shows { status: completed, attempts: 3 }
 *
 * No layer is faked: real express app, real pg store, real queue, real
 * backoff, real poison/DLQ routing. Only the delivery channel is a counting
 * stub (the provider clients have their own suites).
 */
const logger = buildLogger({ level: 'fatal', pretty: false });
const REDIS_URL = process.env.TEST_REDIS_URL ?? 'redis://:nds_dev_password@localhost:6379';
const DATABASE_URL =
  process.env.TEST_DATABASE_URL ?? 'postgres://postgres:postgres@localhost:5432/nds';
const AUTH = { authorization: 'Bearer test-key-1234567890' };

async function isPortOpen(host: string, port: number, timeoutMs = 1_000): Promise<boolean> {
  return new Promise((resolve) => {
    const socket = new net.Socket();
    socket.setTimeout(timeoutMs, () => {
      socket.destroy();
      resolve(false);
    });
    socket.once('connect', () => {
      socket.destroy();
      resolve(true);
    });
    socket.once('error', () => resolve(false));
    socket.connect(port, host);
  });
}

const redisUp = await isPortOpen(new URL(REDIS_URL).hostname, Number(new URL(REDIS_URL).port || 6379));
const dbUp = await isPortOpen(new URL(DATABASE_URL).hostname, Number(new URL(DATABASE_URL).port || 5432));

type CapturedEvent = { event: 'completed' | 'failed'; job: Job; err?: Error };

function captureEvents(worker: Worker): {
  waitFor(event: 'completed' | 'failed', jobId: string, timeoutMs?: number): Promise<CapturedEvent>;
} {
  const events: CapturedEvent[] = [];
  let notify: (() => void) | undefined;
  worker.on('completed', (job) => {
    events.push({ event: 'completed', job });
    notify?.();
  });
  worker.on('failed', (job, err) => {
    if (!job) return;
    events.push({ event: 'failed', job, err });
    notify?.();
  });
  return {
    waitFor(event, jobId, timeoutMs = 15_000) {
      const matches = (e: CapturedEvent) => e.event === event && String(e.job.id) === jobId;
      const existing = events.find(matches);
      if (existing) return Promise.resolve(existing);
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`timed out waiting for ${event} on ${jobId}`)), timeoutMs);
        notify = () => {
          const match = events.find(matches);
          if (match) {
            clearTimeout(timer);
            resolve(match);
          }
        };
      });
    },
  };
}

describe.skipIf(!redisUp || !dbUp)('NFR4: full-stack delivery with retries, status, and DLQ', () => {
  let pool: Pool;
  let db: QueryRunner;
  let client: Redis;
  let app: Express;
  const workers: Worker[] = [];

  beforeAll(async () => {
    await runMigrations({ databaseUrl: DATABASE_URL, logger });
    pool = createDbPool({ databaseUrl: DATABASE_URL, logger });
    db = asQueryRunner(pool);
    client = await createRedisClient({ url: REDIS_URL, connectTimeoutMs: 3_000, logger });
    app = createApp({
      config: { apiKey: 'test-key-1234567890' },
      db: pool,
      redis: client,
      logger,
    });
  });

  afterAll(async () => {
    for (const w of workers) await w.close().catch(() => {});
    await new Queue('notifications', { connection: client })
      .obliterate({ force: true })
      .catch(() => {});
    await client?.quit().catch(() => client?.disconnect());
    await closeDbPool(pool);
  });

  /**
   * Starts a worker with the given handler for exactly one test. Status
   * writes go through the REAL createPgJobsStore — that is the point.
   */
  function startWorker(registry: HandlerRegistry): { worker: Worker; captured: ReturnType<typeof captureEvents> } {
    const worker = createNotificationsWorker({
      connection: client,
      registry,
      logger,
      concurrency: 2,
      store: createPgJobsStore(db),
    });
    workers.push(worker);
    return { worker, captured: captureEvents(worker) };
  }

  /** Status writes are async relative to queue events — poll the row. */
  async function waitForRow(jobId: string, status: string, timeoutMs = 10_000) {
    const started = Date.now();
    for (;;) {
      const { rows } = await db.query('select * from jobs where id = $1', [jobId]);
      if (rows[0]?.status === status) return rows[0];
      if (Date.now() - started > timeoutMs) {
        throw new Error(`row ${jobId} never reached '${status}' (at '${String(rows[0]?.status)}')`);
      }
      await new Promise((r) => setTimeout(r, 25));
    }
  }

  it('fails twice, succeeds on attempt 3, and GET /jobs/:id shows completed with attempts 3', async () => {
    let handlerCalls = 0;
    const { worker, captured } = startWorker({
      email: async () => {
        handlerCalls += 1;
        if (handlerCalls < 3) throw new Error('transient provider outage (NFR4 mock)');
      },
    });

    // 1. Enqueue through the real API (auth, validation, idempotent insert).
    const key = `nfr4-${randomUUID()}`;
    const post = await request(app)
      .post('/jobs')
      .set(AUTH)
      .send({
        type: 'email',
        payload: { to: 'user@example.com', subject: 'NFR4', body: 'retry me' },
        idempotency_key: key,
      });
    expect(post.status).toBe(201);
    const jobId = post.body.id as string;

    // 2. The queue machinery retries for real (capped exponential backoff).
    const { job } = await captured.waitFor('completed', jobId, 25_000);
    expect(job.attemptsMade).toBe(3);
    expect(handlerCalls).toBe(3);

    // 3. The status writer mirrors every transition into postgres.
    const row = await waitForRow(jobId, 'completed');
    expect(row.attempts).toBe(3);
    expect(row.last_error).toBeNull();

    // 4. NFR4 acceptance: the API exposes exactly that.
    const get = await request(app).get(`/jobs/${jobId}`).set(AUTH);
    expect(get.status).toBe(200);
    expect(get.body.status).toBe('completed');
    expect(get.body.attempts).toBe(3);
    expect(get.body.max_attempts).toBe(5);
    expect(get.body.last_error).toBeNull();

    await worker.close();
  }, 30_000);

  it('keeps idempotency across the whole stack: duplicate POST returns the same job, delivers once', async () => {
    let deliveries = 0;
    const { worker, captured } = startWorker({
      email: async () => {
        deliveries += 1;
      },
    });

    const key = `nfr4-dup-${randomUUID()}`;
    const body = {
      type: 'email',
      payload: { to: 'user@example.com', subject: 'dupe', body: 'once only' },
      idempotency_key: key,
    };
    const first = await request(app).post('/jobs').set(AUTH).send(body);
    const second = await request(app).post('/jobs').set(AUTH).send(body);
    expect(first.status).toBe(201);
    expect(second.status).toBe(200);
    expect(second.body.id).toBe(first.body.id);

    await captured.waitFor('completed', first.body.id);
    await waitForRow(first.body.id, 'completed');
    expect(deliveries).toBe(1);

    const count = await db.query('select count(*)::int as n from jobs where idempotency_key = $1', [key]);
    expect(count.rows[0]?.n).toBe(1);
    await worker.close();
  }, 20_000);

  it('poisons on attempt 1, shows up in GET /jobs?status=dead_letter, and the retry endpoint requeues it', async () => {
    const { worker, captured } = startWorker({
      email: async () => {}, // no webhook handler registered → poison
    });

    const post = await request(app)
      .post('/jobs')
      .set(AUTH)
      .send({
        type: 'webhook',
        payload: { url: 'https://example.com/hook', event: 'test' },
        idempotency_key: `nfr4-poison-${randomUUID()}`,
      });
    expect(post.status).toBe(201);
    const jobId = post.body.id as string;

    const { job, err } = await captured.waitFor('failed', jobId);
    expect(job.attemptsMade).toBe(1);
    expect(err?.message).toMatch(/no handler registered for type 'webhook'/);

    const row = await waitForRow(jobId, 'dead_letter');
    expect(String(row.last_error)).toContain('no handler registered');

    const list = await request(app).get('/jobs?status=dead_letter').set(AUTH);
    expect(list.status).toBe(200);
    expect((list.body.jobs as Array<{ id: string }>).some((j) => j.id === jobId)).toBe(true);

    const retry = await request(app).post(`/jobs/${jobId}/retry`).set(AUTH);
    expect(retry.status).toBe(200);
    expect(retry.body.status).toBe('queued');
    expect(retry.body.attempts).toBe(0);
    expect(retry.body.last_error).toBeNull();

    await worker.close();
  }, 20_000);
});

describe.skipIf(!redisUp || !dbUp)('NFR4 (skipped: redis/postgres not reachable)', () => {
  it('documents how to enable this suite', () => {
    expect(true).toBe(true);
  });
});
