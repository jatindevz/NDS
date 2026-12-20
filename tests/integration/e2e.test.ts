import { buildHandlerRegistry } from '../../src/handlers/registry.js';
import { loadConfig } from '../../src/config.js';
import { publishNext, startOutboxPublisher } from '../../src/worker/outbox.js';
import { createNotificationsQueue } from '../../src/queues/notifications.js';
import net from 'node:net';
import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import request from 'supertest';
import type { Express } from 'express';
import { type Queue, type Job, type Worker } from 'bullmq';
import type { Pool } from 'pg';
import type { Redis } from 'ioredis';
import { buildLogger } from '../../src/lib/logger.js';
import { createRedisClient } from '../../src/lib/redis.js';
import { asQueryRunner } from '../../src/db/client.js';
import { createIsolatedDatabase } from './isolated-db.js';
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

const redisUp = await isPortOpen(
  new URL(REDIS_URL).hostname,
  Number(new URL(REDIS_URL).port || 6379),
);
const dbUp = await isPortOpen(
  new URL(DATABASE_URL).hostname,
  Number(new URL(DATABASE_URL).port || 5432),
);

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
        const timer = setTimeout(
          () => reject(new Error(`timed out waiting for ${event} on ${jobId}`)),
          timeoutMs,
        );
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

if (!redisUp || !dbUp) throw new Error('Start Redis and PostgreSQL before running integration tests');

describe(
  'NFR4: full-stack delivery with retries, status, and DLQ',
  () => {
    let pool: Pool;
    let db: QueryRunner;
    let client: Redis;
    let app: Express;
    const workers: Worker[] = [];

    // Each suite owns its outbox and Redis prefix. Other tests and local workers
    // must never claim these dispatches or contribute deliveries to our assertions.
    const prefix = 'outbox-' + randomUUID();
    let database: Awaited<ReturnType<typeof createIsolatedDatabase>>;
    let queue: Queue;
    beforeAll(async () => {
      database = await createIsolatedDatabase(DATABASE_URL, logger);
      pool = database.pool;
      db = asQueryRunner(pool);
      client = await createRedisClient({ url: REDIS_URL, connectTimeoutMs: 3_000, logger });
      queue = createNotificationsQueue(client, { prefix });
      app = createApp({
        config: { apiKey: 'test-key-1234567890' },
        db: pool,
        redis: client,
        logger,
      });
    });

    afterAll(async () => {
      for (const w of workers) await w.close().catch(() => {});
      await queue?.obliterate({ force: true });
      await queue?.close();
      await client?.quit().catch(() => client?.disconnect());
      await database?.close();
    });

    /**
     * Starts a worker with the given handler for exactly one test. Status
     * writes go through the REAL createPgJobsStore — that is the point.
     */
    function startWorker(registry: HandlerRegistry): {
      worker: Worker;
      captured: ReturnType<typeof captureEvents>;
    } {
      const worker = createNotificationsWorker({
        connection: client,
        registry,
        logger,
        concurrency: 2,
        prefix,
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
          throw new Error(
            `row ${jobId} never reached '${status}' (at '${String(rows[0]?.status)}')`,
          );
        }
        await new Promise((r) => setTimeout(r, 25));
      }
    }

    it('fails twice, succeeds on attempt 3, and GET /jobs/:id shows completed with attempts 3', async () => {
      // Exercise the production adapter, replacing only the external HTTPS call.
      const keys: string[] = [];
      const { registry } = buildHandlerRegistry({
        config: loadConfig({
          DATABASE_URL,
          REDIS_URL,
          RESEND_API_KEY: 'fake',
          EMAIL_FROM: 'shop@example.com',
        }),
        logger,
        emailHttp: {
          async fetch(url, init) {
            expect(url).toBe('https://api.resend.com/emails');
            expect(JSON.parse(String(init.body)).subject).toBe('Order #42 confirmed');
            keys.push(new Headers(init.headers).get('Idempotency-Key') ?? '');
            return keys.length < 3
              ? new Response(null, { status: 503 })
              : Response.json({ id: 'mock-42' });
          },
        },
      });
      const { worker, captured } = startWorker(registry);

      // 1. Enqueue through the real API (auth, validation, idempotent insert).
      const key = `order-42-confirmation`;
      const post = await request(app)
        .post('/jobs')
        .set(AUTH)
        .send({
          type: 'email',
          payload: {
            to: 'user@example.com',
            subject: 'Order #42 confirmed',
            body: 'Thanks for your order.',
          },
          idempotency_key: key,
        });
      expect(post.status).toBe(201);
      const jobId = post.body.id as string;

      // 2. The queue machinery retries for real (capped exponential backoff).
      const publisher = startOutboxPublisher(db, queue, logger);
      const { job } = await captured
        .waitFor('completed', jobId, 25_000)
        .finally(() => publisher.close());
      expect(job.attemptsMade).toBe(3);
      expect(keys).toEqual([jobId, jobId, jobId]);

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

      expect(await publishNext(db, queue)).toBe(true);
      expect(await publishNext(db, queue)).toBe(false);
      await captured.waitFor('completed', first.body.id);
      await waitForRow(first.body.id, 'completed');
      expect(deliveries).toBe(1);

      const count = await db.query(
        'select count(*)::int as n from jobs where idempotency_key = $1',
        [key],
      );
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

      expect(await publishNext(db, queue)).toBe(true);
      const { job, err } = await captured.waitFor('failed', jobId);
      expect(job.attemptsMade).toBe(1);
      expect(err?.message).toMatch(/no handler registered for type 'webhook'/);

      const row = await waitForRow(jobId, 'dead_letter');
      expect(String(row.last_error)).toContain('no handler registered');

      const list = await request(app).get('/jobs?status=dead_letter').set(AUTH);
      expect(list.status).toBe(200);
      expect((list.body.jobs as Array<{ id: string }>).some((j) => j.id === jobId)).toBe(true);

      const responses = await Promise.all(
        [1, 2].map(() => request(app).post(`/jobs/${jobId}/retry`).set(AUTH)),
      );
      expect(responses.map((r) => r.status).sort()).toEqual([200, 409]);
      const retry = responses.find((r) => r.status === 200)!;
      expect(retry.status).toBe(200);
      expect(retry.body.status).toBe('queued');
      expect(retry.body.attempts).toBe(0);
      expect(retry.body.last_error).toBeNull();

      const pending = await db.query('select id from notification_outbox where job_id = $1', [
        jobId,
      ]);
      expect(pending.rows).toHaveLength(1);
      const retryId = String(pending.rows[0]!.id);
      expect(retryId).not.toBe(jobId);
      expect(await publishNext(db, queue)).toBe(true);
      await captured.waitFor('failed', retryId);
      await waitForRow(jobId, 'dead_letter');
      await worker.close();
    }, 20_000);
    it('rolls back admission and retry when the dispatch record cannot be committed', async () => {
      const store = createPgJobsStore(db);
      const input = { type: 'email' as const, payload: {}, idempotencyKey: randomUUID() };
      const { job } = await store.createOrGetJob(input);
      await db.query('delete from notification_outbox where job_id = $1', [job.id]);
      await store.updateStatus(job.id, 'dead_letter', { attempts: 5, lastError: 'exhausted' });
      const newKey = randomUUID();
      await db.query(
        'alter table notification_outbox add constraint reject_dispatch check (false) not valid',
      );
      try {
        await expect(store.createOrGetJob({ ...input, idempotencyKey: newKey })).rejects.toThrow();
        expect(await store.findByIdempotencyKey(newKey)).toBeNull();
        await expect(store.retryDeadLetter(job.id)).rejects.toThrow();
        expect(await store.findById(job.id)).toMatchObject({
          status: 'dead_letter',
          attempts: 5,
          lastError: 'exhausted',
        });
      } finally {
        await db.query('alter table notification_outbox drop constraint reject_dispatch');
      }
    });

    it('recovers an unavailable queue and a lost Redis acknowledgement without another POST', async () => {
      const post = await request(app)
        .post('/jobs')
        .set(AUTH)
        .send({
          type: 'email',
          payload: { to: 'a@b.co', subject: 'retry', body: '' },
          idempotency_key: randomUUID(),
        });
      expect(post.status).toBe(201);
      const id = post.body.id;
      const expireLease = () =>
        db.query('update notification_outbox set available_at = now() where id = $1', [id]);
      await expect(
        publishNext(db, {
          add: async () => {
            throw new Error('Redis offline');
          },
        }),
      ).rejects.toThrow('Redis offline');
      expect((await request(app).get(`/jobs/${id}`).set(AUTH)).body.status).toBe('queued');
      expect(await publishNext(db, queue)).toBe(false);
      await expireLease();

      await expect(
        publishNext(db, {
          async add(name, data, opts) {
            await queue.add(name, data, opts);
            throw new Error('ack lost');
          },
        }),
      ).rejects.toThrow('ack lost');
      expect(await queue.getJob(id)).toBeTruthy();
      await expireLease();
      const published = await Promise.all([publishNext(db, queue), publishNext(db, queue)]);
      expect(published.sort()).toEqual([false, true]);
      expect(await queue.getWaitingCount()).toBe(1);
      expect(await publishNext(db, queue)).toBe(false);
      const { worker, captured } = startWorker({ email: async () => {} });
      await captured.waitFor('completed', id);
      await waitForRow(id, 'completed');
      await worker.close();
    });
  },
);
