/**
 * Live end-to-end verification without Docker: boots a real Redis via the
 * project's redis-memory-server dev dependency, then drives the REAL queue,
 * worker, processor, backoff strategy, and poison-message machinery through
 * three scenarios:
 *
 *   1. happy path     — job completes on attempt 1
 *   2. flaky provider — fails twice, succeeds on attempt 3 (real backoff)
 *   3. poison message — InvalidJobError => unrecoverable on attempt 1
 *
 * The worker runs with an in-memory status store (same JobsStore interface as
 * the pg one), so the Postgres status-writing path — processing/completed/
 * failed/dead_letter transitions — is exercised end-to-end without a database.
 *
 * Run: npm run verify   (executed via tsx so the TS sources import directly)
 */
import net from 'node:net';
import { randomUUID } from 'node:crypto';
import Redis from 'ioredis';
import { Worker } from 'bullmq';
import { RedisMemoryServer } from 'redis-memory-server';

process.env.NODE_ENV = process.env.NODE_ENV ?? 'development';

const results = [];
function record(name, ok, detail = '') {
  results.push({ name, ok, detail });
  console.log(`${ok ? '✅' : '❌'} ${name}${detail ? ` — ${detail}` : ''}`);
}

async function isPortOpen(host, port, timeoutMs = 500) {
  return new Promise((resolve) => {
    const socket = net.connect({ host, port });
    const done = (ok) => {
      socket.destroy();
      resolve(ok);
    };
    socket.setTimeout(timeoutMs, () => done(false));
    socket.once('connect', () => done(true));
    socket.once('error', () => done(false));
  });
}

console.log('⏳ booting in-memory redis (first run downloads a redis binary ~5-10s)...\n');
const redisServer = new RedisMemoryServer({ instance: { port: 0 } });
const redisHost = await redisServer.getHost();
const redisPort = await redisServer.getPort();
const redisUrl = `redis://${redisHost}:${redisPort}`;
console.log(`   redis ready at ${redisUrl}\n`);

const connection = new Redis(redisUrl, { maxRetriesPerRequest: null });

// Import the real TS machinery through tsx's loader.
const { buildLogger } = await import('../src/lib/logger.js');
const { createNotificationsQueue, notificationsQueueSettings } = await import(
  '../src/queues/notifications.js'
);
const { buildProcessor } = await import('../src/worker/handlers.js');
const { attachPostgresStatusWriter } = await import('../src/worker/status-writer.js');
const { enqueueNotification } = await import('../src/services/enqueue.js');
const { InvalidJobError } = await import('../src/jobs/schemas.js');

// In-memory JobsStore: same interface createPgJobsStore implements. Records
// the transition history so we can assert the full lifecycle order.
const store = {
  rows: new Map(), // idempotencyKey -> { record, history: string[] }
  async createOrGetJob(input) {
    const existing = store.rows.get(input.idempotencyKey);
    if (existing) return { job: existing.record, created: false };
    const record = {
      id: randomUUID(),
      idempotencyKey: input.idempotencyKey,
      type: input.type,
      payload: input.payload,
      status: 'queued',
      attempts: 0,
      maxAttempts: input.maxAttempts ?? 5,
      lastError: null,
      createdAt: new Date(),
      updatedAt: new Date(),
    };
    store.rows.set(input.idempotencyKey, { record, history: ['queued'] });
    return { job: record, created: true };
  },
  async findById(id) {
    for (const { record } of store.rows.values()) if (record.id === id) return record;
    return null;
  },
  async findByIdempotencyKey(key) {
    return store.rows.get(key)?.record ?? null;
  },
  async listByStatus(status) {
    return [...store.rows.values()].map((r) => r.record).filter((r) => !status || r.status === status);
  },
  async updateStatus(id, status, patch = {}) {
    for (const { record, history } of store.rows.values()) {
      if (record.id !== id) continue;
      record.status = status;
      if (patch.attempts !== undefined) record.attempts = patch.attempts;
      if (patch.lastError !== undefined) record.lastError = patch.lastError;
      history.push(status);
      return record;
    }
    throw new Error(`updateStatus: job '${id}' not found`);
  },
};

const logger = buildLogger({ level: 'error', pretty: false });
const prefix = `verify-${randomUUID().slice(0, 8)}`;

const queue = createNotificationsQueue(connection, { prefix });

let flakyAttempts = 0;
const registry = {
  // happy + flaky share the email type; behavior keyed off the idempotency key
  email: async (payload, ctx) => {
    if (ctx.idempotencyKey.startsWith('flaky-')) {
      flakyAttempts += 1;
      if (flakyAttempts < 3) throw new Error('transient provider outage (simulated)');
      return;
    }
    if (ctx.idempotencyKey.startsWith('poison-')) {
      throw new InvalidJobError('payload missing "to" (simulated poison)');
    }
    // happy path: succeed immediately
  },
};

// Speed up the demo: same custom capped-exponential strategy, smaller base.
const worker = new Worker(
  'notifications',
  buildProcessor(registry, logger),
  {
    connection,
    prefix,
    concurrency: 2,
    settings: notificationsQueueSettings,
  },
);

// Step 4 under test: mirror every lifecycle transition into the status store.
attachPostgresStatusWriter(worker, { store, logger });

/** Registers a row before the job starts so status writes can resolve it. */
function seedRow(idempotencyKey) {
  return store.createOrGetJob({ idempotencyKey, type: 'email', payload: {} });
}

function rowFor(idempotencyKey) {
  return store.rows.get(idempotencyKey);
}

/**
 * Status writes are asynchronous relative to the queue event — the writer
 * resolves the row by idempotency key before updating it — so poll the row
 * until it reaches the expected status instead of reading it immediately.
 */
function waitForRow(idempotencyKey, status, timeoutMs = 5_000) {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const tick = () => {
      const entry = store.rows.get(idempotencyKey);
      if (entry && entry.record.status === status) return resolve(entry);
      if (Date.now() - started > timeoutMs) {
        return reject(
          new Error(`timeout waiting for row '${idempotencyKey}' to reach ${status} (at ${entry?.record.status})`),
        );
      }
      setTimeout(tick, 10);
    };
    tick();
  });
}

function waitFor(event, jobId, timeoutMs = 15_000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      worker.off(event, onEvent);
      reject(new Error(`timeout waiting for ${event} on ${jobId}`));
    }, timeoutMs);
    const onEvent = (job) => {
      if (String(job.id) !== jobId) return;
      clearTimeout(timer);
      worker.off(event, onEvent);
      resolve(job);
    };
    worker.on(event, onEvent);
  });
}

try {
  // --- 1. happy path --------------------------------------------------------
  const happyKey = `happy-${randomUUID()}`;
  await seedRow(happyKey);
  const happy = await enqueueNotification(
    { queue, logger },
    {
      type: 'email',
      payload: { to: 'user@example.com', subject: 'Hi', body: 'Hello' },
      idempotency_key: happyKey,
    },
  );
  const happyJob = await waitFor('completed', happy.jobId);
  const happyRow = await waitForRow(happyKey, 'completed');
  record(
    'happy path: delivered on attempt 1, status history processed→completed',
    happyJob.attemptsMade === 1 &&
      happyRow.record.status === 'completed' &&
      happyRow.history.join('→') === 'queued→processing→completed',
    `attemptsMade=${happyJob.attemptsMade}, history=${happyRow.history.join('→')}`,
  );

  // --- 2. flaky provider retries with backoff -------------------------------
  const flakyKey = `flaky-${randomUUID()}`;
  await seedRow(flakyKey);
  const flaky = await enqueueNotification(
    { queue, logger },
    {
      type: 'email',
      payload: { to: 'user@example.com', subject: 'Hi', body: 'Hello' },
      idempotency_key: flakyKey,
    },
  );
  const flakyJob = await waitFor('completed', flaky.jobId, 20_000);
  const flakyRow = await waitForRow(flakyKey, 'completed');
  record(
    'flaky provider: failed 2x then succeeded on attempt 3 (real backoff)',
    flakyJob.attemptsMade === 3 && flakyAttempts === 3,
    `attemptsMade=${flakyJob.attemptsMade}, handlerCalls=${flakyAttempts}`,
  );
  record(
    'flaky: postgres history shows processing→failed→failed→completed, attempts=3',
    flakyRow.record.status === 'completed' &&
      flakyRow.record.attempts === 3 &&
      flakyRow.record.lastError === null &&
      flakyRow.history.join('→') === 'queued→processing→failed→processing→failed→processing→completed',
    `history=${flakyRow.history.join('→')}, attempts=${flakyRow.record.attempts}, lastError=${flakyRow.record.lastError}`,
  );

  // --- 3. poison message: unrecoverable on the first attempt ----------------
  const poisonKey = `poison-${randomUUID()}`;
  await seedRow(poisonKey);
  const poison = await enqueueNotification(
    { queue, logger },
    {
      type: 'email',
      payload: { to: 'user@example.com', subject: 'Hi', body: 'Hello' },
      idempotency_key: poisonKey,
    },
  );
  const poisonJob = await waitFor('failed', poison.jobId);
  const poisonRow = await waitForRow(poisonKey, 'dead_letter');
  record(
    'poison message: unrecoverable on attempt 1 (no retries burned)',
    poisonJob.attemptsMade === 1,
    `attemptsMade=${poisonJob.attemptsMade}, failedReason=${poisonJob.failedReason?.slice(0, 60)}`,
  );
  record(
    'poison: postgres row routed to dead_letter on attempt 1',
    poisonRow.record.status === 'dead_letter' &&
      poisonRow.record.attempts === 1 &&
      poisonRow.record.lastError !== null,
    `status=${poisonRow.record.status}, attempts=${poisonRow.record.attempts}, lastError=${poisonRow.record.lastError?.slice(0, 60)}`,
  );
} catch (err) {
  record('verification run aborted', false, err instanceof Error ? err.message : String(err));
} finally {
  await worker.close().catch(() => {});
  await queue.close().catch(() => {});
  await connection.quit().catch(() => connection.disconnect());
  await redisServer.stop().catch(() => {});
}

console.log('\n──────── summary ────────');
const passed = results.filter((r) => r.ok).length;
for (const r of results) {
  console.log(`${r.ok ? '  ✅' : '  ❌'} ${r.name}`);
}
console.log(`\n${passed}/${results.length} checks passed`);
process.exit(passed === results.length ? 0 : 1);
