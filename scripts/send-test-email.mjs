/**
 * Real end-to-end email delivery test — the only check that leaves the machine:
 *
 *   parse .env -> real BullMQ queue -> real worker -> REAL Resend HTTP API
 *
 * The job traverses the entire production pipeline: request validation,
 * validate-then-enqueue, the real email handler (fetch to api.resend.com),
 * backoff on failure, and the Postgres status writer (in-memory store here —
 * the writer itself is the code under test, the store is just its sink).
 *
 * Resend's free plan only delivers to your own account's email address until
 * a domain is verified. Pass your account email explicitly:
 *
 *   npm run email:test -- you@yourdomain.com
 *
 * Exit code 0 only if Resend accepted the send AND the row reached
 * 'completed' with the queued→processing→completed transition history.
 */
import { readFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import Redis from 'ioredis';
import { Worker } from 'bullmq';
import { RedisMemoryServer } from 'redis-memory-server';

const recipient = process.argv[2];
if (!recipient || !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(recipient)) {
  console.error('usage: npm run email:test -- <recipient@example.com>');
  console.error("(Resend's free tier only delivers to your own account email until a domain is verified)");
  process.exit(2);
}

// ---- load .env (no dotenv dependency; same shape as docker compose does) ----
let env = {};
try {
  env = Object.fromEntries(
    readFileSync(new URL('../.env', import.meta.url), 'utf8')
      .split(/\r?\n/)
      .filter((l) => l.trim() && !l.trim().startsWith('#'))
      .map((l) => {
        const i = l.indexOf('=');
        return [l.slice(0, i).trim(), l.slice(i + 1).trim()];
      }),
  );
} catch {
  console.error('no .env found at project root');
  process.exit(2);
}
const apiKey = env.RESEND_API_KEY?.trim();
const emailFrom = env.EMAIL_FROM?.trim();
if (!apiKey) {
  console.error('RESEND_API_KEY is empty in .env — save your key first (nano .env), never paste it in chat.');
  process.exit(2);
}
if (!emailFrom) {
  console.error('EMAIL_FROM missing in .env — set it to your verified sender, e.g. onboarding@resend.dev');
  process.exit(2);
}

const results = [];
function record(name, ok, detail = '') {
  results.push({ name, ok, detail });
  console.log(`${ok ? '✅' : '❌'} ${name}${detail ? ` — ${detail}` : ''}`);
}

// ---- boot in-memory redis, import the REAL machinery via tsx ----
console.log('⏳ booting in-memory redis...');
const redisServer = new RedisMemoryServer({ instance: { port: 0 } });
const connection = new Redis(`redis://${await redisServer.getHost()}:${await redisServer.getPort()}`, {
  maxRetriesPerRequest: null,
});

const { buildLogger } = await import('../src/lib/logger.js');
const { createNotificationsQueue, notificationsQueueSettings } = await import('../src/queues/notifications.js');
const { buildResendEmailProvider } = await import('../src/handlers/email.js');
const { runDelivery } = await import('../src/handlers/delivery.js');
const { buildProcessor } = await import('../src/worker/handlers.js');
const { attachPostgresStatusWriter } = await import('../src/worker/status-writer.js');
const { enqueueNotification } = await import('../src/services/enqueue.js');

const logger = buildLogger({ level: 'error', pretty: false });
const prefix = `emailtest-${randomUUID().slice(0, 8)}`;
const queue = createNotificationsQueue(connection, { prefix });

// Real Resend provider, real delivery.ts translation — the production path.
const provider = buildResendEmailProvider({ apiKey, from: emailFrom });
const store = { rows: new Map() };
const idempotencyKey = `e2e-${randomUUID()}`;

// In-memory JobsStore sink for the status writer (same interface as pg's).
store.createOrGetJob = async (input) => {
  const rec = {
    id: randomUUID(), idempotencyKey: input.idempotencyKey, type: input.type,
    payload: input.payload, status: 'queued', attempts: 0, maxAttempts: input.maxAttempts ?? 5,
    lastError: null, createdAt: new Date(), updatedAt: new Date(),
  };
  store.rows.set(input.idempotencyKey, { record: rec, history: ['queued'] });
  return { job: rec, created: true };
};
store.findByIdempotencyKey = async (key) => store.rows.get(key)?.record ?? null;
store.findById = async () => null;
store.listByStatus = async () => [...store.rows.values()].map((r) => r.record);
store.updateStatus = async (id, status, patch = {}) => {
  for (const { record, history } of store.rows.values()) {
    if (record.id !== id) continue;
    record.status = status;
    if (patch.attempts !== undefined) record.attempts = patch.attempts;
    if (patch.lastError !== undefined) record.lastError = patch.lastError;
    history.push(status);
    return record;
  }
  throw new Error(`job '${id}' not found`);
};

const registry = {
  email: async (payload) => {
    // Same translation the production registry uses: ProviderFailure('permanent')
    // poisons, transient keeps retrying with backoff.
    await runDelivery(() =>
      provider.send({
        from: emailFrom,
        to: payload.to,
        subject: payload.subject,
        body: payload.body,
      }),
    );
  },
};

const worker = new Worker('notifications', buildProcessor(registry, logger), {
  connection, prefix, concurrency: 1, settings: notificationsQueueSettings,
});
attachPostgresStatusWriter(worker, { store, logger });

function waitFor(event, jobId, timeoutMs = 25_000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      worker.off(event, onEvent);
      reject(new Error(`timeout waiting for ${event}`));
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

/** Status writes are async relative to the queue event — poll for the row. */
function waitForRow(status, timeoutMs = 5_000) {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const tick = () => {
      const entry = store.rows.get(idempotencyKey);
      if (entry && entry.record.status === status) return resolve(entry);
      if (Date.now() - started > timeoutMs) {
        return reject(new Error(`row never reached '${status}' (at '${entry?.record.status}')`));
      }
      setTimeout(tick, 10);
    };
    tick();
  });
}

try {
  // The API route seeds the row before enqueueing; the writer resolves rows
  // by idempotency key, so seed it here too or every status write is skipped.
  await store.createOrGetJob({ idempotencyKey, type: 'email', payload: {} });
  const { jobId } = await enqueueNotification(
    { queue, logger },
    {
      type: 'email',
      payload: { to: recipient, subject: '[NDS] end-to-end delivery test', body: `Sent at ${new Date().toISOString()} through the real BullMQ → Resend pipeline. If you can read this in your inbox, the worker path works.` },
      idempotency_key: idempotencyKey,
    },
  );
  const done = await waitFor('completed', jobId);
  const row = await waitForRow('completed');
  record('resend accepted the send (job completed)', done.attemptsMade === 1, `attemptsMade=${done.attemptsMade}`);
  record(
    "row reached completed with history queued→processing→completed",
    row?.record.status === 'completed' && row.history.join('→') === 'queued→processing→completed',
    `history=${row?.history.join('→')}`,
  );
  record('check your inbox', true, `${recipient} — check spam if missing; free plan only delivers to your own account email`);
} catch (err) {
  const row = store.rows.get(idempotencyKey);
  record('e2e delivery', false, err instanceof Error ? err.message.slice(0, 300) : String(err));
  if (row) record('row status', true, `status=${row.record.status}, lastError=${String(row.record.lastError).slice(0, 200)}`);
} finally {
  await worker.close().catch(() => {});
  await queue.close().catch(() => {});
  await connection.quit().catch(() => connection.disconnect());
  await redisServer.stop().catch(() => {});
}

const passed = results.filter((r) => r.ok).length;
console.log(`\n${passed}/${results.length} checks passed`);
process.exit(passed === results.length ? 0 : 1);
