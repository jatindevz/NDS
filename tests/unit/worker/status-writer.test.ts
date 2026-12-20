import { EventEmitter } from 'node:events';
import { describe, expect, it } from 'vitest';
import { UnrecoverableError } from 'bullmq';
import type { Logger } from 'pino';
import type { Job, Worker } from 'bullmq';
import type { JobRecord, JobsStore } from '../../../src/db/jobs.repository.js';
import {
  attachPostgresStatusWriter,
  drainStatusWrites,
  isDeadLetterFailure,
  isPoisonError,
} from '../../../src/worker/status-writer.js';

type LogEntry = { level: string; msg: string; fields: Record<string, unknown> };

function recordingLogger(): { logger: Logger; entries: LogEntry[] } {
  const entries: LogEntry[] = [];
  const logger = {
    child: () => logger,
    info: (fields: Record<string, unknown>, msg: string) =>
      entries.push({ level: 'info', msg, fields }),
    warn: (fields: Record<string, unknown>, msg: string) =>
      entries.push({ level: 'warn', msg, fields }),
    error: (fields: Record<string, unknown>, msg: string) =>
      entries.push({ level: 'error', msg, fields }),
  } as unknown as Logger;
  return { logger, entries };
}

function seed(overrides: Partial<JobRecord> = {}): JobRecord {
  return {
    id: crypto.randomUUID(),
    idempotencyKey: 'key-' + crypto.randomUUID(),
    type: 'email',
    payload: { to: 'a@b.co', subject: 's', body: 'b' },
    status: 'queued',
    attempts: 0,
    maxAttempts: 5,
    lastError: null,
    createdAt: new Date(),
    updatedAt: new Date(),
    ...overrides,
  };
}

/** In-memory JobsStore standing in for Postgres in unit tests. */
function memoryStore(jobs: JobRecord[] = []): JobsStore & { jobs: JobRecord[] } {
  return {
    jobs,
    async createOrGetJob(input) {
      const existing = jobs.find((j) => j.idempotencyKey === input.idempotencyKey);
      if (existing) return { job: existing, created: false };
      const job: JobRecord = {
        id: crypto.randomUUID(),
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
      jobs.push(job);
      return { job, created: true };
    },
    async findById(id) {
      return jobs.find((j) => j.id === id) ?? null;
    },
    async findByIdempotencyKey(key) {
      return jobs.find((j) => j.idempotencyKey === key) ?? null;
    },
    async listByStatus(status) {
      return jobs.filter((j) => status === undefined || j.status === status);
    },
    async updateStatus(id, status, patch = {}) {
      const job = jobs.find((j) => j.id === id);
      if (!job) throw new Error(`job '${id}' not found`);
      job.status = status;
      if (patch.attempts !== undefined) job.attempts = patch.attempts;
      if (patch.lastError !== undefined) job.lastError = patch.lastError;
      return job;
    },
  };
}

function fakeJob(data: unknown, attemptsMade = 1, maxAttempts = 5): Job {
  return {
    id: 'bull-' + crypto.randomUUID(),
    attemptsMade,
    opts: { attempts: maxAttempts },
    data,
  } as unknown as Job;
}

function envelopeFor(job: JobRecord): unknown {
  return { type: job.type, payload: job.payload, idempotencyKey: job.idempotencyKey };
}

/**
 * EventEmitter-based Worker stand-in. `on` is wrapped to capture the write
 * promises our listeners return (they are the unit of work being tested);
 * `flush` awaits any pending writes, including ones scheduled by an earlier
 * flush iteration.
 */
function fakeWorker(): { worker: Worker; flush: () => Promise<void> } {
  const emitter = new EventEmitter();
  const pending: Promise<unknown>[] = [];
  const origOn = emitter.on.bind(emitter);
  emitter.on = (event, listener) =>
    origOn(event, (...args: unknown[]) => {
      const result = (listener as (...a: unknown[]) => unknown)(...args);
      if (result instanceof Promise) pending.push(result);
      return result;
    });
  const worker = emitter as unknown as Worker;
  return {
    worker,
    flush: async () => {
      for (let i = 0; i < 5 && pending.length > 0; i += 1) {
        await Promise.allSettled(pending.splice(0));
      }
    },
  };
}

describe('isPoisonError / isDeadLetterFailure', () => {
  it('detects UnrecoverableError by class and by name (cross-realm safety)', () => {
    expect(isPoisonError(new UnrecoverableError('nope'))).toBe(true);
    const crossRealm = new Error('nope');
    crossRealm.name = 'UnrecoverableError';
    expect(isPoisonError(crossRealm)).toBe(true);
    expect(isPoisonError(new Error('transient'))).toBe(false);
  });

  it('dead-letters on retry exhaustion and on poison, not on a normal retry', () => {
    expect(isDeadLetterFailure(5, 5, new Error('boom'))).toBe(true);
    expect(isDeadLetterFailure(6, 5, new Error('boom'))).toBe(true);
    expect(isDeadLetterFailure(1, 5, new UnrecoverableError('poison'))).toBe(true);
    expect(isDeadLetterFailure(1, 5, new Error('boom'))).toBe(false);
  });
});

describe('attachPostgresStatusWriter', () => {
  it('marks the row processing when the job becomes active', async () => {
    const job = seed();
    const store = memoryStore([job]);
    const { worker, flush } = fakeWorker();
    attachPostgresStatusWriter(worker, { store, logger: recordingLogger().logger });

    worker.emit('active', fakeJob(envelopeFor(job)), 'wait');
    await flush();
    expect(store.jobs[0]?.status).toBe('processing');
  });

  it('marks the row completed with the final attempt count and clears last_error', async () => {
    const job = seed({ status: 'processing', attempts: 2, lastError: 'older failure' });
    const store = memoryStore([job]);
    const { worker, flush } = fakeWorker();
    attachPostgresStatusWriter(worker, { store, logger: recordingLogger().logger });

    worker.emit('completed', fakeJob(envelopeFor(job), 3), 'ok', 'active');
    await flush();
    expect(store.jobs[0]?.status).toBe('completed');
    expect(store.jobs[0]?.attempts).toBe(3);
    expect(store.jobs[0]?.lastError).toBeNull();
  });

  it('marks the row failed (not dead_letter) with attempts + last_error while retries remain', async () => {
    const job = seed({ status: 'processing' });
    const store = memoryStore([job]);
    const { worker, flush } = fakeWorker();
    attachPostgresStatusWriter(worker, { store, logger: recordingLogger().logger });

    worker.emit('failed', fakeJob(envelopeFor(job), 2, 5), new Error('provider 503'), 'active');
    await flush();
    expect(store.jobs[0]?.status).toBe('failed');
    expect(store.jobs[0]?.attempts).toBe(2);
    expect(store.jobs[0]?.lastError).toBe('provider 503');
  });

  it('dead-letters the row when attempts are exhausted', async () => {
    const job = seed({ status: 'processing', attempts: 4 });
    const store = memoryStore([job]);
    const { worker, flush } = fakeWorker();
    const { logger, entries } = recordingLogger();
    attachPostgresStatusWriter(worker, { store, logger });

    worker.emit('failed', fakeJob(envelopeFor(job), 5, 5), new Error('provider 503'), 'active');
    await flush();
    expect(store.jobs[0]?.status).toBe('dead_letter');
    expect(store.jobs[0]?.attempts).toBe(5);
    expect(store.jobs[0]?.lastError).toBe('provider 503');
    expect(entries.some((e) => e.msg === 'job dead-lettered in postgres')).toBe(true);
  });

  it('dead-letters poison messages on the first attempt — they never burn retry budget', async () => {
    const job = seed({ status: 'processing' });
    const store = memoryStore([job]);
    const { worker, flush } = fakeWorker();
    const { logger, entries } = recordingLogger();
    attachPostgresStatusWriter(worker, { store, logger });

    worker.emit(
      'failed',
      fakeJob(envelopeFor(job), 1, 5),
      new UnrecoverableError('no handler for type'),
      'active',
    );
    await flush();
    expect(store.jobs[0]?.status).toBe('dead_letter');
    expect(entries.some((e) => e.msg === 'job dead-lettered in postgres')).toBe(true);
  });

  it('skips the write (with a loud log) when job data is not a valid envelope', async () => {
    const job = seed();
    const store = memoryStore([job]);
    const { worker, flush } = fakeWorker();
    const { logger, entries } = recordingLogger();
    attachPostgresStatusWriter(worker, { store, logger });

    worker.emit('active', fakeJob({ garbage: true }), 'wait');
    await flush();
    expect(store.jobs[0]?.status).toBe('queued'); // untouched
    expect(entries.some((e) => e.msg.includes('not a valid notification envelope'))).toBe(true);
  });

  it('skips the write (with a loud log) when no row matches the idempotency key', async () => {
    const store = memoryStore([]);
    const { worker, flush } = fakeWorker();
    const { logger, entries } = recordingLogger();
    attachPostgresStatusWriter(worker, { store, logger });

    const orphan = fakeJob({ type: 'email', payload: {}, idempotencyKey: 'never-inserted' });
    worker.emit('completed', orphan, 'ok', 'active');
    await flush();
    expect(entries.some((e) => e.msg.includes('no jobs row for this idempotency key'))).toBe(true);
  });

  it('swallows store failures with a loud log instead of crashing the worker', async () => {
    const job = seed();
    const store = memoryStore([job]);
    // Break exactly one write: the completed transition.
    const failing = {
      ...store,
      updateStatus: async (id: string, status: JobRecord['status']) => {
        if (status === 'completed') throw new Error('postgres connection lost');
        return memoryStore([job]).updateStatus(id, status);
      },
    } as unknown as JobsStore;
    const { worker, flush } = fakeWorker();
    const { logger, entries } = recordingLogger();
    attachPostgresStatusWriter(worker, { store: failing, logger });

    const active = fakeJob(envelopeFor(job));
    // Processing write succeeded; completed write failed...
    worker.emit('active', active, 'wait');
    await flush();
    worker.emit('completed', { ...active, attemptsMade: 1 } as unknown as Job, 'ok', 'active');
    await flush();
    // ...and neither the emit nor the flush threw. The failure is only loud.
    expect(entries.some((e) => e.msg.includes('postgres status write failed'))).toBe(true);
    expect(store.jobs[0]?.status).toBe('processing');
  });

  it('does nothing when the failed event carries no job object', async () => {
    const job = seed();
    const store = memoryStore([job]);
    const { worker, flush } = fakeWorker();
    const { logger } = recordingLogger();
    attachPostgresStatusWriter(worker, { store, logger });

    expect(() => worker.emit('failed', undefined, new Error('boom'), 'active')).not.toThrow();
    await flush();
    expect(store.jobs[0]?.status).toBe('queued');
  });

  it('truncates oversized error messages before persisting them', async () => {
    const job = seed();
    const store = memoryStore([job]);
    const { worker, flush } = fakeWorker();
    attachPostgresStatusWriter(worker, { store, logger: recordingLogger().logger });

    worker.emit('failed', fakeJob(envelopeFor(job), 1, 5), new Error('x'.repeat(5_000)), 'active');
    await flush();
    expect(store.jobs[0]?.lastError?.length).toBeLessThanOrEqual(504); // 500 + '...'
    expect(store.jobs[0]?.lastError?.endsWith('...')).toBe(true);
  });
});

it('drains slow processing writes before completion for the same dispatch', async () => {
  const row = seed();
  const store = memoryStore([row]);
  const { worker } = fakeWorker();
  const update = store.updateStatus.bind(store);
  store.updateStatus = async (id, status, patch) => {
    if (status === 'processing') await new Promise((resolve) => setTimeout(resolve, 20));
    return update(id, status, patch);
  };
  attachPostgresStatusWriter(worker, { store, logger: recordingLogger().logger });
  const job = fakeJob(envelopeFor(row), 1);
  worker.emit('active', job, 'wait');
  worker.emit('completed', job, 'ok', 'active');
  await drainStatusWrites(worker);
  expect(store.jobs[0]?.status).toBe('completed');
});
