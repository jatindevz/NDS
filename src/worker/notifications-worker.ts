import { UnrecoverableError, Worker, type WorkerOptions } from 'bullmq';
import type { Logger } from 'pino';
import type { Redis } from 'ioredis';
import {
  NOTIFICATIONS_QUEUE,
  notificationsQueueSettings,
} from '../queues/notifications.js';
import { buildProcessor, type HandlerRegistry } from './handlers.js';
import { attachPostgresStatusWriter } from './status-writer.js';
import type { JobsStore } from '../db/jobs.repository.js';

export const DEFAULT_STALLED_INTERVAL_MS = 30_000;
export const DEFAULT_MAX_STALLED_COUNT = 3;
/** Delivery throttle window: RATE_LIMIT_PER_SEC jobs may START per second. */
export const RATE_LIMIT_DURATION_MS = 1_000;

export type WorkerTuning = Omit<WorkerOptions, 'connection'>;

export function buildNotificationsWorkerOptions(opts: {
  concurrency: number;
  stalledIntervalMs?: number;
  maxStalledCount?: number;
  rateLimitPerSec?: number;
  prefix?: string;
}): WorkerTuning {
  return {
    concurrency: opts.concurrency,
    prefix: opts.prefix,
    stalledInterval: opts.stalledIntervalMs ?? DEFAULT_STALLED_INTERVAL_MS,
    maxStalledCount: opts.maxStalledCount ?? DEFAULT_MAX_STALLED_COUNT,
    settings: notificationsQueueSettings,
    // Worker-side limiter: throttles how fast jobs START (downstream
    // providers are protected); excess jobs simply wait in Redis. A queue-
    // side limiter would instead delay adds, which is not what we want.
    ...(opts.rateLimitPerSec !== undefined
      ? { limiter: { max: opts.rateLimitPerSec, duration: RATE_LIMIT_DURATION_MS } }
      : {}),
  };
}

/**
 * A worker that dies mid-job leaves the job in "active" state holding a stale
 * lock. stalledInterval is how often other workers check for that; the check
 * is cheap (a sorted-set scan) so 30s is comfortably safe. maxStalledCount
 * bounds how many times a crash-looping job gets retried before it is marked
 * failed for good — otherwise one poison loop can stall forever.
 */
export function createNotificationsWorker(deps: {
  connection: Redis;
  registry: HandlerRegistry;
  logger: Logger;
  concurrency: number;
  stalledIntervalMs?: number;
  maxStalledCount?: number;
  rateLimitPerSec?: number;
  prefix?: string;
  /**
   * Postgres jobs store. When given, every lifecycle transition is mirrored
   * into the jobs table (processing/completed/failed/dead_letter). Omitted
   * in queue-only mode (unit tests, live verification without a database).
   */
  store?: JobsStore;
}): Worker {
  const worker = new Worker(
    NOTIFICATIONS_QUEUE,
    buildProcessor(deps.registry, deps.logger),
    {
      ...buildNotificationsWorkerOptions({
        concurrency: deps.concurrency,
        stalledIntervalMs: deps.stalledIntervalMs,
        maxStalledCount: deps.maxStalledCount,
        rateLimitPerSec: deps.rateLimitPerSec,
        prefix: deps.prefix,
      }),
      connection: deps.connection,
    },
  );
  attachWorkerLifecycleLogging(worker, deps.logger);
  if (deps.store) {
    attachPostgresStatusWriter(worker, { store: deps.store, logger: deps.logger });
  }
  return worker;
}

export function attachWorkerLifecycleLogging(worker: Worker, logger: Logger): void {
  worker.on('completed', (job) => {
    // BullMQ increments attemptsMade in moveToCompleted before this event
    // fires, so the field already holds the final attempt count.
    logger.info({ jobId: String(job.id), attempts: job.attemptsMade }, 'job completed');
  });

  worker.on('failed', (job, err) => {
    if (!job) {
      logger.error({ err }, 'job failed (job unavailable — moved to failed set)');
      return;
    }
    const attemptsMade = job.attemptsMade;
    const maxAttempts = job.opts.attempts ?? 1;
    const fields = {
      jobId: String(job.id),
      attemptsMade,
      maxAttempts,
      err,
    };
    const exhausted = attemptsMade >= maxAttempts;
    const isPoison = err instanceof UnrecoverableError || err.name === 'UnrecoverableError';
    if (exhausted) {
      logger.error(fields, 'job exhausted all attempts');
    } else if (isPoison) {
      // Poison messages skip the remaining retries by design (TDR §8), so
      // "retrying" would be a lie in the logs.
      logger.error(fields, 'job failed unrecoverably (poison message)');
    } else {
      logger.warn(fields, 'job failed, retrying');
    }
  });

  worker.on('stalled', (jobId, prev) => {
    logger.warn({ jobId, previousState: prev }, 'job stalled and will be retried');
  });

  // Worker-level errors (redis outage, protocol failures) never reach the
  // processor; without this listener they crash the process.
  worker.on('error', (err) => {
    logger.error({ err, component: 'worker' }, 'worker error');
  });
}
