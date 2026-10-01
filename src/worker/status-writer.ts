import { UnrecoverableError, type Job, type Worker } from 'bullmq';
import type { Logger } from 'pino';
import { jobEnvelopeSchema } from '../jobs/schemas.js';
import type { JobsStore, StatusPatch } from '../db/jobs.repository.js';
import type { JobStatus } from '../db/jobs.repository.js';

/** Hard cap so a hostile provider response body cannot bloat the row. */
const MAX_LAST_ERROR_LENGTH = 500;

export function isPoisonError(err: unknown): boolean {
  // err.name covers cross-realm errors (e.g. a Worker bundled separately from
  // this code) where instanceof fails.
  return err instanceof UnrecoverableError || (err instanceof Error && err.name === 'UnrecoverableError');
}

/**
 * Poison messages and retry-exhausted jobs both land in the Postgres
 * dead_letter state: poison because no amount of retrying can fix them,
 * exhausted because the retry budget is spent. This is the state the API's
 * POST /jobs/:id/retry route guards on (PDR FR9, TDR §7).
 */
export function isDeadLetterFailure(attemptsMade: number, maxAttempts: number, err: unknown): boolean {
  return isPoisonError(err) || attemptsMade >= maxAttempts;
}

function truncate(text: string): string {
  return text.length <= MAX_LAST_ERROR_LENGTH ? text : `${text.slice(0, MAX_LAST_ERROR_LENGTH)}...`;
}

/**
 * Mirrors queue lifecycle events into the jobs table so Postgres — not the
 * Redis queue — is the source of truth for status (PDR §6):
 *
 *   active    -> processing
 *   completed -> completed   (attempts = final attempt count, last_error cleared)
 *   failed    -> failed      (retry scheduled: attempts + last_error recorded)
 *   failed    -> dead_letter (retry budget exhausted, or a poison message)
 *
 * Row identity is the envelope's idempotencyKey (UNIQUE in Postgres): BullMQ
 * job ids are auto-generated and unrelated to the jobs.id uuid.
 *
 * All writes are fire-and-forget BY DESIGN: they run in event listeners after
 * the delivery outcome is already decided, so a failed write must never
 * change that outcome (a throw after the handler succeeded would make BullMQ
 * retry an already-delivered notification). BullMQ also swallows exceptions
 * thrown inside event listeners, so failures are caught here and logged
 * loudly instead.
 */
export function attachPostgresStatusWriter(worker: Worker, deps: { store: JobsStore; logger: Logger }): void {
  const { store, logger } = deps;

  async function safely(op: string, job: Job, run: (rowId: string) => Promise<unknown>): Promise<void> {
    try {
      const rowId = await resolveRowId(job);
      if (!rowId) return;
      await run(rowId);
    } catch (err) {
      logger.error(
        { err, op, jobId: String(job.id) },
        'postgres status write failed (job continues unaffected)',
      );
    }
  }

  /** Maps a queue job to its postgres row id via the envelope's idempotency key. */
  async function resolveRowId(job: Job): Promise<string | null> {
    const envelope = jobEnvelopeSchema.safeParse(job.data);
    if (!envelope.success) {
      logger.error(
        { jobId: String(job.id) },
        'postgres status write skipped: job data is not a valid notification envelope',
      );
      return null;
    }
    const row = await store.findByIdempotencyKey(envelope.data.idempotencyKey);
    if (!row) {
      logger.error(
        { jobId: String(job.id), idempotencyKey: envelope.data.idempotencyKey },
        'postgres status write skipped: no jobs row for this idempotency key',
      );
      return null;
    }
    return row.id;
  }

  /** Resolves the row, applies the transition, never throws. */
  function write(op: string, job: Job, status: JobStatus, patch?: (job: Job) => StatusPatch): Promise<void> {
    return safely(op, job, (rowId) => store.updateStatus(rowId, status, patch?.(job)));
  }

  // Listeners return the never-rejecting promise so tests (and BullMQ's own
  // internals) can await the write.
  worker.on('active', (job) => write('processing', job, 'processing'));

  worker.on('completed', (job) =>
    write('completed', job, 'completed', (j) => ({
      // attemptsMade is already post-increment when 'completed' fires, so it
      // holds the total attempts used. Clearing last_error keeps the row
      // honest after a flaky job finally lands.
      attempts: j.attemptsMade,
      lastError: null,
    })),
  );

  worker.on('failed', (job, err) => {
    if (!job) {
      // Job unavailable (moved to the failed set outside the worker); the
      // lifecycle logger already reported it. Nothing to write.
      return undefined;
    }
    return safely('failed', job, async (rowId) => {
      const attemptsMade = job.attemptsMade;
      const maxAttempts = job.opts.attempts ?? 1;
      const patch = { attempts: attemptsMade, lastError: truncate(err.message) };
      if (isDeadLetterFailure(attemptsMade, maxAttempts, err)) {
        await store.updateStatus(rowId, 'dead_letter', patch);
        logger.error(
          { jobId: String(job.id), attempts: attemptsMade, maxAttempts, err },
          'job dead-lettered in postgres',
        );
      } else {
        await store.updateStatus(rowId, 'failed', patch);
        logger.info(
          { jobId: String(job.id), attempts: attemptsMade, maxAttempts },
          'job marked failed in postgres (retry scheduled)',
        );
      }
    });
  });
}
