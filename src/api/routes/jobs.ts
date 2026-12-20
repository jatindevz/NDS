import { isDeepStrictEqual } from 'node:util';
import { Router, type RequestHandler } from 'express';
import { InvalidJobError, parseJobRequest } from '../../jobs/schemas.js';
import { JOB_STATUSES, type JobRecord, type ApiJobsStore } from '../../db/jobs.repository.js';
import { ConflictError, NotFoundError, ValidationError } from '../errors.js';
import { requireBearerToken } from '../middleware/auth.js';

/**
 * API responses use snake_case to mirror the request format and the database
 * schema (PDR §6/§7) — no client-side translation between what you send,
 * what you store, and what you read back.
 */
function serializeJob(job: JobRecord): Record<string, unknown> {
  return {
    id: job.id,
    idempotency_key: job.idempotencyKey,
    type: job.type,
    payload: job.payload,
    status: job.status,
    attempts: job.attempts,
    max_attempts: job.maxAttempts,
    last_error: job.lastError,
    created_at: job.createdAt,
    updated_at: job.updatedAt,
  };
}

export function buildJobsRouter(deps: { store: ApiJobsStore; apiKey: string | undefined }): Router {
  const router = Router();
  const authenticate: RequestHandler = requireBearerToken(deps.apiKey);
  router.use(authenticate);

  /**
   * FR1/FR2: enqueue with idempotency. The database unique constraint
   * arbitrates concurrent duplicates; only genuinely new rows reach the
   * outbox. External delivery still needs its own idempotency key.
   */
  router.post('/jobs', (req, res, next) => {
    void (async () => {
      let parsed;
      try {
        parsed = parseJobRequest(req.body);
      } catch (err) {
        if (err instanceof InvalidJobError) {
          next(new ValidationError(err.message));
          return;
        }
        throw err;
      }

      // 201 means the job and dispatch intent committed. The worker sends later.
      const { job, created } = await deps.store.createOrGetJob({
        idempotencyKey: parsed.idempotencyKey,
        type: parsed.type,
        payload: parsed.payload,
      });
      if (
        !created &&
        (job.type !== parsed.type || !isDeepStrictEqual(job.payload, parsed.payload))
      ) {
        throw new ConflictError('key_reused', 'This key already identifies a different request');
      }
      res.status(created ? 201 : 200).json(serializeJob(job));
    })().catch(next);
  });

  router.get('/jobs/:id', (req, res, next) => {
    void (async () => {
      const job = await deps.store.findById(req.params.id ?? '');
      if (!job) {
        throw new NotFoundError('job');
      }
      res.status(200).json(serializeJob(job));
    })().catch(next);
  });

  router.get('/jobs', (req, res, next) => {
    void (async () => {
      const status = req.query.status;
      // FR9: dead-letter listing must work; other statuses are filterable too.
      const allowed = JOB_STATUSES.find((s) => s === status);
      if (status !== undefined && !allowed) {
        throw new ValidationError(`status: must be one of ${JOB_STATUSES.join(', ')}`);
      }
      const jobs = await deps.store.listByStatus(allowed);
      res.status(200).json({ jobs: jobs.map(serializeJob) });
    })().catch(next);
  });

  /**
   * FR9 / TDR §7: manually re-queue a dead-lettered job. Resets attempts so
   * the job gets a fresh retry budget; guarded against non-DLQ jobs with 409.
   */
  router.post('/jobs/:id/retry', (req, res, next) => {
    void (async () => {
      const id = req.params.id ?? '';
      const updated = await deps.store.retryDeadLetter(id);
      if (!updated) {
        const job = await deps.store.findById(id);
        if (!job) throw new NotFoundError('job');
        throw new ConflictError('not_in_dead_letter', `job is '${job.status}', not 'dead_letter'`);
      }
      res.status(200).json(serializeJob(updated));
    })().catch(next);
  });

  return router;
}
