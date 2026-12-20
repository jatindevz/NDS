import { setTimeout as delay } from 'node:timers/promises';
import type { Logger } from 'pino';
import type { QueryRunner } from '../db/jobs.repository.js';
import type { EnqueueableQueue } from '../services/enqueue.js';

/** Lease one dispatch without holding a SQL connection while waiting for Redis.
 * A crash at any point before acknowledgement makes it eligible again in 5s.
 */
export async function publishNext(db: QueryRunner, queue: EnqueueableQueue): Promise<boolean> {
  const { rows } = await db.query(`
    with next as (
      select id from notification_outbox where available_at <= now()
      order by available_at, id limit 1 for update skip locked
    )
    update notification_outbox o set available_at = now() + interval '5 seconds'
    from next, jobs j where o.id = next.id and o.job_id = j.id
    returning o.id, j.type, j.payload, j.idempotency_key`);
  const dispatch = rows[0];
  if (!dispatch) return false;

  // Retransmit the same BullMQ ID if the previous add succeeded but its ACK was lost.
  await queue.add(
    'notification',
    {
      type: dispatch.type,
      payload: dispatch.payload,
      idempotencyKey: dispatch.idempotency_key,
    },
    { jobId: String(dispatch.id) },
  );
  // Only acknowledge after Redis accepts the job. A failed add leaves the
  // lease in PostgreSQL for another publisher to reclaim after five seconds.
  await db.query('delete from notification_outbox where id = $1', [dispatch.id]);
  return true;
}

export function startOutboxPublisher(db: QueryRunner, queue: EnqueueableQueue, logger: Logger) {
  let stopping = false;
  async function run() {
    while (!stopping) {
      try {
        if (await publishNext(db, queue)) continue;
      } catch (err) {
        logger.error({ err }, 'outbox publication failed; pending dispatch will be retried');
      }
      await delay(250);
    }
  }
  const finished = run();
  return {
    async close() {
      stopping = true;
      await finished;
    },
  };
}
