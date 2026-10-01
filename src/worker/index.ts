import type { Redis } from 'ioredis';
import { loadConfig } from '../config.js';
import { buildLogger } from '../lib/logger.js';
import { createRedisClient } from '../lib/redis.js';
import { createDbPool, asQueryRunner, pingDatabase, closeDbPool } from '../db/client.js';
import { createPgJobsStore } from '../db/jobs.repository.js';
import { createNotificationsWorker } from './notifications-worker.js';
import { registerGracefulShutdown } from './graceful.js';
import { buildHandlerRegistry } from '../handlers/registry.js';

/**
 * Registry is built from config: email via Resend when credentials exist,
 * webhook always. Missing config surfaces as a startup warning and the
 * affected job type fails unrecoverably at processing time — visible, not
 * silent.
 */

async function main(): Promise<void> {
  const config = loadConfig();
  const logger = buildLogger({ level: config.logLevel, pretty: !config.isProduction });
  const { registry, warnings } = buildHandlerRegistry({ config, logger });
  for (const warning of warnings) {
    logger.warn(warning);
  }

  process.on('unhandledRejection', (err) => {
    logger.fatal({ err }, 'unhandled rejection in worker process');
    process.exit(1);
  });

  let redis: Redis;
  try {
    redis = await createRedisClient({
      url: config.redisUrl,
      connectTimeoutMs: 5_000,
      logger,
    });
  } catch (err) {
    logger.fatal({ err }, 'cannot reach redis at startup — failing fast');
    process.exit(1);
  }

  // Postgres is the source of truth for status; a worker that cannot write
  // status is half-up, so fail fast here rather than degrade silently.
  const db = createDbPool({ databaseUrl: config.databaseUrl, logger });
  try {
    await pingDatabase(asQueryRunner(db));
  } catch (err) {
    logger.fatal({ err }, 'cannot reach postgres at startup — failing fast');
    await closeDbPool(db).catch(() => {});
    void redis.quit().catch(() => redis.disconnect());
    process.exit(1);
  }
  const store = createPgJobsStore(asQueryRunner(db));

  const worker = createNotificationsWorker({
    connection: redis,
    registry,
    logger,
    concurrency: config.workerConcurrency,
    rateLimitPerSec: config.rateLimitPerSec,
    store,
  });

  registerGracefulShutdown({
    components: [
      { name: 'worker', close: () => worker.close() },
      { name: 'postgres', close: () => closeDbPool(db).then(() => undefined) },
      { name: 'redis', close: async () => void (await redis.quit()), forceKill: () => redis.disconnect() },
    ],
    signals: ['SIGTERM', 'SIGINT'],
    timeoutMs: config.gracefulShutdownTimeoutMs,
    logger,
    onShutdownComplete: ({ clean }) => process.exit(clean ? 0 : 1),
  });

  logger.info(
    {
      queue: 'notifications',
      concurrency: config.workerConcurrency,
      rateLimitPerSec: config.rateLimitPerSec,
      statusPersistence: 'postgres',
      pid: process.pid,
    },
    'worker started',
  );
}

main().catch((err) => {
  // Logger may not exist yet (config can fail to load); stderr is the floor.
  process.stderr.write(`fatal startup error: ${err instanceof Error ? err.stack : String(err)}\n`);
  process.exit(1);
});
