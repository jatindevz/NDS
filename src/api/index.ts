import { registerGracefulShutdown } from '../worker/graceful.js';
import { loadConfig } from '../config.js';
import { buildLogger } from '../lib/logger.js';
import { Redis } from 'ioredis';
import { createDbPool } from '../db/client.js';
import { createApp } from './server.js';

async function main(): Promise<void> {
  const config = loadConfig();
  const logger = buildLogger({ level: config.logLevel, pretty: !config.isProduction });

  process.on('unhandledRejection', (err) => {
    logger.fatal({ err }, 'unhandled rejection in api process');
    process.exit(1);
  });

  // POST /jobs only needs PostgreSQL. Redis is a health probe here, so even
  // a cold start during a queue outage can safely accept orders into the outbox.
  const redis = new Redis(config.redisUrl, {
    enableOfflineQueue: false,
    maxRetriesPerRequest: 1,
    connectTimeout: 5000,
  });
  redis.on('error', (err) => logger.warn({ err }, 'Redis health probe unavailable'));
  const db = createDbPool({ databaseUrl: config.databaseUrl, logger });

  await db.query('select 1');
  const app = createApp({ config, db, redis, logger });
  const server = app.listen(config.port, () => {
    logger.info({ port: config.port, pid: process.pid }, 'api listening');
  });

  registerGracefulShutdown({
    signals: ['SIGINT', 'SIGTERM'],
    timeoutMs: config.gracefulShutdownTimeoutMs,
    logger,
    components: [
      {
        name: 'http',
        close: () =>
          new Promise<void>((resolve, reject) =>
            server.close((err) => (err ? reject(err) : resolve())),
          ),
        forceKill: () => server.closeAllConnections(),
      },
      {
        name: 'redis',
        close: async () => {
          if (redis.status === 'ready') await redis.quit();
          else redis.disconnect();
        },
        forceKill: () => redis.disconnect(),
      },
      { name: 'postgres', close: () => db.end() },
    ],
    onShutdownComplete: ({ clean }) => {
      if (!clean) process.exit(1);
    },
  });
}

main().catch((err) => {
  process.stderr.write(`fatal startup error: ${err instanceof Error ? err.stack : String(err)}\n`);
  process.exit(1);
});
