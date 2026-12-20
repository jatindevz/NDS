import { randomUUID } from 'node:crypto';
import type { Logger } from 'pino';
import { createDbPool } from '../../src/db/client.js';
import { runMigrations } from '../../src/db/migrate.js';

/** Repository tests now create real dispatch intents. Keep them out of any running worker's outbox. */
export async function createIsolatedDatabase(databaseUrl: string, logger: Logger) {
  const schema = 'nds_test_' + randomUUID().replaceAll('-', '');
  const admin = createDbPool({ databaseUrl, logger });
  try {
    await admin.query(`create schema ${schema}`);
    const isolated = new URL(databaseUrl);
    isolated.searchParams.set('options', `-c search_path=${schema}`);
    await runMigrations({ databaseUrl: isolated.href, logger });
    const pool = createDbPool({ databaseUrl: isolated.href, logger });
    return {
      pool,
      async close() {
        await pool.end();
        try {
          await admin.query(`drop schema ${schema} cascade`);
        } finally {
          await admin.end();
        }
      },
    };
  } catch (err) {
    await admin.end();
    throw err;
  }
}
