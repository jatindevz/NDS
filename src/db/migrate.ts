import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { loadConfig } from '../config.js';
import { buildLogger } from '../lib/logger.js';
import { closeDbPool, createDbPool } from './client.js';

const migrations = [['001_initial_schema', 'schema.sql'], ['002_notification_outbox', 'outbox.sql']] as const;

/**
 * Applies pending migrations. Transactional: DDL in postgres is atomic, so
 * the schema either lands completely or not at all. Safe to run repeatedly —
 * applied migrations are recorded in schema_migrations and skipped.
 */
export async function runMigrations(opts: {
  databaseUrl: string;
  logger: ReturnType<typeof buildLogger>;
}): Promise<void> {
  const pool = createDbPool({ databaseUrl: opts.databaseUrl, logger: opts.logger });
  try {
    const client = await pool.connect();
    try {
      await client.query('begin');
      // Serialize migration runners, including the first creation of the ledger.
      await client.query("select pg_advisory_xact_lock(hashtext('nds-schema-migrations'))");
      await client.query(`create table if not exists schema_migrations (
        name text primary key, applied_at timestamptz not null default now()
      )`);
      const applied = await client.query('select name from schema_migrations');
      for (const [name, file] of migrations) {
        if (applied.rows.some((row) => row.name === name)) continue;
        const sql = await readFile(path.join(path.dirname(fileURLToPath(import.meta.url)), file), 'utf8');
        await client.query(sql);
        await client.query('insert into schema_migrations (name) values ($1)', [name]);
      }
      await client.query('commit');
      opts.logger.info('database schema is up to date');
    } catch (err) {
      await client.query('rollback').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  } finally {
    await closeDbPool(pool);
  }
}

async function main(): Promise<void> {
  const config = loadConfig();
  const logger = buildLogger({ level: config.logLevel, pretty: !config.isProduction });
  await runMigrations({ databaseUrl: config.databaseUrl, logger });
}

// Only auto-run when invoked directly (`npm run migrate`), not when imported
// by tests or other modules.
const invokedDirectly =
  process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href;
if (invokedDirectly) {
  main().catch((err) => {
    process.stderr.write(`migration failed: ${err instanceof Error ? err.stack : String(err)}\n`);
    process.exit(1);
  });
}
