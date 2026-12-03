import { existsSync, readFileSync, readdirSync } from 'node:fs';
import * as path from 'node:path';
import { Pool, type PoolClient, type QueryResultRow } from 'pg';

import { resolveDatabaseSsl } from '../../config/env';
import { configurePgTypeParsers } from '../parsers';

function poolFor(connectionString: string, max: number): Pool {
  return new Pool({
    connectionString,
    max,
    ssl: resolveDatabaseSsl(connectionString)
      ? { rejectUnauthorized: false }
      : undefined,
  });
}

/**
 * Session-level advisory lock key that serializes migration runs. Any
 * fixed bigint works; it only has to be the same for every migrator
 * and unused by the application (NexusFlow takes no other advisory
 * locks).
 */
export const MIGRATION_LOCK_KEY = 7_405_118_263;

export interface MigrationResult {
  readonly filename: string;
  readonly applied: boolean;
}

/**
 * Applies numbered SQL migrations from the migrations directory in lexical
 * order, tracking applied files in `schema_migrations`. Each migration runs
 * in its own transaction; a failure aborts the migration and leaves the
 * database unchanged for that file.
 *
 * Safe to run concurrently: the whole run happens on one connection that
 * holds `pg_advisory_lock(MIGRATION_LOCK_KEY)`, so concurrent migrators
 * (overlapping deploys, restarts, a scaled-out api running migrations at
 * startup) wait for each other, and each later migrator skips the files
 * the first one applied. The lock is released explicitly, and PostgreSQL
 * also releases it if the connection drops.
 */
export async function applyMigrations(
  connectionString: string,
  migrationsDir?: string,
): Promise<MigrationResult[]> {
  const dir = resolveMigrationsDir(migrationsDir);
  const files = readdirSync(dir)
    .filter((f) => f.endsWith('.sql'))
    .sort((a, b) => a.localeCompare(b));

  configurePgTypeParsers();
  const pool = poolFor(connectionString, 1);

  try {
    const client = await pool.connect();

    try {
      await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_KEY]);

      try {
        return await applyPending(client, dir, files);
      } finally {
        // Never mask the migration's own error: if the connection is
        // gone, PostgreSQL has already released the session lock.
        await client
          .query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_KEY])
          .catch(() => undefined);
      }
    } finally {
      client.release();
    }
  } finally {
    await pool.end();
  }
}

/** Applies the not-yet-tracked files. Caller holds the migration lock. */
async function applyPending(
  client: PoolClient,
  dir: string,
  files: readonly string[],
): Promise<MigrationResult[]> {
  await client.query(`
    CREATE TABLE IF NOT EXISTS schema_migrations (
      filename TEXT PRIMARY KEY,
      applied_at TIMESTAMPTZ NOT NULL
    )
  `);

  const results: MigrationResult[] = [];

  for (const filename of files) {
    const already = await client.query<{ filename: string }>(
      'SELECT filename FROM schema_migrations WHERE filename = $1',
      [filename],
    );

    if (already.rows.length > 0) {
      results.push({ filename, applied: false });
      continue;
    }

    const sql = readFileSync(path.join(dir, filename), 'utf8');

    try {
      await client.query('BEGIN');
      await client.query(sql);
      await client.query(
        'INSERT INTO schema_migrations (filename, applied_at) VALUES ($1, now())',
        [filename],
      );
      await client.query('COMMIT');
      results.push({ filename, applied: true });
    } catch (error) {
      await client.query('ROLLBACK');
      throw new Error(
        `Migration ${filename} failed: ${(error as Error).message}`,
      );
    }
  }

  return results;
}

export async function checkDatabaseReachable(
  connectionString: string,
): Promise<string> {
  // TLS-aware pool: the boot-time reachability check (main.ts) and the
  // migrate script honor DATABASE_SSL / sslmode=require, like the app
  // pool. Startup fails against TLS-mandating endpoints without TLS —
  // and equally fails against non-TLS endpoints if TLS is forced (the
  // pg client does not fall back to plaintext).
  const pool = poolFor(connectionString, 1);

  try {
    const result = await pool.query<QueryResultRow>('SELECT 1 AS ok');

    if (result.rows.length === 0 || result.rows[0].ok !== 1) {
      throw new Error('unexpected response from database');
    }

    const version = await pool.query<QueryResultRow>('SELECT version()');

    return version.rows[0].version as string;
  } finally {
    await pool.end();
  }
}

/**
 * Locates the directory holding the numbered `*.sql` migrations.
 * Exported for unit testing; `applyMigrations` uses it internally.
 */
export function resolveMigrationsDir(migrationsDir?: string): string {
  const candidates = [
    migrationsDir,
    // Running from dist/ (compiled): SQL copied next to the applier via
    // nest-cli assets. Running from source (ts-node/tests): the applier
    // source file lives in the migrations directory itself. In both
    // layouts the SQL files sit directly in __dirname.
    __dirname,
    // Fallback for any other working directory inside the repository.
    path.join(process.cwd(), 'src', 'database', 'migrations'),
  ].filter((c): c is string => typeof c === 'string');

  for (const candidate of candidates) {
    if (existsSync(candidate) && existsSync(path.join(candidate, '001_initial_workflow_definition.sql'))) {
      return candidate;
    }
  }

  throw new Error(`Migrations directory not found (tried: ${candidates.join(', ')})`);
}
