/**
 * Real-PostgreSQL tests for concurrent migration runs.
 *
 * render.yaml runs migrations from the api service's start command
 * (Render Free web services do not support preDeployCommand). Restarts,
 * overlapping deploys, or a scaled-out api can therefore start several
 * migrators at once against the same database. The applier serializes
 * them with a session-level PostgreSQL advisory lock, so every
 * migration is applied exactly once and no migrator fails.
 */
import { Pool } from 'pg';

import {
  applyMigrations,
  MIGRATION_LOCK_KEY,
} from '../../src/database/migrations/applier';
import { startTestDb, type TestDb } from '../helpers/test-db';

function withDatabase(connectionString: string, database: string): string {
  const url = new URL(connectionString);
  url.pathname = `/${database}`;
  return url.toString();
}

describe('migration applier concurrency (real PostgreSQL)', () => {
  let db: TestDb;
  let freshDbCounter = 0;

  beforeAll(async () => {
    db = await startTestDb();
  }, 120_000);

  afterAll(async () => {
    await db.stop();
  });

  /** An empty database on the same server (no migrations applied). */
  async function createEmptyDatabase(): Promise<string> {
    freshDbCounter += 1;
    const name = `migrate_race_${process.pid}_${freshDbCounter}`;
    await db.pool.query(`CREATE DATABASE ${name}`);
    return withDatabase(db.connectionString, name);
  }

  it('concurrent migrators on an empty database all succeed and apply each file exactly once', async () => {
    const url = await createEmptyDatabase();

    const runs = await Promise.all(
      Array.from({ length: 4 }, () => applyMigrations(url)),
    );

    // Every migrator saw the same file list; across all of them each file
    // was applied by exactly one migrator and skipped by the others.
    const filenames = runs[0].map((r) => r.filename);
    expect(filenames.length).toBeGreaterThanOrEqual(3);

    for (const filename of filenames) {
      const appliedBy = runs.filter((run) =>
        run.some((r) => r.filename === filename && r.applied),
      );
      expect(appliedBy).toHaveLength(1);
    }

    const pool = new Pool({ connectionString: url, max: 1 });

    try {
      const tracked = await pool.query<{ filename: string }>(
        'SELECT filename FROM schema_migrations ORDER BY filename',
      );
      expect(tracked.rows.map((r) => r.filename)).toEqual(filenames);
    } finally {
      await pool.end();
    }
  }, 60_000);

  it('waits for a migrator that holds the lock instead of running alongside it', async () => {
    const url = await createEmptyDatabase();
    const holderPool = new Pool({ connectionString: url, max: 1 });
    const holder = await holderPool.connect();

    try {
      await holder.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_KEY]);

      let finished = false;
      const pending = applyMigrations(url).then((results) => {
        finished = true;
        return results;
      });

      await new Promise((resolve) => setTimeout(resolve, 500));
      expect(finished).toBe(false);

      const tablesWhileLocked = await holder.query(
        "SELECT 1 FROM pg_tables WHERE tablename = 'schema_migrations'",
      );
      expect(tablesWhileLocked.rowCount).toBe(0);

      await holder.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_KEY]);

      const results = await pending;
      expect(results.every((r) => r.applied)).toBe(true);
    } finally {
      holder.release();
      await holderPool.end();
    }
  }, 60_000);
});
