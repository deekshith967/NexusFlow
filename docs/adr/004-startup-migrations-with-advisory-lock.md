# ADR 004: Run migrations at api startup, serialized by an advisory lock

- Status: Accepted
- Date: 2026-12-03
- Scope: deployment and migration tooling only. Supersedes the
  migration part of ADR 001 decision 6 ("migrations run once per deploy
  from the api service's `preDeployCommand`; concurrent migrates are
  not coordinated"). No architecture-contract change: schema, state
  machines, transaction boundaries, outbox, claim/lease/fencing, and
  failure policies are untouched.

## Context

The final completion audit found that `render.yaml` put the `api`
service on `plan: free` and relied on `preDeployCommand: npm run
migrate:prod`. Render runs pre-deploy commands only on paid instance
types (the README's own zero-cost section already noted this), so the
blueprint as written would skip migrations and boot every role against
an empty schema.

Moving migrations into the start command fixes that, but the old
migrator was not safe to run concurrently. Restarts, overlapping
zero-downtime deploys, or more than one api instance could start two
migrators at once. A new real-PostgreSQL test reproduced the failure:
four concurrent migrators on an empty database failed with
`duplicate key value violates unique constraint "pg_type_typname_nsp_index"`.

## Decision

1. `applyMigrations` runs the whole migration pass on a single
   connection holding the session-level advisory lock
   `pg_advisory_lock(MIGRATION_LOCK_KEY)`. Concurrent migrators wait,
   then skip the files already recorded in `schema_migrations`. The
   lock is released explicitly; PostgreSQL also releases it if the
   connection drops. Each migration file still runs in its own
   transaction, as before.
2. The Render `api` service runs
   `node dist/migrate.js && exec node dist/main.js` and has no
   `preDeployCommand`. A failed migration stops the app from starting,
   so the deploy fails its health check instead of serving on a broken
   schema. `exec` keeps signal delivery (graceful shutdown) unchanged.
3. The `api` service stays on the Free plan. Moving it to a paid plan
   with `preDeployCommand` remains a valid option. The advisory lock
   keeps both setups safe.

## Alternatives considered

- Paid plan + `preDeployCommand`: works, but adds cost to the
  blueprint's only free service, and still left the migrator unsafe
  if anyone ran it twice.
- Startup migration without a lock: only safe with exactly one
  instance and no overlapping deploys, which Render does not
  guarantee.

## Consequences

- The scheduler, worker, and relay can start before the api has
  migrated. Their poll loops already catch and log errors and retry,
  so they recover once the schema exists.
- Migrations can now run from any number of processes without
  coordination. Tests:
  `test/database/migrations-concurrency.spec.ts` (concurrent migrators
  on an empty database; a migrator waits while another holds the
  lock).
- Still unverified: a real Render deploy. This change is checked by
  tests and review, not against a live Render account.
