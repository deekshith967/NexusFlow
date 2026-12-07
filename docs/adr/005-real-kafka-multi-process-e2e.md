# ADR 005: Real-Kafka, multi-process end-to-end verification

- Status: Accepted
- Date: 2026-12-04
- Scope: verification tooling only. No architecture-contract change and
  no change under `src/`: schema, state machines, transaction
  boundaries, lock order, outbox, claim/lease/fencing ownership, retry
  semantics, and failure policies are untouched. Nothing here claims
  exactly-once execution.

## Context

The completion audit of master at `5fd8897` found that every
correctness property is tested in a single process against real
PostgreSQL (19 suites, 171 tests), but the distributed shape the
contract describes (section A: one API, one or more schedulers,
workers, and relays, with Kafka as the dispatch transport) has never
run:

- Every integration test and the CI demo use `MemoryMessageTransport`
  (`test/helpers/engine.ts`, `scripts/e2e-demo.ts`). No dispatch
  message has been produced to, or consumed from, a real broker. Only
  topic creation was checked against Apache Kafka 4.3.1 (PR #8), with
  throwaway scripts that are not in the repository.
- No two NexusFlow processes have ever cooperated. Multiple schedulers
  and relays are proven only as concurrent instances inside one Jest
  process.
- Worker crash recovery is simulated by abandoning an in-process
  handler, not by killing a process that holds a Kafka group
  membership.
- The `Dockerfile` has never been built (README, "Docker").
- Unverified risk: the worker runs each handler inside kafkajs
  `eachMessage` with default consumer settings (30 s session timeout,
  one message at a time). A handler running longer than the session
  timeout may cause a rebalance and redelivery. Database fencing should
  make that safe, but neither the safety nor the liveness effect has
  been observed.

Contract H ("Multiple scheduler instances may operate concurrently",
"Kafka is used for dispatch and event transport", "Worker shutdown
stops new consumption and permits lease-based recovery") and the
crash/recovery matrix (section E) cannot be called verified for the
real transport without running it. This needs a broker and several
processes, which needs local orchestration infrastructure that the
repository does not have. AGENTS.md requires recording that
infrastructure before adding it.

## Decision

Add a self-contained, local and CI-only verification harness. It uses
only components already in the Phase 1 scope (PostgreSQL, Kafka, and
the NexusFlow roles) and is not a deployment path.

1. **`docker-compose.e2e.yml`** (project name `nexusflow-e2e`):
   - `postgres:18` and `apache/kafka:4.3.1` (single-node KRaft, topic
     auto-creation disabled so the relay's `ensureTopics` is
     exercised, as on managed brokers).
   - One image built from the existing `Dockerfile`, run as 1 `api`,
     2 `scheduler`, 2 `worker`, and 2 `outbox-relay` containers, all
     with `NEXUSFLOW_TRANSPORT=kafka`, `KAFKA_TOPIC_PARTITIONS=3`,
     `KAFKA_TOPIC_REPLICATION_FACTOR=1`.
   - The `api` container uses the Render start command
     (`node dist/migrate.js && exec node dist/main.js`); the other
     roles start immediately and rely on their poll loops retrying
     until the schema exists (ADR 004, Consequences).
   - Every container gets a distinct `NEXUSFLOW_SERVICE_ID`. In
     containers every process is PID 1, so claim and lease owner names
     (`relay-<serviceId>-<pid>`, `sched-<serviceId>-<pid>`) must not
     rely on the PID for uniqueness. Two relays sharing an owner name
     would defeat the relay's ownership guard.
   - A short `NEXUSFLOW_LEASE_MS` (5 s) so lease-expiry recovery is
     observable within the run.
   - Only test credentials: one API key and the PostgreSQL password,
     marked in the file as test-only values. Non-default host ports so
     the harness cannot collide with other local PostgreSQL or Kafka
     containers. Torn down with `down -v`.
2. **`scripts/kafka-e2e.mjs`**, a driver with no new dependencies (uses
   `fetch` and the existing `pg` package). It drives the public HTTP
   API, asserts on PostgreSQL state, and uses `docker` commands to
   inject failures. Scenarios, each on a fresh workflow run:
   1. **Happy path:** a fan-out/fan-in DAG reaches `SUCCEEDED` with
      tasks executed by more than one worker container.
   2. **Worker kill:** `docker kill` a worker during a `sleep` task.
      The lease expires, a scheduler reclaims with a higher fencing
      token, the other worker executes it, and the run succeeds.
   3. **Scheduler and relay kill:** kill one scheduler and one relay
      mid-run; the survivors finish the run.
   4. **Kafka outage:** stop the broker, start a run, and confirm
      outbox rows stay durable and unpublished. Restart the broker and
      confirm the run completes.
   5. **Long task (observation):** a `sleep` task longer than the
      consumer session timeout. The run must succeed with one
      successful attempt. Any redelivery or rebalance is reported, not
      hidden.
   6. **Failure policies over Kafka:** one `FAIL_WORKFLOW` and one
      `SKIP_DOWNSTREAM` run reach the states that the in-process tests
      already assert.

   Assertions for every run come from PostgreSQL, never from Kafka
   offsets (contract E): the expected run and task states; exactly one
   `SUCCEEDED` attempt per succeeded task; strictly increasing fencing
   tokens across a task's attempts; no unpublished outbox rows after
   the run completes; and no successful completion recorded for a
   stale fencing token.
3. **`npm run e2e:kafka`** runs the harness and always tears it down.
4. **A separate CI job** (`kafka-e2e`) runs it on GitHub Actions. It is
   not part of `npm test`, so the Jest suite totals do not change.

If the harness exposes a defect, work stops and the defect is
reported. Fixes land as separate changes; any fix that touches a
contract decision gets its own ADR first.

## Affected invariants

None are changed. The harness observes invariants 7-15 (logical task
uniqueness, single valid lease, fencing on every ownership change,
atomic claim and attempt, fenced completion, stale-worker exclusion,
terminal immutability, dependency activation, transactional outbox)
across real processes instead of in one process.

## Concurrency implications

No code paths change. For the first time, schedulers, relays, and
workers run as separate OS processes with independent connection
pools and a real Kafka consumer group. The harness requires distinct
service IDs per process (see Decision 1). Deployments that set
`NEXUSFLOW_SERVICE_ID` must also keep it unique per instance. Render
injects the same environment into every instance of a scaled service,
so `render.yaml` leaves it unset (the default includes a timestamp).

## Failure and recovery implications

No recovery logic changes. The harness checks these rows of contract E
against real processes: worker crash during execution, scheduler
crash, Kafka unavailable, and process force-killed. A relay killed
mid-run and a rebalance may also produce duplicate deliveries, but the
harness cannot force the exact "published but not yet marked" timing;
that row and "worker receives a duplicate dispatch" stay covered by the
in-process tests. Graceful shutdown is not exercised by the harness.

## Transaction boundaries

Unchanged. All assertions are read-only queries made after each
scenario.

## Testing implications

- New: the `npm run e2e:kafka` harness and the `kafka-e2e` CI job.
  Because the CI job builds the image from the `Dockerfile`, it also
  becomes the first verification of the `Dockerfile`.
- Unchanged: the Jest suites (19 suites, 171 tests) and the existing CI
  `verify` and `demo` jobs.
- Still unverified after this ADR: a live Render deploy, a managed
  broker over TLS with SASL, and the "creation denied but topics
  exist" path. These need external accounts or broker ACLs.

## Alternatives considered

- **Testcontainers inside Jest:** adds a new dev dependency and mixes
  multi-minute, Docker-dependent runs into the unit and integration
  suite. Rejected.
- **Separate processes without Docker** (several `node dist/main.js`
  processes against a host broker): would not exercise the
  `Dockerfile` and still needs a broker from somewhere. Rejected.
- **Verify only on Render with a managed broker:** needs paid
  services and external credentials, is slow to iterate on, and
  cannot inject process kills or broker outages reliably. Kept as the
  later deployment check, not the primary verification.

## Consequences

- The README "Limitations" claims about Kafka, multi-process
  operation, and the `Dockerfile` can be replaced with evidence, or
  with precise defect reports.
- One more CI job, using only images already pinned in the repository
  (`postgres:18` in CI, `node:22.22.0-slim` in the `Dockerfile`) plus
  `apache/kafka:4.3.1`.
- The compose file is verification tooling only. It is not a supported
  production deployment, and `render.yaml` remains the deployment
  blueprint.
