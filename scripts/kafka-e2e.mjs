#!/usr/bin/env node
/**
 * Real-Kafka, multi-process end-to-end harness (ADR 005).
 *
 *   npm run e2e:kafka            build, start, run every scenario, tear down
 *   npm run e2e:kafka -- --keep  leave the stack running afterwards
 *
 * Starts docker-compose.e2e.yml (PostgreSQL, Kafka, and the NexusFlow
 * image as 1 api, 2 schedulers, 2 workers, 2 relays), drives the public
 * HTTP API, injects failures with docker commands, and asserts on
 * PostgreSQL state only (never on Kafka offsets, contract E).
 *
 * Every credential used here is a throwaway test value that also
 * appears in docker-compose.e2e.yml. Container logs are written to
 * E2E_LOG_DIR (default: a new directory under the OS temp dir).
 *
 * Requires Docker with Compose v2. No dependencies beyond the repo's
 * own `pg` package.
 */
import { spawnSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import pg from 'pg';

const REPO = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const COMPOSE_FILE = path.join(REPO, 'docker-compose.e2e.yml');
const PROJECT = 'nexusflow-e2e';
// Host ports stay below the OS dynamic range (49152+ on Windows), where
// Hyper-V reserves blocks that change across reboots. Override with
// E2E_PG_PORT / E2E_API_PORT (also read by docker-compose.e2e.yml).
const PG_PORT = process.env.E2E_PG_PORT ?? '25432';
const API = `http://127.0.0.1:${process.env.E2E_API_PORT ?? '23000'}`;
const DATABASE_URL =
  `postgres://nexusflow:nexusflow-e2e-test-only@127.0.0.1:${PG_PORT}/nexusflow`;
const API_KEY = 'nexusflow-e2e-test-only-key';
const TENANT = '11111111-1111-4111-8111-111111111111';
const LEASE_MS = 5000;
const KEEP = process.argv.includes('--keep');
const LOG_DIR =
  process.env.E2E_LOG_DIR ??
  path.join(tmpdir(), `nexusflow-kafka-e2e-${Date.now()}`);
const APP_SERVICES = [
  'api',
  'scheduler-1',
  'scheduler-2',
  'worker-1',
  'worker-2',
  'relay-1',
  'relay-2',
];

// ---------------------------------------------------------------------------
// Utilities
// ---------------------------------------------------------------------------

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const stamp = () => new Date().toISOString().slice(11, 19);
const log = (msg) => console.log(`[${stamp()}] ${msg}`);

function compose(args, { inherit = false, allowFail = false } = {}) {
  const result = spawnSync(
    'docker',
    ['compose', '-f', COMPOSE_FILE, '-p', PROJECT, ...args],
    {
      cwd: REPO,
      encoding: 'utf8',
      stdio: inherit ? 'inherit' : 'pipe',
      maxBuffer: 64 * 1024 * 1024,
    },
  );

  if (result.status !== 0 && !allowFail) {
    throw new Error(
      `docker compose ${args.join(' ')} failed (exit ${result.status}): ${result.stderr ?? ''}`.trim(),
    );
  }

  return result.stdout ?? '';
}

async function api(method, route, body) {
  const res = await fetch(`${API}${route}`, {
    method,
    headers: {
      'content-type': 'application/json',
      authorization: `Bearer ${API_KEY}`,
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await res.text();
  let parsed;

  try {
    parsed = JSON.parse(text);
  } catch {
    parsed = { raw: text };
  }

  return { status: res.status, body: parsed };
}

async function expectStatus(label, promise, expected) {
  const res = await promise;

  if (res.status !== expected) {
    throw new Error(
      `${label}: expected HTTP ${expected}, got ${res.status} ${JSON.stringify(res.body).slice(0, 300)}`,
    );
  }

  return res.body;
}

async function waitFor(label, fn, { timeoutMs, intervalMs = 500 }) {
  const deadline = Date.now() + timeoutMs;
  let last;

  while (Date.now() < deadline) {
    last = await fn();

    if (last) {
      return last;
    }

    await sleep(intervalMs);
  }

  throw new Error(`Timed out after ${timeoutMs} ms waiting for ${label}`);
}

function task(taskKey, dependencies = [], overrides = {}) {
  return {
    taskKey,
    handlerType: 'echo',
    handlerVersion: '1',
    configuration: {},
    timeoutMs: 30_000,
    failurePolicy: 'FAIL_WORKFLOW',
    dependencies,
    ...overrides,
  };
}

// ---------------------------------------------------------------------------
// Workflow helpers (HTTP API) and state queries (PostgreSQL)
// ---------------------------------------------------------------------------

let pool;

async function publishWorkflow(name, tasks) {
  const wf = await expectStatus(
    `create workflow ${name}`,
    api('POST', '/workflows', { name: `${name}-${Date.now().toString(36)}` }),
    201,
  );
  const version = await expectStatus(
    `create version for ${name}`,
    api('POST', `/workflows/${wf.workflow_id}/versions`, { tasks }),
    201,
  );
  await expectStatus(
    `publish ${name}`,
    api('POST', `/versions/${version.workflow_version_id}/publish`),
    200,
  );
  return wf.workflow_id;
}

async function startRun(workflowId, label) {
  const run = await expectStatus(
    `start run ${label}`,
    api('POST', `/workflows/${workflowId}/runs`, {
      idempotencyKey: `${label}-${Date.now()}`,
      input: { scenario: label },
    }),
    201,
  );
  return run.workflow_run_id;
}

async function runState(runId) {
  const { rows } = await pool.query(
    'SELECT state FROM workflow_runs WHERE workflow_run_id = $1',
    [runId],
  );
  return rows[0]?.state ?? null;
}

async function waitForRun(runId, states, timeoutMs) {
  return waitFor(
    `run ${runId} to reach ${states.join('/')}`,
    async () => {
      const state = await runState(runId);
      return states.includes(state) ? state : null;
    },
    { timeoutMs },
  );
}

async function taskStates(runId) {
  const { rows } = await pool.query(
    'SELECT task_key, state FROM task_executions WHERE workflow_run_id = $1',
    [runId],
  );
  return Object.fromEntries(rows.map((r) => [r.task_key, r.state]));
}

async function attemptsFor(runId) {
  const { rows } = await pool.query(
    `SELECT te.task_key, te.state AS task_state,
            te.fencing_token::int AS task_fencing_token,
            a.attempt_number, a.state, a.worker_id,
            a.fencing_token::int AS fencing_token
     FROM task_executions te
     LEFT JOIN task_attempts a ON a.task_execution_id = te.task_execution_id
     WHERE te.workflow_run_id = $1
     ORDER BY te.task_key, a.attempt_number`,
    [runId],
  );
  return rows;
}

async function unpublishedFor(runId) {
  const { rows } = await pool.query(
    `SELECT count(*)::int AS n FROM outbox_events
     WHERE workflow_run_id = $1 AND published_at IS NULL`,
    [runId],
  );
  return rows[0].n;
}

/**
 * Checks that hold for every run, whatever the scenario:
 * - expected run state and task states;
 * - every SUCCEEDED task has exactly one SUCCEEDED attempt, and that
 *   attempt carries the task's highest fencing token (no stale success);
 * - fencing tokens strictly increase with attempt number;
 * - every outbox event of the run is eventually published.
 * Returns the attempt rows for scenario-specific checks.
 */
async function assertRun(runId, expectedRunState, expectedTasks) {
  const state = await runState(runId);

  if (state !== expectedRunState) {
    throw new Error(`run state ${state}, expected ${expectedRunState}`);
  }

  const tasks = await taskStates(runId);

  for (const [key, expected] of Object.entries(expectedTasks)) {
    if (tasks[key] !== expected) {
      throw new Error(`task ${key} is ${tasks[key]}, expected ${expected}`);
    }
  }

  const rows = await attemptsFor(runId);
  const byTask = new Map();

  for (const row of rows) {
    if (!byTask.has(row.task_key)) {
      byTask.set(row.task_key, []);
    }

    if (row.attempt_number !== null) {
      byTask.get(row.task_key).push(row);
    }
  }

  for (const [key, attempts] of byTask) {
    for (let i = 1; i < attempts.length; i += 1) {
      if (attempts[i].fencing_token <= attempts[i - 1].fencing_token) {
        throw new Error(`task ${key}: fencing tokens do not strictly increase`);
      }
    }

    const succeeded = attempts.filter((a) => a.state === 'SUCCEEDED');

    if (tasks[key] === 'SUCCEEDED') {
      if (succeeded.length !== 1) {
        throw new Error(`task ${key}: ${succeeded.length} SUCCEEDED attempts, expected 1`);
      }

      const maxToken = Math.max(...attempts.map((a) => a.fencing_token));

      if (succeeded[0].fencing_token !== maxToken) {
        throw new Error(`task ${key}: success recorded for a stale fencing token`);
      }
    } else if (succeeded.length > 0) {
      throw new Error(`task ${key} is ${tasks[key]} but has a SUCCEEDED attempt`);
    }
  }

  await waitFor(
    `all outbox events of run ${runId} to be published`,
    async () => (await unpublishedFor(runId)) === 0,
    { timeoutMs: 60_000 },
  );

  return rows;
}

const containerFor = (workerId) => workerId?.match(/^worker-(worker-\d)-/)?.[1];

function summarizeAttempts(rows) {
  const total = rows.filter((r) => r.attempt_number !== null).length;
  const workers = [...new Set(rows.map((r) => containerFor(r.worker_id)).filter(Boolean))];
  return { total, workers };
}

// ---------------------------------------------------------------------------
// Scenarios (numbered as in ADR 005)
// ---------------------------------------------------------------------------

async function scenarioHappyPath() {
  const branches = Array.from({ length: 12 }, (_, i) =>
    task(`branch-${String(i).padStart(2, '0')}`, ['start'], {
      handlerType: 'sleep',
      configuration: { ms: 200 },
    }),
  );
  const workflowId = await publishWorkflow('e2e-happy', [
    task('start'),
    ...branches,
    task('join', branches.map((b) => b.taskKey), {
      handlerType: 'merge',
      configuration: { with: { joined: true } },
    }),
  ]);
  const runId = await startRun(workflowId, 'happy');
  await waitForRun(runId, ['SUCCEEDED', 'FAILED'], 120_000);
  const expected = Object.fromEntries(
    ['start', 'join', ...branches.map((b) => b.taskKey)].map((k) => [k, 'SUCCEEDED']),
  );
  const rows = await assertRun(runId, 'SUCCEEDED', expected);
  const { total, workers } = summarizeAttempts(rows);

  if (workers.length < 2) {
    throw new Error(`only ${workers.join(',') || 'no'} worker container executed tasks`);
  }

  return `14 tasks succeeded, ${total} attempts, executed by ${workers.join(' + ')}`;
}

async function scenarioPolicies() {
  const failWf = await publishWorkflow('e2e-fail-workflow', [
    task('ok1'),
    task('boom', ['ok1'], {
      handlerType: 'fail',
      retryPolicy: { maxAttempts: 2, retryDelayMs: 0 },
      configuration: { failUntilAttempt: 99, retryable: true },
    }),
    task('never', ['boom']),
  ]);
  const skipWf = await publishWorkflow('e2e-skip-downstream', [
    task('flaky-skip', [], {
      handlerType: 'fail',
      retryPolicy: { maxAttempts: 1 },
      failurePolicy: 'SKIP_DOWNSTREAM',
      configuration: { failUntilAttempt: 99, retryable: false },
    }),
    task('sibling'),
    task('combine', ['flaky-skip', 'sibling'], {
      handlerType: 'merge',
      configuration: { with: { combined: true } },
    }),
  ]);
  const failRun = await startRun(failWf, 'fail-workflow');
  const skipRun = await startRun(skipWf, 'skip-downstream');

  await waitForRun(failRun, ['SUCCEEDED', 'FAILED'], 120_000);
  await waitForRun(skipRun, ['SUCCEEDED', 'FAILED'], 120_000);

  const failRows = await assertRun(failRun, 'FAILED', {
    ok1: 'SUCCEEDED',
    boom: 'FAILED',
    never: 'BLOCKED',
  });
  const boomAttempts = failRows.filter((r) => r.task_key === 'boom').length;

  if (boomAttempts !== 2) {
    throw new Error(`boom has ${boomAttempts} attempts, expected 2`);
  }

  await assertRun(skipRun, 'SUCCEEDED', {
    'flaky-skip': 'SKIPPED',
    sibling: 'SUCCEEDED',
    combine: 'SUCCEEDED',
  });

  return 'FAIL_WORKFLOW run FAILED (boom 2 attempts, never BLOCKED); SKIP_DOWNSTREAM run SUCCEEDED (flaky-skip SKIPPED)';
}

async function scenarioSchedulerRelayKill() {
  const chain = Array.from({ length: 6 }, (_, i) =>
    task(`step-${i}`, i === 0 ? [] : [`step-${i - 1}`], {
      handlerType: 'sleep',
      configuration: { ms: 1500 },
    }),
  );
  const workflowId = await publishWorkflow('e2e-sched-relay-kill', chain);
  const runId = await startRun(workflowId, 'sched-relay-kill');

  await waitFor(
    'step-0 to succeed',
    async () => (await taskStates(runId))['step-0'] === 'SUCCEEDED',
    { timeoutMs: 60_000 },
  );
  log('    killing scheduler-1 and relay-1');
  compose(['kill', 'scheduler-1', 'relay-1']);

  try {
    await waitForRun(runId, ['SUCCEEDED', 'FAILED'], 180_000);
    await assertRun(
      runId,
      'SUCCEEDED',
      Object.fromEntries(chain.map((t) => [t.taskKey, 'SUCCEEDED'])),
    );
  } finally {
    log('    restarting scheduler-1 and relay-1');
    compose(['start', 'scheduler-1', 'relay-1']);
  }

  return '6-step chain finished on scheduler-2 and relay-2 after scheduler-1 and relay-1 were killed; both restarted';
}

async function scenarioWorkerKill() {
  const workflowId = await publishWorkflow('e2e-worker-kill', [
    task('slow', [], {
      handlerType: 'sleep',
      configuration: { ms: 20_000 },
      timeoutMs: 60_000,
    }),
  ]);
  const runId = await startRun(workflowId, 'worker-kill');

  const victim = await waitFor(
    'a worker to start the slow task',
    async () => {
      const rows = await attemptsFor(runId);
      const started = rows.find((r) => r.state === 'STARTED');
      return started ? containerFor(started.worker_id) : null;
    },
    { timeoutMs: 60_000 },
  );
  log(`    slow task running on ${victim}; killing it`);
  compose(['kill', victim]);
  const killedAt = Date.now();

  try {
    await waitForRun(runId, ['SUCCEEDED', 'FAILED'], 180_000);
    const rows = await assertRun(runId, 'SUCCEEDED', { slow: 'SUCCEEDED' });
    const winner = rows.find((r) => r.state === 'SUCCEEDED');

    if (containerFor(winner.worker_id) === victim) {
      throw new Error('the killed worker is recorded as the successful one');
    }

    if (rows[0].state === 'SUCCEEDED') {
      throw new Error('the first attempt succeeded although its worker was killed');
    }

    const seconds = Math.round((Date.now() - killedAt) / 1000);
    return `${victim} killed mid-task; ${containerFor(winner.worker_id)} succeeded on attempt ${winner.attempt_number} (fencing token ${winner.fencing_token}) ${seconds}s after the kill; ${rows.length} attempts in total`;
  } finally {
    log(`    restarting ${victim}`);
    compose(['start', victim]);
  }
}

async function scenarioLongTask() {
  const sleepMs = 45_000;
  const workflowId = await publishWorkflow('e2e-long-task', [
    task('long', [], {
      handlerType: 'sleep',
      configuration: { ms: sleepMs },
      timeoutMs: 120_000,
    }),
  ]);
  const since = new Date().toISOString();
  const runId = await startRun(workflowId, 'long-task');
  await waitForRun(runId, ['SUCCEEDED', 'FAILED'], 240_000);
  const rows = await assertRun(runId, 'SUCCEEDED', { long: 'SUCCEEDED' });

  const workerLogs = compose(
    ['logs', '--no-color', '--since', since, 'worker-1', 'worker-2'],
    { allowFail: true },
  );
  const notable = workerLogs
    .replace(/\x1b\[[0-9;]*m/g, '')
    .split('\n')
    .filter((l) => /stale|rebalanc|crash|not a member|REBALANCE|group|Lease renewal failed/i.test(l))
    .map((l) => l.trim().slice(0, 220));

  return {
    summary: `${sleepMs / 1000}s task succeeded with ${rows.length} attempt(s) and exactly one success; ${notable.length} worker log line(s) mention stale/rebalance/crash`,
    observations: notable.slice(0, 15),
  };
}

async function scenarioKafkaOutage() {
  const workflowId = await publishWorkflow('e2e-kafka-outage', [
    task('a'),
    task('b', ['a']),
    task('c', ['b']),
  ]);

  log('    stopping kafka');
  compose(['stop', 'kafka']);
  let runId;

  try {
    runId = await startRun(workflowId, 'kafka-outage');
    await sleep(15_000);
    const pending = await unpublishedFor(runId);
    const state = await runState(runId);
    const tasks = await taskStates(runId);

    if (pending === 0) {
      throw new Error('no unpublished outbox rows while Kafka was down');
    }

    if (state !== 'RUNNING' || tasks.a === 'SUCCEEDED') {
      throw new Error(`work progressed without Kafka (run ${state}, a ${tasks.a})`);
    }

    log(`    ${pending} outbox row(s) durable and unpublished during the outage`);
  } finally {
    log('    starting kafka');
    compose(['start', 'kafka']);
  }

  const restartedAt = Date.now();
  await waitForRun(runId, ['SUCCEEDED', 'FAILED'], 240_000);
  await assertRun(runId, 'SUCCEEDED', { a: 'SUCCEEDED', b: 'SUCCEEDED', c: 'SUCCEEDED' });
  const seconds = Math.round((Date.now() - restartedAt) / 1000);
  return `outbox rows stayed durable during a 15s+ outage; run SUCCEEDED ${seconds}s after Kafka restarted`;
}

// Run order puts the outage last so a transport defect cannot mask the
// other scenarios. Labels keep the ADR numbering.
const SCENARIOS = [
  ['1 happy path (fan-out/fan-in across workers)', scenarioHappyPath],
  ['6 failure policies over Kafka', scenarioPolicies],
  ['3 scheduler and relay kill', scenarioSchedulerRelayKill],
  ['2 worker kill mid-task', scenarioWorkerKill],
  ['5 long task beyond the consumer session timeout (observation)', scenarioLongTask],
  ['4 Kafka outage', scenarioKafkaOutage],
];

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

function dumpLogs() {
  mkdirSync(LOG_DIR, { recursive: true });

  for (const service of ['kafka', 'postgres', ...APP_SERVICES]) {
    const out = compose(['logs', '--no-color', '--timestamps', service], {
      allowFail: true,
    });
    writeFileSync(path.join(LOG_DIR, `${service}.log`), out);
  }

  log(`container logs written to ${LOG_DIR}`);
}

async function main() {
  log(`lease ${LEASE_MS} ms; compose project ${PROJECT}`);
  log('building the NexusFlow image from the Dockerfile');
  compose(['build', 'api'], { inherit: true });

  // Workers start BEFORE any relay, so the topics do not exist yet: only
  // the relay creates them. A worker must wait for the topic instead of
  // exiting (it used to exit at boot; found by this harness).
  log('starting postgres, kafka, api, both schedulers, and both workers (no relay yet)');
  compose(
    ['up', '-d', '--wait', '--wait-timeout', '240', 'api', 'scheduler-1', 'scheduler-2', 'worker-1', 'worker-2'],
    { inherit: true },
  );
  await waitFor(
    'both workers to report the missing dispatch topic and keep waiting',
    async () => {
      const workerLogs = compose(['logs', '--no-color', 'worker-1', 'worker-2'], { allowFail: true });
      return (workerLogs.match(/worker-(\d)-1 .*does not exist yet/g) ?? [])
        .map((line) => line.match(/worker-(\d)-1/)[1])
        .filter((id, i, all) => all.indexOf(id) === i).length >= 2;
    },
    { timeoutMs: 60_000, intervalMs: 1000 },
  );
  const exited = compose(['ps', '--status', 'exited', '--services'], { allowFail: true }).trim();

  if (exited) {
    throw new Error(`containers exited while the topics were missing: ${exited}`);
  }

  log('workers are waiting for the topic; starting both relays');
  compose(['up', '-d', '--wait', '--wait-timeout', '120', 'relay-1', 'relay-2'], { inherit: true });

  pool = new pg.Pool({ connectionString: DATABASE_URL, max: 4 });
  await waitFor(
    'both relays to create the topics and both workers to subscribe',
    async () => {
      const relayLogs = compose(['logs', '--no-color', 'relay-1', 'relay-2'], { allowFail: true });
      const workerLogs = compose(['logs', '--no-color', 'worker-1', 'worker-2'], { allowFail: true });
      return (
        (relayLogs.match(/Outbox relay relay-relay-\d-\d+ started/g) ?? []).length >= 2 &&
        (workerLogs.match(/Worker worker-worker-\d-\d+ consuming/g) ?? []).length >= 2
      );
    },
    { timeoutMs: 120_000, intervalMs: 1000 },
  );
  log('both workers subscribed after the relays created the topics');

  const results = [];

  for (const [name, fn] of SCENARIOS) {
    log(`scenario ${name}`);
    const started = Date.now();

    try {
      const out = await fn();
      const summary = typeof out === 'string' ? out : out.summary;
      results.push({ name, pass: true, summary, seconds: (Date.now() - started) / 1000 });
      log(`  PASS: ${summary}`);

      for (const line of (typeof out === 'object' && out.observations) || []) {
        log(`    observed: ${line}`);
      }
    } catch (error) {
      results.push({ name, pass: false, summary: error.message, seconds: (Date.now() - started) / 1000 });
      log(`  FAIL: ${error.message}`);
    }
  }

  console.log('\n=== SUMMARY');

  for (const r of results) {
    console.log(`${r.pass ? 'PASS' : 'FAIL'}  ${r.name}  (${r.seconds.toFixed(0)}s)\n      ${r.summary}`);
  }

  return results.every((r) => r.pass);
}

let ok = false;

try {
  ok = await main();
} catch (error) {
  log(`HARNESS ERROR: ${error.stack ?? error.message}`);
} finally {
  await pool?.end().catch(() => undefined);

  try {
    dumpLogs();
  } catch (error) {
    log(`could not dump logs: ${error.message}`);
  }

  if (KEEP) {
    log(`--keep: stack left running (docker compose -p ${PROJECT} -f docker-compose.e2e.yml down -v to remove)`);
  } else {
    log('tearing down');
    compose(['down', '-v', '--remove-orphans'], { inherit: true, allowFail: true });
  }
}

process.exit(ok ? 0 : 1);
