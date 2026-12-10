import { DatabaseSync } from 'node:sqlite';
import { canonicalJson, sha256Hex } from './canonical.mjs';
import { getNodeSpec, requiresConsent } from './catalog.mjs';
import { argsHash, verifyConsentGrant } from './consent.mjs';
import { validateGraph } from './dag.mjs';

export const RUN_STATUS = Object.freeze({
  RUNNING: 'RUNNING',
  AWAITING_CONSENT: 'AWAITING_CONSENT',
  SUCCEEDED: 'SUCCEEDED',
  FAILED: 'FAILED',
});

export const STEP_STATUS = Object.freeze({
  PENDING: 'PENDING',
  RUNNING: 'RUNNING',
  RETRY_WAIT: 'RETRY_WAIT',
  AWAITING_CONSENT: 'AWAITING_CONSENT',
  SUCCEEDED: 'SUCCEEDED',
  DEAD_LETTERED: 'DEAD_LETTERED',
});

export const DEFAULT_RETRY = Object.freeze({ maxAttempts: 4, baseDelayMs: 200, factor: 2, maxDelayMs: 30_000 });
export const MAX_CRASH_RECOVERIES = 3;

/** Thrown by executors to mark a failure that must not be retried. */
export class PermanentError extends Error {
  constructor(message, { code = 'PERMANENT' } = {}) {
    super(message);
    this.name = 'PermanentError';
    this.code = code;
    this.retryable = false;
  }
}

export function stepIdempotencyKey(runId, nodeId, nodeType, params) {
  return sha256Hex(`quant-flow/step/v1|${runId}|${nodeId}|${argsHash(nodeType, params)}`);
}

/** Exponential backoff without jitter so replays are deterministic. */
export function backoffDelay(failures, policy = DEFAULT_RETRY) {
  const raw = policy.baseDelayMs * policy.factor ** Math.max(0, failures - 1);
  return Math.min(policy.maxDelayMs, raw);
}

function normalizeRetry(retry) {
  const p = { ...DEFAULT_RETRY, ...(retry ?? {}) };
  if (!Number.isSafeInteger(p.maxAttempts) || p.maxAttempts < 1 || p.maxAttempts > 20) throw new RangeError('retry.maxAttempts must be 1..20');
  for (const k of ['baseDelayMs', 'maxDelayMs']) {
    if (!Number.isSafeInteger(p[k]) || p[k] < 0 || p[k] > 86_400_000) throw new RangeError(`retry.${k} out of range`);
  }
  if (typeof p.factor !== 'number' || p.factor < 1 || p.factor > 10) throw new RangeError('retry.factor must be 1..10');
  return p;
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS flow_runs (
  run_id          TEXT PRIMARY KEY,
  org_id          TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  graph_json      TEXT NOT NULL,
  graph_hash      TEXT NOT NULL,
  retry_json      TEXT NOT NULL,
  status          TEXT NOT NULL,
  created_at      INTEGER NOT NULL,
  updated_at      INTEGER NOT NULL,
  UNIQUE (org_id, idempotency_key)
);
CREATE TABLE IF NOT EXISTS flow_steps (
  run_id           TEXT NOT NULL REFERENCES flow_runs(run_id),
  node_id          TEXT NOT NULL,
  node_type        TEXT NOT NULL,
  ordinal          INTEGER NOT NULL,
  status           TEXT NOT NULL,
  failures         INTEGER NOT NULL DEFAULT 0,
  recoveries       INTEGER NOT NULL DEFAULT 0,
  idempotency_key  TEXT NOT NULL,
  next_attempt_at  INTEGER,
  output_json      TEXT,
  last_error       TEXT,
  consent_grant_id TEXT,
  updated_at       INTEGER NOT NULL,
  PRIMARY KEY (run_id, node_id),
  UNIQUE (idempotency_key)
);
CREATE TABLE IF NOT EXISTS flow_step_events (
  seq         INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id      TEXT NOT NULL,
  node_id     TEXT,
  from_status TEXT,
  to_status   TEXT NOT NULL,
  attempt     INTEGER,
  detail      TEXT,
  at          INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS flow_step_events_run ON flow_step_events (run_id, seq);
CREATE TABLE IF NOT EXISTS flow_consent_grants (
  run_id      TEXT NOT NULL,
  node_id     TEXT NOT NULL,
  token       TEXT NOT NULL,
  attached_at INTEGER NOT NULL,
  PRIMARY KEY (run_id, node_id)
);
CREATE TABLE IF NOT EXISTS flow_consent_revocations (
  grant_id   TEXT PRIMARY KEY,
  revoked_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS flow_dead_letters (
  dlq_id          INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id          TEXT NOT NULL,
  node_id         TEXT NOT NULL,
  node_type       TEXT NOT NULL,
  idempotency_key TEXT NOT NULL UNIQUE,
  attempts        INTEGER NOT NULL,
  reason          TEXT NOT NULL,
  last_error      TEXT NOT NULL,
  created_at      INTEGER NOT NULL
);
`;

/**
 * Durable execution runner. One engine instance owns one SQLite WAL database file and
 * is the single driver of the runs in it (v1: no multi-worker leasing; Temporal task
 * queues take that role in QBA-06).
 *
 * Every state transition is written in its own transaction together with an append-only
 * event row, BEFORE any side effect happens. A step is marked RUNNING (with its stable
 * idempotency key) before its executor is invoked, so a crash between the external side
 * effect and the SUCCEEDED write is replayed with the same key on resume and the
 * connector deduplicates it.
 */
export class FlowEngine {
  #db;
  #executors;
  #consentKey;
  #now;
  #sleep;
  #hooks;

  constructor({ dbPath, executors = {}, consentKey, now = () => Date.now(), sleep, hooks = {} }) {
    if (typeof dbPath !== 'string' || dbPath.length === 0) throw new TypeError('dbPath is required');
    if (!Buffer.isBuffer(consentKey) || consentKey.length < 32) throw new TypeError('consentKey must be a Buffer of at least 32 bytes');
    this.#db = new DatabaseSync(dbPath);
    this.#db.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;');
    this.#db.exec(SCHEMA);
    this.#executors = { ...executors };
    this.#consentKey = consentKey;
    this.#now = now;
    this.#sleep = sleep ?? ((ms) => new Promise((r) => setTimeout(r, ms)));
    this.#hooks = hooks;
    this.#recoverInterrupted();
  }

  close() {
    this.#db.close();
  }

  journalMode() {
    return this.#db.prepare('PRAGMA journal_mode').get().journal_mode;
  }

  // ---------------------------------------------------------------- public API

  /** Validates the graph and creates a run. Same (orgId, idempotencyKey) returns the existing run. */
  startRun({ runId, orgId, idempotencyKey, graph, retry }) {
    for (const [k, v] of Object.entries({ runId, orgId, idempotencyKey })) {
      if (typeof v !== 'string' || !/^[A-Za-z0-9_.:-]{1,128}$/.test(v)) throw new TypeError(`${k} is invalid`);
    }
    const result = validateGraph(graph);
    if (!result.ok) {
      const err = new Error(`graph rejected: ${result.errors.map((e) => e.code).join(', ')}`);
      err.code = 'GRAPH_INVALID';
      err.errors = result.errors;
      throw err;
    }
    const retryPolicy = normalizeRetry(retry);
    const graphJson = canonicalJson(graph);
    const graphHash = sha256Hex(graphJson);

    const existing = this.#db.prepare('SELECT run_id, graph_hash FROM flow_runs WHERE org_id = ? AND idempotency_key = ?').get(orgId, idempotencyKey);
    if (existing) {
      if (existing.graph_hash !== graphHash) {
        const err = new Error('idempotency key reused with a different graph');
        err.code = 'IDEMPOTENCY_CONFLICT';
        throw err;
      }
      return { runId: existing.run_id, created: false };
    }

    const nodesById = new Map(graph.nodes.map((n) => [n.id, n]));
    const t = this.#now();
    this.#tx(() => {
      this.#db
        .prepare('INSERT INTO flow_runs (run_id, org_id, idempotency_key, graph_json, graph_hash, retry_json, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)')
        .run(runId, orgId, idempotencyKey, graphJson, graphHash, canonicalJson(retryPolicy), RUN_STATUS.RUNNING, t, t);
      const insertStep = this.#db.prepare(
        'INSERT INTO flow_steps (run_id, node_id, node_type, ordinal, status, idempotency_key, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)',
      );
      result.order.forEach((nodeId, ordinal) => {
        const node = nodesById.get(nodeId);
        insertStep.run(runId, nodeId, node.type, ordinal, STEP_STATUS.PENDING, stepIdempotencyKey(runId, nodeId, node.type, node.params), t);
      });
      this.#event(runId, null, null, RUN_STATUS.RUNNING, null, 'run.created');
    });
    return { runId, created: true };
  }

  /** Attaches a consent grant for one step. Verified now and re-verified right before execution. */
  attachConsent(runId, nodeId, token) {
    const ctx = this.#stepContext(runId, nodeId);
    const check = this.#verifyGrant(ctx, token);
    if (!check.ok) return check;
    const t = this.#now();
    this.#tx(() => {
      this.#db
        .prepare('INSERT INTO flow_consent_grants (run_id, node_id, token, attached_at) VALUES (?, ?, ?, ?) ON CONFLICT (run_id, node_id) DO UPDATE SET token = excluded.token, attached_at = excluded.attached_at')
        .run(runId, nodeId, token, t);
      this.#event(runId, nodeId, null, 'CONSENT_ATTACHED', null, check.grant.grantId);
    });
    return { ok: true, grantId: check.grant.grantId };
  }

  revokeConsent(grantId) {
    this.#db.prepare('INSERT OR IGNORE INTO flow_consent_revocations (grant_id, revoked_at) VALUES (?, ?)').run(grantId, this.#now());
  }

  /**
   * Drives a run until it is terminal or blocked on consent. Steps are executed one at a
   * time in the persisted deterministic topological order.
   */
  async drive(runId) {
    for (;;) {
      const run = this.#getRun(runId);
      if (run.status === RUN_STATUS.SUCCEEDED || run.status === RUN_STATUS.FAILED) return this.getRun(runId);

      const steps = this.#steps(runId);
      const next = steps.find((s) => s.status !== STEP_STATUS.SUCCEEDED);
      if (!next) {
        this.#setRunStatus(runId, RUN_STATUS.SUCCEEDED, 'run.succeeded');
        continue;
      }
      if (next.status === STEP_STATUS.DEAD_LETTERED) {
        this.#setRunStatus(runId, RUN_STATUS.FAILED, 'run.failed');
        continue;
      }
      if (next.status === STEP_STATUS.RETRY_WAIT) {
        const wait = next.next_attempt_at - this.#now();
        if (wait > 0) await this.#sleep(wait);
      }

      const outcome = await this.#executeStep(run, next);
      if (outcome === 'AWAITING_CONSENT') return this.getRun(runId);
    }
  }

  getRun(runId) {
    const run = this.#getRun(runId);
    const steps = this.#steps(runId).map((s) => ({
      nodeId: s.node_id,
      type: s.node_type,
      status: s.status,
      failures: s.failures,
      recoveries: s.recoveries,
      idempotencyKey: s.idempotency_key,
      output: s.output_json === null ? null : JSON.parse(s.output_json),
      lastError: s.last_error,
    }));
    return { runId: run.run_id, orgId: run.org_id, status: run.status, steps };
  }

  events(runId) {
    return this.#db.prepare('SELECT seq, node_id AS nodeId, from_status AS fromStatus, to_status AS toStatus, attempt, detail FROM flow_step_events WHERE run_id = ? ORDER BY seq').all(runId);
  }

  deadLetters(runId) {
    return this.#db.prepare('SELECT node_id AS nodeId, node_type AS nodeType, idempotency_key AS idempotencyKey, attempts, reason, last_error AS lastError FROM flow_dead_letters WHERE run_id = ? ORDER BY dlq_id').all(runId);
  }

  // ---------------------------------------------------------------- internals

  async #executeStep(run, step) {
    const runId = run.run_id;
    const graph = JSON.parse(run.graph_json);
    const node = graph.nodes.find((n) => n.id === step.node_id);
    const retry = JSON.parse(run.retry_json);
    const spec = getNodeSpec(node.type);

    // Consent Sheet Gate (fail-closed): non-read nodes need a valid grant bound to this exact step.
    let consentGrantId = null;
    if (requiresConsent(node.type)) {
      const row = this.#db.prepare('SELECT token FROM flow_consent_grants WHERE run_id = ? AND node_id = ?').get(runId, node.id);
      const check = row ? this.#verifyGrant({ run, node }, row.token) : { ok: false, reason: 'CONSENT_MISSING' };
      if (!check.ok) {
        this.#tx(() => {
          if (step.status !== STEP_STATUS.AWAITING_CONSENT) {
            this.#setStep(step, STEP_STATUS.AWAITING_CONSENT, { last_error: check.reason }, check.reason);
          }
          if (run.status !== RUN_STATUS.AWAITING_CONSENT) this.#setRunStatusInTx(runId, RUN_STATUS.AWAITING_CONSENT, `consent.required:${node.id}`);
        });
        return 'AWAITING_CONSENT';
      }
      consentGrantId = check.grant.grantId;
      if (run.status === RUN_STATUS.AWAITING_CONSENT) this.#setRunStatus(runId, RUN_STATUS.RUNNING, `consent.granted:${node.id}`);
    }

    const attempt = step.failures + 1;
    // Persist RUNNING before the side effect.
    this.#tx(() => this.#setStep(step, STEP_STATUS.RUNNING, { consent_grant_id: consentGrantId, next_attempt_at: null }, null, attempt));

    const executor = Object.hasOwn(this.#executors, node.type) ? this.#executors[node.type] : null;
    const inputs = {};
    for (const e of graph.edges ?? []) {
      if (e.to === node.id) {
        const pred = this.#db.prepare('SELECT output_json FROM flow_steps WHERE run_id = ? AND node_id = ?').get(runId, e.from);
        inputs[e.from] = pred.output_json === null ? null : JSON.parse(pred.output_json);
      }
    }

    let output;
    try {
      if (!executor) throw new PermanentError(`no executor registered for ${node.type}`, { code: 'EXECUTOR_MISSING' });
      output = await executor({
        runId,
        orgId: run.org_id,
        nodeId: node.id,
        type: node.type,
        app: spec.app,
        effect: spec.effect,
        params: node.params ?? {},
        inputs,
        attempt,
        idempotencyKey: step.idempotency_key,
        consentGrantId,
      });
      this.#hooks.afterEffect?.({ runId, nodeId: node.id, attempt });
      const outputJson = canonicalJson(output ?? null);
      this.#tx(() => this.#setStep({ ...step, status: STEP_STATUS.RUNNING }, STEP_STATUS.SUCCEEDED, { output_json: outputJson, last_error: null }, null, attempt));
      return 'SUCCEEDED';
    } catch (error) {
      if (error?.name === 'SimulatedCrash') throw error;
      const message = String(error?.message ?? error).slice(0, 2000);
      const failures = step.failures + 1;
      const permanent = error?.retryable === false;
      const exhausted = failures >= retry.maxAttempts;
      const running = { ...step, status: STEP_STATUS.RUNNING };
      if (permanent || exhausted) {
        const reason = permanent ? `PERMANENT:${error.code ?? 'ERROR'}` : 'RETRY_EXHAUSTED';
        this.#tx(() => {
          this.#setStep(running, STEP_STATUS.DEAD_LETTERED, { failures, last_error: message }, reason, attempt);
          this.#deadLetter(runId, node, step.idempotency_key, failures, reason, message);
        });
      } else {
        const delay = backoffDelay(failures, retry);
        this.#tx(() => this.#setStep(running, STEP_STATUS.RETRY_WAIT, { failures, last_error: message, next_attempt_at: this.#now() + delay }, `retry in ${delay}ms`, attempt));
      }
      return 'FAILED_ATTEMPT';
    }
  }

  /** Steps left RUNNING by a crashed process are re-queued with the same idempotency key. */
  #recoverInterrupted() {
    const stuck = this.#db.prepare('SELECT * FROM flow_steps WHERE status = ?').all(STEP_STATUS.RUNNING);
    for (const step of stuck) {
      const recoveries = step.recoveries + 1;
      this.#tx(() => {
        if (recoveries > MAX_CRASH_RECOVERIES) {
          const run = this.#getRun(step.run_id);
          const node = JSON.parse(run.graph_json).nodes.find((n) => n.id === step.node_id);
          this.#setStep(step, STEP_STATUS.DEAD_LETTERED, { recoveries, last_error: 'worker crashed repeatedly during this step' }, 'CRASH_LOOP');
          this.#deadLetter(step.run_id, node, step.idempotency_key, step.failures, 'CRASH_LOOP', 'worker crashed repeatedly during this step');
        } else {
          this.#setStep(step, STEP_STATUS.PENDING, { recoveries }, 'recovered.after_crash');
        }
      });
    }
  }

  #verifyGrant({ run, node }, token) {
    const isRevoked = (grantId) => Boolean(this.#db.prepare('SELECT 1 FROM flow_consent_revocations WHERE grant_id = ?').get(grantId));
    return verifyConsentGrant(this.#consentKey, token, {
      orgId: run.org_id,
      runId: run.run_id,
      nodeId: node.id,
      nodeType: node.type,
      params: node.params ?? {},
      now: this.#now(),
      isRevoked,
    });
  }

  #stepContext(runId, nodeId) {
    const run = this.#getRun(runId);
    const node = JSON.parse(run.graph_json).nodes.find((n) => n.id === nodeId);
    if (!node) throw Object.assign(new Error(`unknown node ${nodeId}`), { code: 'NODE_NOT_FOUND' });
    return { run, node };
  }

  #getRun(runId) {
    const run = this.#db.prepare('SELECT * FROM flow_runs WHERE run_id = ?').get(runId);
    if (!run) throw Object.assign(new Error(`unknown run ${runId}`), { code: 'RUN_NOT_FOUND' });
    return run;
  }

  #steps(runId) {
    return this.#db.prepare('SELECT * FROM flow_steps WHERE run_id = ? ORDER BY ordinal').all(runId);
  }

  #setStep(step, toStatus, fields, detail = null, attempt = null) {
    const cols = { ...fields, status: toStatus, updated_at: this.#now() };
    const names = Object.keys(cols);
    const res = this.#db
      .prepare(`UPDATE flow_steps SET ${names.map((n) => `${n} = ?`).join(', ')} WHERE run_id = ? AND node_id = ? AND status = ?`)
      .run(...names.map((n) => cols[n]), step.run_id, step.node_id, step.status);
    if (res.changes !== 1) throw new Error(`illegal step transition for ${step.node_id}: expected ${step.status}`);
    this.#event(step.run_id, step.node_id, step.status, toStatus, attempt, detail);
  }

  #setRunStatus(runId, status, detail) {
    this.#tx(() => this.#setRunStatusInTx(runId, status, detail));
  }

  #setRunStatusInTx(runId, status, detail) {
    const before = this.#getRun(runId).status;
    this.#db.prepare('UPDATE flow_runs SET status = ?, updated_at = ? WHERE run_id = ?').run(status, this.#now(), runId);
    this.#event(runId, null, before, status, null, detail);
  }

  #deadLetter(runId, node, key, attempts, reason, message) {
    this.#db
      .prepare('INSERT OR IGNORE INTO flow_dead_letters (run_id, node_id, node_type, idempotency_key, attempts, reason, last_error, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)')
      .run(runId, node.id, node.type, key, attempts, reason, message, this.#now());
  }

  #event(runId, nodeId, from, to, attempt, detail) {
    this.#db
      .prepare('INSERT INTO flow_step_events (run_id, node_id, from_status, to_status, attempt, detail, at) VALUES (?, ?, ?, ?, ?, ?, ?)')
      .run(runId, nodeId, from, to, attempt, detail, this.#now());
  }

  #tx(fn) {
    this.#db.exec('BEGIN IMMEDIATE');
    try {
      const out = fn();
      this.#db.exec('COMMIT');
      return out;
    } catch (e) {
      this.#db.exec('ROLLBACK');
      throw e;
    }
  }
}
