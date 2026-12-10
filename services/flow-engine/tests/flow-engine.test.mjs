import { strict as assert } from 'node:assert';
import { randomBytes } from 'node:crypto';
import { mkdtempSync, rmSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, describe, test } from 'node:test';

import {
  FlowEngine,
  PermanentError,
  RUN_STATUS,
  STEP_STATUS,
  backoffDelay,
  mintConsentGrant,
  requiresConsent,
  validateGraph,
} from '../src/index.mjs';

const KEY = randomBytes(32);
const ORG = 'org_acme';
const dirs = [];
function tempDb() {
  const dir = mkdtempSync(join(tmpdir(), 'quant-flow-'));
  dirs.push(dir);
  return join(dir, 'flow.sqlite');
}
after(() => {
  for (const d of dirs) rmSync(d, { recursive: true, force: true });
});

function fakeClock(start = 1_800_000_000_000) {
  const clock = { t: start, delays: [] };
  clock.now = () => clock.t;
  clock.sleep = async (ms) => {
    clock.delays.push(ms);
    clock.t += ms;
  };
  return clock;
}

const manual = { id: 'start', type: 'core.trigger.manual' };
const sendMail = { id: 'notify', type: 'mail.send', params: { to: ['ops@quantrinity.in'], subject: 'Deploy done', body: 'ok' } };

// ---------------------------------------------------------------- DAG validator

describe('DAG validator', () => {
  test('accepts a valid cross-app DAG and returns a deterministic topological order', () => {
    const graph = {
      schemaVersion: 1,
      nodes: [
        { id: 'push', type: 'git.trigger.push', params: { repo: 'quant/flow', branch: 'main' } },
        { id: 'pr', type: 'git.read_pr', params: { repo: 'quant/flow', number: 7 } },
        { id: 'file', type: 'drive.read', params: { fileId: 'f_1' } },
        { id: 'post', type: 'wave.post', params: { channelId: 'c_ops', text: 'PR read' } },
        { id: 'bal', type: 'pay.get_balance', params: { merchantId: 'm_1' } },
        { id: 'mail', type: 'mail.search', params: { query: 'invoice', limit: 5 } },
      ],
      edges: [
        { from: 'push', to: 'pr' },
        { from: 'push', to: 'file' },
        { from: 'pr', to: 'post' },
        { from: 'file', to: 'post' },
        { from: 'post', to: 'bal' },
        { from: 'post', to: 'mail' },
      ],
    };
    const res = validateGraph(graph);
    assert.equal(res.ok, true, JSON.stringify(res.errors));
    assert.deepEqual(res.order, ['push', 'file', 'pr', 'post', 'bal', 'mail']);
    assert.deepEqual(validateGraph(graph).order, res.order);
  });

  test('rejects a cycle and reports the concrete cycle path', () => {
    const res = validateGraph({
      schemaVersion: 1,
      nodes: [
        manual,
        { id: 'a', type: 'drive.read', params: { fileId: 'f1' } },
        { id: 'b', type: 'wave.read_channel', params: { channelId: 'c1' } },
        { id: 'c', type: 'mail.search', params: { query: 'x' } },
      ],
      edges: [
        { from: 'start', to: 'a' },
        { from: 'a', to: 'b' },
        { from: 'b', to: 'c' },
        { from: 'c', to: 'a' },
      ],
    });
    assert.equal(res.ok, false);
    const cycle = res.errors.find((e) => e.code === 'GRAPH_CYCLE');
    assert.ok(cycle, 'expected GRAPH_CYCLE');
    assert.deepEqual(cycle.cycle, ['a', 'b', 'c', 'a']);
    assert.equal(res.order, null);
  });

  test('rejects a self-loop', () => {
    const res = validateGraph({
      schemaVersion: 1,
      nodes: [manual, { id: 'a', type: 'drive.read', params: { fileId: 'f1' } }],
      edges: [{ from: 'start', to: 'a' }, { from: 'a', to: 'a' }],
    });
    assert.deepEqual(res.errors.find((e) => e.code === 'GRAPH_CYCLE').cycle, ['a', 'a']);
  });

  test('rejects unknown node types, unknown/missing/invalid params, dangling edges, missing trigger, unreachable nodes', () => {
    const codes = (g) => validateGraph(g).errors.map((e) => e.code);
    assert.ok(codes({ schemaVersion: 1, nodes: [manual, { id: 'x', type: 'shell.exec', params: {} }], edges: [{ from: 'start', to: 'x' }] }).includes('NODE_TYPE_UNKNOWN'));
    assert.ok(codes({ schemaVersion: 1, nodes: [manual, { id: 'm', type: 'mail.send', params: { to: ['a@b.co'], subject: 's' } }], edges: [{ from: 'start', to: 'm' }] }).includes('PARAM_REQUIRED'));
    assert.ok(codes({ schemaVersion: 1, nodes: [manual, { ...sendMail, params: { ...sendMail.params, bcc: 'x' } }], edges: [{ from: 'start', to: 'notify' }] }).includes('PARAM_UNKNOWN'));
    assert.ok(codes({ schemaVersion: 1, nodes: [manual, { ...sendMail, params: { ...sendMail.params, to: ['not-an-email'] } }], edges: [{ from: 'start', to: 'notify' }] }).includes('PARAM_CONSTRAINT'));
    assert.ok(codes({ schemaVersion: 1, nodes: [manual, { id: 'p', type: 'pay.payout', params: { beneficiaryId: 'b1', amountMinor: 10.5, currency: 'INR' } }], edges: [{ from: 'start', to: 'p' }] }).includes('PARAM_TYPE'));
    assert.ok(codes({ schemaVersion: 1, nodes: [manual, { id: 'g', type: 'git.merge', params: { repo: '../etc', number: 1, method: 'squash' } }], edges: [{ from: 'start', to: 'g' }] }).includes('PARAM_CONSTRAINT'));
    assert.ok(codes({ schemaVersion: 1, nodes: [manual], edges: [{ from: 'start', to: 'ghost' }] }).includes('EDGE_DANGLING'));
    assert.ok(codes({ schemaVersion: 1, nodes: [{ id: 'a', type: 'drive.read', params: { fileId: 'f1' } }], edges: [] }).includes('TRIGGER_MISSING'));
    assert.ok(codes({ schemaVersion: 1, nodes: [manual, { id: 'a', type: 'drive.read', params: { fileId: 'f1' } }], edges: [] }).includes('NODE_UNREACHABLE'));
    assert.ok(codes({ schemaVersion: 2, nodes: [manual], edges: [] }).includes('GRAPH_SCHEMA_VERSION'));
  });

  test('effect classes: read is free, write/destructive/unknown require consent (fail-closed)', () => {
    for (const t of ['mail.search', 'drive.read', 'wave.read_channel', 'git.read_pr', 'pay.get_balance']) assert.equal(requiresConsent(t), false, t);
    for (const t of ['mail.send', 'mail.delete', 'drive.upload', 'drive.share', 'drive.delete', 'wave.post', 'git.create_issue', 'git.merge', 'pay.refund', 'pay.payout', 'no.such.node']) {
      assert.equal(requiresConsent(t), true, t);
    }
  });

  test('engine refuses to start a run on a cyclic graph', () => {
    const engine = new FlowEngine({ dbPath: tempDb(), consentKey: KEY });
    try {
      assert.throws(
        () =>
          engine.startRun({
            runId: 'run_cyc',
            orgId: ORG,
            idempotencyKey: 'k1',
            graph: {
              schemaVersion: 1,
              nodes: [manual, { id: 'a', type: 'drive.read', params: { fileId: 'f' } }, { id: 'b', type: 'drive.read', params: { fileId: 'g' } }],
              edges: [{ from: 'start', to: 'a' }, { from: 'a', to: 'b' }, { from: 'b', to: 'a' }],
            },
          }),
        (err) => err.code === 'GRAPH_INVALID' && err.errors.some((e) => e.code === 'GRAPH_CYCLE'),
      );
    } finally {
      engine.close();
    }
  });
});

// ---------------------------------------------------------------- WAL crash-resume

describe('durable runner: SQLite WAL crash-resume idempotency', () => {
  test('a crash after the side effect replays with the same idempotency key and produces exactly one external effect', async () => {
    const dbPath = tempDb();
    // Simulates the remote connector (e.g. QuantDrive), which dedupes on the idempotency key.
    const remote = new Map();
    let invocations = 0;
    const executors = {
      'core.trigger.manual': async () => ({ fired: true }),
      'drive.upload': async ({ idempotencyKey, params }) => {
        invocations += 1;
        if (!remote.has(idempotencyKey)) remote.set(idempotencyKey, { fileId: `file_${remote.size + 1}`, name: params.name });
        return remote.get(idempotencyKey);
      },
      'wave.read_channel': async ({ inputs }) => ({ seen: inputs.upload.fileId }),
    };
    const graph = {
      schemaVersion: 1,
      nodes: [
        manual,
        { id: 'upload', type: 'drive.upload', params: { folderId: 'fld_1', name: 'report.pdf', contentRef: 'blob_9' } },
        { id: 'check', type: 'wave.read_channel', params: { channelId: 'c_ops' } },
      ],
      edges: [{ from: 'start', to: 'upload' }, { from: 'upload', to: 'check' }],
    };

    // Process 1: crashes right after the upload side effect, before SUCCEEDED is persisted.
    const crashing = new FlowEngine({
      dbPath,
      executors,
      consentKey: KEY,
      hooks: {
        afterEffect: ({ nodeId }) => {
          if (nodeId === 'upload') throw Object.assign(new Error('process killed'), { name: 'SimulatedCrash' });
        },
      },
    });
    assert.equal(crashing.journalMode(), 'wal');
    assert.ok(existsSync(`${dbPath}-wal`), 'WAL file must exist');
    crashing.startRun({ runId: 'run_crash', orgId: ORG, idempotencyKey: 'evt_1', graph });
    const grant = mintConsentGrant(KEY, { sub: 'usr_1', orgId: ORG, runId: 'run_crash', nodeId: 'upload', nodeType: 'drive.upload', params: graph.nodes[1].params });
    assert.equal(crashing.attachConsent('run_crash', 'upload', grant).ok, true);
    await assert.rejects(crashing.drive('run_crash'), { name: 'SimulatedCrash' });
    const mid = crashing.getRun('run_crash');
    assert.equal(mid.steps.find((s) => s.nodeId === 'upload').status, STEP_STATUS.RUNNING, 'RUNNING was persisted before the effect');
    const keyBefore = mid.steps.find((s) => s.nodeId === 'upload').idempotencyKey;
    crashing.close();

    // Process 2: fresh engine over the same WAL database resumes.
    const resumed = new FlowEngine({ dbPath, executors, consentKey: KEY });
    try {
      const recovered = resumed.getRun('run_crash').steps.find((s) => s.nodeId === 'upload');
      assert.equal(recovered.status, STEP_STATUS.PENDING);
      assert.equal(recovered.recoveries, 1);
      const final = await resumed.drive('run_crash');
      assert.equal(final.status, RUN_STATUS.SUCCEEDED);
      const upload = final.steps.find((s) => s.nodeId === 'upload');
      assert.equal(upload.idempotencyKey, keyBefore, 'idempotency key is stable across the crash');
      assert.equal(invocations, 2, 'executor replayed once after the crash');
      assert.equal(remote.size, 1, 'exactly one external effect');
      assert.deepEqual(upload.output, { fileId: 'file_1', name: 'report.pdf' });
      assert.deepEqual(final.steps.find((s) => s.nodeId === 'check').output, { seen: 'file_1' });
      assert.ok(resumed.events('run_crash').some((e) => e.detail === 'recovered.after_crash'));

      // Re-driving a finished run and re-starting with the same trigger key are both no-ops.
      await resumed.drive('run_crash');
      assert.deepEqual(resumed.startRun({ runId: 'run_dup', orgId: ORG, idempotencyKey: 'evt_1', graph }), { runId: 'run_crash', created: false });
      assert.equal(invocations, 2);
      assert.throws(
        () => resumed.startRun({ runId: 'run_dup', orgId: ORG, idempotencyKey: 'evt_1', graph: { ...graph, nodes: [manual], edges: [] } }),
        { code: 'IDEMPOTENCY_CONFLICT' },
      );
    } finally {
      resumed.close();
    }
  });

  test('completed steps are not re-executed after a restart mid-run', async () => {
    const dbPath = tempDb();
    const calls = [];
    const executors = {
      'core.trigger.manual': async () => {
        calls.push('start');
        return {};
      },
      'drive.read': async ({ nodeId }) => {
        calls.push(nodeId);
        if (nodeId === 'b' && calls.filter((c) => c === 'b').length === 1) throw Object.assign(new Error('killed'), { name: 'SimulatedCrash' });
        return { nodeId };
      },
    };
    const graph = {
      schemaVersion: 1,
      nodes: [manual, { id: 'a', type: 'drive.read', params: { fileId: 'f1' } }, { id: 'b', type: 'drive.read', params: { fileId: 'f2' } }],
      edges: [{ from: 'start', to: 'a' }, { from: 'a', to: 'b' }],
    };
    const e1 = new FlowEngine({ dbPath, executors, consentKey: KEY });
    e1.startRun({ runId: 'run_mid', orgId: ORG, idempotencyKey: 'evt_mid', graph });
    await assert.rejects(e1.drive('run_mid'), { name: 'SimulatedCrash' });
    e1.close();
    const e2 = new FlowEngine({ dbPath, executors, consentKey: KEY });
    try {
      assert.equal((await e2.drive('run_mid')).status, RUN_STATUS.SUCCEEDED);
      assert.deepEqual(calls, ['start', 'a', 'b', 'b']);
    } finally {
      e2.close();
    }
  });

  test('a step that crashes the worker repeatedly is dead-lettered as CRASH_LOOP', async () => {
    const dbPath = tempDb();
    const executors = {
      'core.trigger.manual': async () => ({}),
      'drive.read': async () => {
        throw Object.assign(new Error('killed'), { name: 'SimulatedCrash' });
      },
    };
    const graph = { schemaVersion: 1, nodes: [manual, { id: 'a', type: 'drive.read', params: { fileId: 'f1' } }], edges: [{ from: 'start', to: 'a' }] };
    let engine = new FlowEngine({ dbPath, executors, consentKey: KEY });
    engine.startRun({ runId: 'run_loop', orgId: ORG, idempotencyKey: 'evt_loop', graph });
    for (let i = 0; i < 4; i += 1) {
      await assert.rejects(engine.drive('run_loop'), { name: 'SimulatedCrash' });
      engine.close();
      engine = new FlowEngine({ dbPath, executors, consentKey: KEY });
    }
    try {
      assert.equal(engine.getRun('run_loop').steps[1].status, STEP_STATUS.DEAD_LETTERED);
      assert.equal(engine.deadLetters('run_loop')[0].reason, 'CRASH_LOOP');
      assert.equal((await engine.drive('run_loop')).status, RUN_STATUS.FAILED);
    } finally {
      engine.close();
    }
  });
});

// ---------------------------------------------------------------- retry -> DLQ

describe('durable runner: exponential retry budget and dead-letter queue', () => {
  test('backoff is exponential and capped', () => {
    const p = { maxAttempts: 10, baseDelayMs: 100, factor: 2, maxDelayMs: 1000 };
    assert.deepEqual([1, 2, 3, 4, 5, 6].map((n) => backoffDelay(n, p)), [100, 200, 400, 800, 1000, 1000]);
  });

  test('transient failures retry with backoff then dead-letter on exhaustion; the run fails visibly', async () => {
    const clock = fakeClock();
    let attempts = 0;
    const engine = new FlowEngine({
      dbPath: tempDb(),
      consentKey: KEY,
      now: clock.now,
      sleep: clock.sleep,
      executors: {
        'core.trigger.manual': async () => ({}),
        'git.read_pr': async ({ attempt }) => {
          attempts += 1;
          assert.equal(attempt, attempts);
          throw new Error(`QuantGit 503 (attempt ${attempt})`);
        },
        'mail.search': async () => assert.fail('downstream step must never run'),
      },
    });
    try {
      engine.startRun({
        runId: 'run_retry',
        orgId: ORG,
        idempotencyKey: 'evt_r',
        retry: { maxAttempts: 4, baseDelayMs: 100, factor: 2, maxDelayMs: 10_000 },
        graph: {
          schemaVersion: 1,
          nodes: [manual, { id: 'pr', type: 'git.read_pr', params: { repo: 'quant/flow', number: 1 } }, { id: 'm', type: 'mail.search', params: { query: 'x' } }],
          edges: [{ from: 'start', to: 'pr' }, { from: 'pr', to: 'm' }],
        },
      });
      const final = await engine.drive('run_retry');
      assert.equal(attempts, 4);
      assert.deepEqual(clock.delays, [100, 200, 400]);
      assert.equal(final.status, RUN_STATUS.FAILED);
      const pr = final.steps.find((s) => s.nodeId === 'pr');
      assert.equal(pr.status, STEP_STATUS.DEAD_LETTERED);
      assert.equal(pr.failures, 4);
      assert.match(pr.lastError, /QuantGit 503 \(attempt 4\)/);
      assert.equal(final.steps.find((s) => s.nodeId === 'm').status, STEP_STATUS.PENDING);
      const dlq = engine.deadLetters('run_retry');
      assert.equal(dlq.length, 1);
      assert.deepEqual({ nodeId: dlq[0].nodeId, attempts: dlq[0].attempts, reason: dlq[0].reason }, { nodeId: 'pr', attempts: 4, reason: 'RETRY_EXHAUSTED' });
      assert.equal(dlq[0].idempotencyKey, pr.idempotencyKey);
      const retries = engine.events('run_retry').filter((e) => e.nodeId === 'pr' && e.toStatus === STEP_STATUS.RETRY_WAIT);
      assert.equal(retries.length, 3);
    } finally {
      engine.close();
    }
  });

  test('recovers when a retry succeeds inside the budget', async () => {
    const clock = fakeClock();
    let n = 0;
    const engine = new FlowEngine({
      dbPath: tempDb(),
      consentKey: KEY,
      now: clock.now,
      sleep: clock.sleep,
      executors: {
        'core.trigger.manual': async () => ({}),
        'drive.read': async () => {
          n += 1;
          if (n < 3) throw new Error('timeout');
          return { ok: n };
        },
      },
    });
    try {
      engine.startRun({ runId: 'run_ok', orgId: ORG, idempotencyKey: 'evt_ok', graph: { schemaVersion: 1, nodes: [manual, { id: 'a', type: 'drive.read', params: { fileId: 'f' } }], edges: [{ from: 'start', to: 'a' }] } });
      const final = await engine.drive('run_ok');
      assert.equal(final.status, RUN_STATUS.SUCCEEDED);
      assert.deepEqual(final.steps[1].output, { ok: 3 });
      assert.deepEqual(engine.deadLetters('run_ok'), []);
    } finally {
      engine.close();
    }
  });

  test('permanent errors skip the retry budget and go straight to the DLQ', async () => {
    const clock = fakeClock();
    let n = 0;
    const engine = new FlowEngine({
      dbPath: tempDb(),
      consentKey: KEY,
      now: clock.now,
      sleep: clock.sleep,
      executors: {
        'core.trigger.manual': async () => ({}),
        'drive.read': async () => {
          n += 1;
          throw new PermanentError('file not found', { code: 'NOT_FOUND' });
        },
      },
    });
    try {
      engine.startRun({ runId: 'run_perm', orgId: ORG, idempotencyKey: 'evt_p', graph: { schemaVersion: 1, nodes: [manual, { id: 'a', type: 'drive.read', params: { fileId: 'f' } }], edges: [{ from: 'start', to: 'a' }] } });
      assert.equal((await engine.drive('run_perm')).status, RUN_STATUS.FAILED);
      assert.equal(n, 1);
      assert.deepEqual(clock.delays, []);
      assert.equal(engine.deadLetters('run_perm')[0].reason, 'PERMANENT:NOT_FOUND');
    } finally {
      engine.close();
    }
  });
});

// ---------------------------------------------------------------- consent gate

describe('Consent Sheet Gate: fail-closed AWAITING_CONSENT on write/destructive connectors', () => {
  const cases = [
    { label: 'mail.send (write)', node: sendMail },
    { label: 'pay.payout (destructive)', node: { id: 'payout', type: 'pay.payout', params: { beneficiaryId: 'ben_1', amountMinor: 250000, currency: 'INR' } } },
    { label: 'git.merge (destructive)', node: { id: 'merge', type: 'git.merge', params: { repo: 'quant/flow', number: 42, method: 'squash' } } },
  ];

  for (const { label, node } of cases) {
    test(`${label}: pauses without a grant, rejects bad grants, runs exactly once with a valid grant`, async () => {
      const clock = fakeClock();
      const effects = [];
      const engine = new FlowEngine({
        dbPath: tempDb(),
        consentKey: KEY,
        now: clock.now,
        sleep: clock.sleep,
        executors: {
          'core.trigger.manual': async () => ({}),
          [node.type]: async ({ consentGrantId, idempotencyKey }) => {
            effects.push({ consentGrantId, idempotencyKey });
            return { done: true };
          },
        },
      });
      const runId = `run_${node.id}`;
      try {
        engine.startRun({ runId, orgId: ORG, idempotencyKey: `evt_${node.id}`, graph: { schemaVersion: 1, nodes: [manual, node], edges: [{ from: 'start', to: node.id }] } });

        // 1. No grant: paused, connector never invoked.
        let state = await engine.drive(runId);
        assert.equal(state.status, RUN_STATUS.AWAITING_CONSENT);
        assert.equal(state.steps[1].status, STEP_STATUS.AWAITING_CONSENT);
        assert.equal(state.steps[1].lastError, 'CONSENT_MISSING');
        assert.equal(effects.length, 0);
        // Re-driving stays paused and does not burn retry budget.
        state = await engine.drive(runId);
        assert.equal(state.status, RUN_STATUS.AWAITING_CONSENT);
        assert.equal(state.steps[1].failures, 0);

        const base = { sub: 'usr_owner', orgId: ORG, runId, nodeId: node.id, nodeType: node.type, params: node.params, now: clock.now() };
        const tampered = { ...node.params };
        const firstKey = Object.keys(tampered).find((k) => typeof tampered[k] === 'number' || typeof tampered[k] === 'string');
        tampered[firstKey] = typeof tampered[firstKey] === 'number' ? tampered[firstKey] + 1 : `${tampered[firstKey]}x`;
        const good = mintConsentGrant(KEY, base);
        const [body, sig] = good.split('.');
        const flipped = `${sig[0] === 'A' ? 'B' : 'A'}${sig.slice(1)}`;
        const bad = [
          ['CONSENT_ARGS_MISMATCH', mintConsentGrant(KEY, { ...base, params: tampered })],
          ['CONSENT_RUN_MISMATCH', mintConsentGrant(KEY, { ...base, runId: 'run_other' })],
          ['CONSENT_NODE_MISMATCH', mintConsentGrant(KEY, { ...base, nodeId: 'other' })],
          ['CONSENT_ORG_MISMATCH', mintConsentGrant(KEY, { ...base, orgId: 'org_evil' })],
          ['CONSENT_BAD_SIGNATURE', mintConsentGrant(randomBytes(32), base)],
          ['CONSENT_BAD_SIGNATURE', `${body}.${flipped}`],
          ['CONSENT_EXPIRED', mintConsentGrant(KEY, { ...base, now: clock.now() - 20 * 60_000, ttlMs: 60_000 })],
          ['CONSENT_MALFORMED', 'not-a-grant'],
        ];
        for (const [reason, token] of bad) {
          assert.deepEqual(engine.attachConsent(runId, node.id, token), { ok: false, reason }, reason);
        }
        state = await engine.drive(runId);
        assert.equal(state.status, RUN_STATUS.AWAITING_CONSENT);
        assert.equal(effects.length, 0, 'no rejected grant may unlock the connector');

        // 2. Valid grant: executes exactly once, carrying the grant id.
        const attached = engine.attachConsent(runId, node.id, good);
        assert.equal(attached.ok, true);
        state = await engine.drive(runId);
        assert.equal(state.status, RUN_STATUS.SUCCEEDED);
        assert.equal(effects.length, 1);
        assert.equal(effects[0].consentGrantId, attached.grantId);
        await engine.drive(runId);
        assert.equal(effects.length, 1);
      } finally {
        engine.close();
      }
    });
  }

  test('a grant that expires or is revoked after attachment is re-checked at execution time', async () => {
    const clock = fakeClock();
    let sent = 0;
    const engine = new FlowEngine({
      dbPath: tempDb(),
      consentKey: KEY,
      now: clock.now,
      sleep: clock.sleep,
      executors: { 'core.trigger.manual': async () => ({}), 'mail.send': async () => ({ sent: ++sent }) },
    });
    try {
      const graph = { schemaVersion: 1, nodes: [manual, sendMail], edges: [{ from: 'start', to: 'notify' }] };
      engine.startRun({ runId: 'run_exp', orgId: ORG, idempotencyKey: 'evt_exp', graph });
      const base = { sub: 'usr_1', orgId: ORG, runId: 'run_exp', nodeId: 'notify', nodeType: 'mail.send', params: sendMail.params };

      assert.equal(engine.attachConsent('run_exp', 'notify', mintConsentGrant(KEY, { ...base, now: clock.now(), ttlMs: 60_000 })).ok, true);
      clock.t += 61_000;
      let state = await engine.drive('run_exp');
      assert.equal(state.status, RUN_STATUS.AWAITING_CONSENT);
      assert.equal(state.steps[1].lastError, 'CONSENT_EXPIRED');

      const fresh = mintConsentGrant(KEY, { ...base, now: clock.now(), grantId: '7f2c2d4e-0000-4000-8000-000000000001' });
      assert.equal(engine.attachConsent('run_exp', 'notify', fresh).ok, true);
      engine.revokeConsent('7f2c2d4e-0000-4000-8000-000000000001');
      state = await engine.drive('run_exp');
      assert.equal(state.status, RUN_STATUS.AWAITING_CONSENT);
      assert.equal(sent, 0);
    } finally {
      engine.close();
    }
  });

  test('read-only connectors run without any grant', async () => {
    const engine = new FlowEngine({
      dbPath: tempDb(),
      consentKey: KEY,
      executors: { 'core.trigger.manual': async () => ({}), 'pay.get_balance': async () => ({ balanceMinor: 100 }) },
    });
    try {
      engine.startRun({ runId: 'run_read', orgId: ORG, idempotencyKey: 'evt_read', graph: { schemaVersion: 1, nodes: [manual, { id: 'b', type: 'pay.get_balance', params: { merchantId: 'm_1' } }], edges: [{ from: 'start', to: 'b' }] } });
      assert.equal((await engine.drive('run_read')).status, RUN_STATUS.SUCCEEDED);
    } finally {
      engine.close();
    }
  });
});
