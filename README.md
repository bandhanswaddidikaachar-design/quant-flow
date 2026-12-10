# quant-flow

QuantFlow is Quantrinity's durable workflow automation engine: cross-app automations with human approvals across QuantMail, QuantDrive, QuantWave, QuantGit and QuantPay. It is a standalone repo per ADR-031 and has no code inside `quant-platform`.

License: MIT. Permissive upstreams only (see `NOTICES.txt`).

## Status (QBA-03 bootstrap)

| Path | What it is |
|---|---|
| `services/flow-engine/` | Engine core. Zero runtime dependencies (Node 24 ESM, `node:sqlite`). |
| `services/flow-engine/db/001_flow_schema.sql` | Postgres 16 DDL mirroring the SQLite store, with RLS tenant isolation. |
| `scripts/ci/guard.mjs` | License firewall, banned `ee/`/`enterprise/` paths, `quant-platform` import boundary. |
| `.github/workflows/ci.yml` | Guard, engine tests, Postgres DDL apply check. |

Temporal (QBA-06) and the `@xyflow/react` console (QBA-07) are not wired in yet. The graph JSON this engine validates is the shape the canvas will serialize.

## flow-engine

**DAG validator (`src/dag.mjs`).** Graph shape is `{ schemaVersion: 1, nodes: [{ id, type, params }], edges: [{ from, to }] }`. It rejects cycles (and reports the cycle path), unknown node types, unknown, missing or invalid params, dangling or duplicate edges, triggers with inputs, graphs without a trigger, and nodes not reachable from a trigger. It returns a deterministic topological order. The node catalog is in `src/catalog.mjs`.

**Durable runner (`src/runner.mjs`).** It persists every step transition to SQLite in WAL mode (`synchronous=FULL`), with an append-only event log.

- Each step gets a stable idempotency key, `sha256(runId | nodeId | argsHash)`, which is passed to the connector.
- The runner writes `RUNNING` before the side effect. On restart, any `RUNNING` step returns to `PENDING` and is replayed with the same key, so the connector can deduplicate it.
- Failed steps retry with exponential backoff (`maxAttempts`, `baseDelayMs`, `factor`, `maxDelayMs`). When the budget is exhausted, the step goes to `flow_dead_letters` and the run is marked `FAILED`.
- A `PermanentError` skips retries. More than 3 crash recoveries on one step dead-letters it as `CRASH_LOOP`.
- Starting a run is idempotent per `(orgId, idempotencyKey)`. Reusing a key with a different graph is rejected.

**Consent Sheet Gate (`src/consent.mjs`).** Any node whose effect class is not `read` pauses the run in `AWAITING_CONSENT`, and so does any unknown node type. This includes `mail.send`, `drive.upload`, `wave.post`, `git.merge`, `pay.refund` and `pay.payout`. To proceed, the node needs a valid Consent Grant: an HMAC-SHA256 token bound to org, run, node, node type, the hash of the exact params, and an expiry of at most 24 h. The grant is verified when attached and again right before execution, so expiry and revocation take effect. Waiting for consent does not use up the retry budget.

```js
import { FlowEngine, mintConsentGrant } from './services/flow-engine/src/index.mjs';
const engine = new FlowEngine({ dbPath: 'flow.sqlite', consentKey, executors });
engine.startRun({ runId, orgId, idempotencyKey, graph });
await engine.drive(runId);                       // -> AWAITING_CONSENT on a write node
engine.attachConsent(runId, 'notify', grantToken);
await engine.drive(runId);                       // -> SUCCEEDED
```

`consentKey` must come from the secret store (OpenBao ref). Never commit it.

## Test

```
cd services/flow-engine
node --test tests/flow-engine.test.mjs
node ../../scripts/ci/guard.mjs ../..
```

## Ports (design §2.3)

Console 3006, API 8080, Temporal gRPC 7233, Temporal UI 8081, Postgres 5435. Proposed domain: `flow.quantrinity.in` (pending owner approval).
