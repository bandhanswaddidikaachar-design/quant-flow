-- quant-flow / flow-engine — Postgres 16 schema v1 (production mirror of the SQLite WAL store).
-- Apply inside a transaction. Every tenant table is scoped by org_id and protected by RLS
-- keyed on the `quant_flow.org_id` session setting, set per request by the API from the
-- verified QuantID token (never from client headers).

BEGIN;

CREATE SCHEMA IF NOT EXISTS quant_flow;
SET search_path = quant_flow;

CREATE TABLE IF NOT EXISTS flow_runs (
  run_id          TEXT PRIMARY KEY,
  org_id          TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  graph_json      JSONB NOT NULL,
  graph_hash      CHAR(64) NOT NULL,
  retry_json      JSONB NOT NULL,
  status          TEXT NOT NULL CHECK (status IN ('RUNNING', 'AWAITING_CONSENT', 'SUCCEEDED', 'FAILED')),
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (org_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS flow_steps (
  run_id           TEXT NOT NULL REFERENCES flow_runs (run_id) ON DELETE CASCADE,
  org_id           TEXT NOT NULL,
  node_id          TEXT NOT NULL,
  node_type        TEXT NOT NULL,
  ordinal          INTEGER NOT NULL CHECK (ordinal >= 0),
  status           TEXT NOT NULL CHECK (status IN ('PENDING', 'RUNNING', 'RETRY_WAIT', 'AWAITING_CONSENT', 'SUCCEEDED', 'DEAD_LETTERED')),
  failures         INTEGER NOT NULL DEFAULT 0 CHECK (failures >= 0),
  recoveries       INTEGER NOT NULL DEFAULT 0 CHECK (recoveries >= 0),
  idempotency_key  CHAR(64) NOT NULL UNIQUE,
  next_attempt_at  TIMESTAMPTZ,
  output_json      JSONB,
  last_error       TEXT,
  consent_grant_id UUID,
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, node_id),
  UNIQUE (run_id, ordinal)
);
CREATE INDEX IF NOT EXISTS flow_steps_due ON flow_steps (status, next_attempt_at) WHERE status IN ('PENDING', 'RETRY_WAIT');

-- Append-only transition log. UPDATE/DELETE are revoked below.
CREATE TABLE IF NOT EXISTS flow_step_events (
  seq         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  run_id      TEXT NOT NULL REFERENCES flow_runs (run_id) ON DELETE CASCADE,
  org_id      TEXT NOT NULL,
  node_id     TEXT,
  from_status TEXT,
  to_status   TEXT NOT NULL,
  attempt     INTEGER,
  detail      TEXT,
  at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS flow_step_events_run ON flow_step_events (run_id, seq);

CREATE TABLE IF NOT EXISTS flow_consent_grants (
  run_id      TEXT NOT NULL REFERENCES flow_runs (run_id) ON DELETE CASCADE,
  org_id      TEXT NOT NULL,
  node_id     TEXT NOT NULL,
  grant_id    UUID NOT NULL,
  token       TEXT NOT NULL,
  attached_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, node_id)
);

CREATE TABLE IF NOT EXISTS flow_consent_revocations (
  grant_id   UUID PRIMARY KEY,
  org_id     TEXT NOT NULL,
  revoked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS flow_dead_letters (
  dlq_id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  run_id          TEXT NOT NULL REFERENCES flow_runs (run_id) ON DELETE CASCADE,
  org_id          TEXT NOT NULL,
  node_id         TEXT NOT NULL,
  node_type       TEXT NOT NULL,
  idempotency_key CHAR(64) NOT NULL UNIQUE,
  attempts        INTEGER NOT NULL,
  reason          TEXT NOT NULL,
  last_error      TEXT NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  resolved_at     TIMESTAMPTZ
);

-- Row-level security: tenant isolation on every table.
DO $$
DECLARE t TEXT;
BEGIN
  FOREACH t IN ARRAY ARRAY['flow_runs', 'flow_steps', 'flow_step_events', 'flow_consent_grants', 'flow_consent_revocations', 'flow_dead_letters'] LOOP
    EXECUTE format('ALTER TABLE quant_flow.%I ENABLE ROW LEVEL SECURITY', t);
    EXECUTE format('ALTER TABLE quant_flow.%I FORCE ROW LEVEL SECURITY', t);
    EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON quant_flow.%I', t);
    EXECUTE format(
      'CREATE POLICY tenant_isolation ON quant_flow.%I USING (org_id = current_setting(''quant_flow.org_id'', true)) WITH CHECK (org_id = current_setting(''quant_flow.org_id'', true))',
      t
    );
  END LOOP;
END $$;

-- Least-privilege application role (created by ops; NOLOGIN placeholder here).
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'quant_flow_app') THEN
    CREATE ROLE quant_flow_app NOLOGIN;
  END IF;
END $$;
GRANT USAGE ON SCHEMA quant_flow TO quant_flow_app;
GRANT SELECT, INSERT, UPDATE ON flow_runs, flow_steps, flow_consent_grants, flow_dead_letters TO quant_flow_app;
GRANT SELECT, INSERT ON flow_step_events, flow_consent_revocations TO quant_flow_app;
REVOKE UPDATE, DELETE, TRUNCATE ON flow_step_events FROM quant_flow_app;

COMMIT;
