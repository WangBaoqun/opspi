-- OpsPi PostgreSQL Schema (Week 2)

CREATE TABLE IF NOT EXISTS incidents (
    id                UUID PRIMARY KEY,
    tenant_id         VARCHAR(64) NOT NULL,
    alert_fingerprint VARCHAR(128) NOT NULL,
    alert_name        VARCHAR(128) NOT NULL DEFAULT '',
    service           VARCHAR(64) NOT NULL DEFAULT '',
    severity          VARCHAR(32) NOT NULL DEFAULT '',
    summary           TEXT NOT NULL DEFAULT '',
    status            VARCHAR(32) NOT NULL,   -- pending | running | waiting_approval | completed | cancelled | failed
    phase             VARCHAR(32) NOT NULL,   -- triage | investigate | verify | remediate
    active_node_id    UUID,
    total_tokens      INT DEFAULT 0,
    metrics_json      JSONB NOT NULL DEFAULT '{}'::jsonb,
    result_json       JSONB,
    error_message     TEXT NOT NULL DEFAULT '',
    created_at        TIMESTAMPTZ DEFAULT now(),
    updated_at        TIMESTAMPTZ DEFAULT now()
);

-- Active-only Partial Unique Index: deduplicate webhook storms while active,
-- but allow fresh incidents once the previous incident reaches a terminal state.
CREATE UNIQUE INDEX IF NOT EXISTS idx_incidents_active_fingerprint
    ON incidents (tenant_id, alert_fingerprint)
    WHERE status IN ('pending', 'running', 'waiting_approval');

CREATE INDEX IF NOT EXISTS idx_incidents_tenant_created
    ON incidents (tenant_id, created_at DESC);

CREATE TABLE IF NOT EXISTS session_nodes (
    id              UUID PRIMARY KEY,
    incident_id     UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    parent_id       UUID REFERENCES session_nodes(id),
    branch_name     VARCHAR(64) DEFAULT 'main',
    branch_status   VARCHAR(16) DEFAULT 'active', -- active | merged | pruned
    role            VARCHAR(32) NOT NULL,         -- user | phase_change | tool_call | tool_result | assistant | system_summary
    content_json    JSONB NOT NULL,
    pinned_evidence BOOLEAN DEFAULT FALSE,
    seq_no          BIGINT NOT NULL,
    created_at      TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_nodes_incident_seq ON session_nodes(incident_id, seq_no);

CREATE TABLE IF NOT EXISTS tool_approvals (
    id              UUID PRIMARY KEY,
    incident_id     UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    tenant_id       VARCHAR(64) NOT NULL,
    tool_call_id    VARCHAR(128) NOT NULL,
    tool_name       VARCHAR(64) NOT NULL,
    args_json       JSONB NOT NULL,
    risk_level      VARCHAR(16) NOT NULL, -- read_only | write_high_risk
    status          VARCHAR(16) NOT NULL, -- auto_approved | pending | approved | rejected | cancelled | expired
    reviewer        VARCHAR(64) NOT NULL DEFAULT '',
    decision_reason TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ DEFAULT now(),
    decided_at      TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_approvals_incident ON tool_approvals(incident_id, created_at DESC);

CREATE TABLE IF NOT EXISTS tool_artifacts (
    id              UUID PRIMARY KEY,
    incident_id     UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    tool_call_id    VARCHAR(128) NOT NULL,
    summary_text    TEXT NOT NULL,
    raw_storage_key VARCHAR(256) NOT NULL,
    byte_size       INT NOT NULL,
    created_at      TIMESTAMPTZ DEFAULT now()
);
