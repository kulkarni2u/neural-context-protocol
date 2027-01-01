-- UP
-- Proposals of a policy, made from confirmed incidents. improvement_attempts
-- cannot hold them: its rows are changed in place, two workers can add two of
-- the same, and it has no version, digest, owner or scope.
SET LOCAL lock_timeout = '5s';
CREATE TABLE IF NOT EXISTS {schema}.{prefix}policy_incidents (
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    incident_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    group_key TEXT NOT NULL,
    origin_run_id TEXT NOT NULL,
    content TEXT NOT NULL,
    state TEXT NOT NULL,
    conflicts_with TEXT,
    valid_until DOUBLE PRECISION,
    spent INTEGER NOT NULL DEFAULT 0,
    reported_by TEXT NOT NULL,
    reviewed_by TEXT,
    created_at DOUBLE PRECISION NOT NULL,
    reviewed_at DOUBLE PRECISION,
    PRIMARY KEY (workspace_id, project_id, incident_id)
);
CREATE INDEX IF NOT EXISTS {prefix}idx_policy_incidents_group
    ON {schema}.{prefix}policy_incidents (workspace_id, project_id, group_key);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}policy_proposals (
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    proposal_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    group_key TEXT NOT NULL,
    group_json TEXT NOT NULL,
    owner TEXT NOT NULL,
    threshold INTEGER NOT NULL,
    latest_version BIGINT NOT NULL,
    status TEXT NOT NULL,
    is_open INTEGER NOT NULL,
    eligible INTEGER NOT NULL,
    created_by TEXT NOT NULL,
    created_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (workspace_id, project_id, proposal_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS {prefix}idx_policy_proposals_open
    ON {schema}.{prefix}policy_proposals (workspace_id, project_id, group_key) WHERE is_open = 1;

CREATE TABLE IF NOT EXISTS {schema}.{prefix}policy_versions (
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    proposal_id TEXT NOT NULL,
    version BIGINT NOT NULL,
    content_digest TEXT NOT NULL,
    payload TEXT NOT NULL,
    flags TEXT NOT NULL,
    created_by TEXT NOT NULL,
    created_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (workspace_id, project_id, proposal_id, version)
);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}policy_records (
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    record_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    record_digest TEXT NOT NULL,
    sender TEXT NOT NULL,
    proposal_id TEXT NOT NULL,
    version BIGINT NOT NULL,
    content_digest TEXT NOT NULL,
    replay_id TEXT,
    record TEXT NOT NULL,
    additional TEXT,
    answer TEXT NOT NULL,
    created_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (workspace_id, project_id, kind, record_id)
);
CREATE INDEX IF NOT EXISTS {prefix}idx_policy_records_proposal
    ON {schema}.{prefix}policy_records (workspace_id, project_id, proposal_id);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}policy_scopes (
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    scope_key TEXT NOT NULL,
    scope TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    activation_id TEXT,
    evidence_lost INTEGER NOT NULL DEFAULT 0,
    reported_version TEXT,
    PRIMARY KEY (workspace_id, project_id, scope_key)
);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}policy_activations (
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    scope_key TEXT NOT NULL,
    proposal_id TEXT NOT NULL,
    version BIGINT NOT NULL,
    content_digest TEXT NOT NULL,
    decision_record_id TEXT NOT NULL,
    prior_version TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    replaced_id TEXT,
    state TEXT NOT NULL,
    PRIMARY KEY (workspace_id, project_id, activation_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS {prefix}idx_policy_activations_decision
    ON {schema}.{prefix}policy_activations (workspace_id, project_id, decision_record_id);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}policy_violations (
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    violation_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    code TEXT NOT NULL,
    kind TEXT NOT NULL,
    record_digest TEXT NOT NULL,
    sender TEXT NOT NULL,
    proposal_id TEXT,
    version BIGINT,
    event TEXT,
    reported_version TEXT,
    created_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (workspace_id, project_id, violation_id)
);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}policy_suggestions (
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    suggestion_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    proposal_id TEXT NOT NULL,
    version BIGINT NOT NULL,
    changes TEXT NOT NULL,
    suggested_by TEXT NOT NULL,
    created_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (workspace_id, project_id, suggestion_id)
);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}policy_notices (
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    audience TEXT NOT NULL,
    kind TEXT NOT NULL,
    proposal_id TEXT,
    version BIGINT,
    detail TEXT,
    created_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (workspace_id, project_id, seq)
);

-- DOWN
DROP TABLE IF EXISTS {schema}.{prefix}policy_notices;
DROP TABLE IF EXISTS {schema}.{prefix}policy_suggestions;
DROP TABLE IF EXISTS {schema}.{prefix}policy_violations;
DROP TABLE IF EXISTS {schema}.{prefix}policy_activations;
DROP TABLE IF EXISTS {schema}.{prefix}policy_scopes;
DROP TABLE IF EXISTS {schema}.{prefix}policy_records;
DROP TABLE IF EXISTS {schema}.{prefix}policy_versions;
DROP TABLE IF EXISTS {schema}.{prefix}policy_proposals;
DROP TABLE IF EXISTS {schema}.{prefix}policy_incidents;
