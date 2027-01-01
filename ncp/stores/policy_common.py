"""The tables of :mod:`ncp.policy`, and one way to use them on SQLite and PostgreSQL.

They are in the store and not in a file beside it, because two workers on two
hosts must not make two drafts of one thing. All of them are keyed by workspace
and project, and all writes for one of these run one after the other.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

# Migration 026 has the same. A version and a record are written once and never updated or trimmed.
POLICY_SCHEMA = """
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
"""
# SQLite has one namespace, and takes the same types.
SQLITE_POLICY_SCHEMA = POLICY_SCHEMA.replace("{schema}.", "").replace("{prefix}", "")

Execute = Callable[[str, tuple[Any, ...]], list[dict[str, Any]]]


class PolicyTables:
    """One transaction on the tables above, for one workspace and project.

    Every statement names a table without ``policy_``, and its first two columns
    are always those of this workspace and project: no caller can forget them.
    """

    def __init__(self, execute: Execute, workspace_id: str, project_id: str) -> None:
        self._execute = execute
        self._scope = (workspace_id, project_id)

    def find(self, table: str, order: str | None = None, **equal: Any) -> list[dict[str, Any]]:
        where = "".join(f" AND {column} = ?" for column in equal)
        return self._execute(f"SELECT * FROM {{t}}policy_{table} WHERE workspace_id = ? AND project_id = ?{where}"
                             + (f" ORDER BY {order}" if order else ""), (*self._scope, *equal.values()))

    def one(self, table: str, **equal: Any) -> dict[str, Any] | None:
        found = self.find(table, **equal)
        return found[0] if found else None

    def add(self, table: str, **values: Any) -> None:
        values = {"workspace_id": self._scope[0], "project_id": self._scope[1], **values}
        self._execute(f"INSERT INTO {{t}}policy_{table} ({', '.join(values)}) VALUES"
                      f" ({', '.join('?' * len(values))})", tuple(values.values()))

    def change(self, table: str, where: dict[str, Any], **values: Any) -> None:
        self._execute(f"UPDATE {{t}}policy_{table} SET {', '.join(f'{c} = ?' for c in values)}"
                      f" WHERE workspace_id = ? AND project_id = ?{''.join(f' AND {c} = ?' for c in where)}",
                      (*values.values(), *self._scope, *where.values()))

    def next(self, table: str) -> int:
        """The number after the highest there is. Nobody else can take it while this transaction is open."""
        found = self._execute(f"SELECT COALESCE(MAX(seq), 0) AS top FROM {{t}}policy_{table}"
                              " WHERE workspace_id = ? AND project_id = ?", self._scope)
        return int(found[0]["top"]) + 1
