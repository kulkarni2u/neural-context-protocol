"""Versioned sidecar schema. Each migration runs in one transaction.

Never edit a released migration; append a new version. ``schema_migrations``
stores a checksum so an edited one is refused.
"""

from __future__ import annotations

APPLICATION_ID = 0x4E435043  # "NCPC"

_NS = "principal_scope TEXT NOT NULL, pipeline_id TEXT NOT NULL"
_CONTRACT_FK = (
    "FOREIGN KEY (principal_scope, pipeline_id, contract_id)"
    " REFERENCES contracts (principal_scope, pipeline_id, contract_id)"
)
_BRANCH_FK = (
    "FOREIGN KEY (principal_scope, pipeline_id, branch_id)"
    " REFERENCES branches (principal_scope, pipeline_id, branch_id)"
)

V1: tuple[str, ...] = (
    f"""CREATE TABLE contracts (
        {_NS}, contract_id TEXT NOT NULL, principal TEXT NOT NULL, task TEXT NOT NULL,
        revision INTEGER NOT NULL, status TEXT NOT NULL CHECK (status IN ('active', 'retired')),
        expires_at REAL NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, contract_id))""",
    f"""CREATE TABLE assumptions (
        {_NS}, contract_id TEXT NOT NULL, key TEXT NOT NULL, source_id TEXT NOT NULL,
        expected_revision TEXT, op TEXT NOT NULL CHECK (op IN ('revision', 'eq', 'min')),
        path TEXT, value_json TEXT, max_age_seconds REAL,
        required INTEGER NOT NULL CHECK (required IN (0, 1)), evidence_id TEXT,
        PRIMARY KEY (principal_scope, pipeline_id, contract_id, key), {_CONTRACT_FK})""",
    # The reverse index: who depends on source_id.
    f"""CREATE TABLE dependencies (
        {_NS}, source_id TEXT NOT NULL,
        dependent_kind TEXT NOT NULL CHECK (dependent_kind IN ('contract', 'item', 'entity')),
        dependent_id TEXT NOT NULL, relation TEXT NOT NULL,
        required INTEGER NOT NULL CHECK (required IN (0, 1)),
        justification TEXT, created_at REAL NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, source_id, dependent_kind, dependent_id, relation))""",
    "CREATE INDEX idx_dependencies_dependent ON dependencies"
    " (principal_scope, pipeline_id, dependent_kind, dependent_id)",
    # Last revision seen per watched source, for polling.
    f"""CREATE TABLE sources (
        {_NS}, source_id TEXT NOT NULL, revision TEXT, checked_at REAL NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, source_id))""",
    f"""CREATE TABLE impacts (
        seq INTEGER PRIMARY KEY AUTOINCREMENT, {_NS}, change_id TEXT NOT NULL,
        impact_ref TEXT NOT NULL, payload_sha256 TEXT NOT NULL, actor TEXT NOT NULL,
        source_id TEXT NOT NULL, old_revision TEXT NOT NULL, new_revision TEXT NOT NULL,
        current_revision TEXT NOT NULL, out_of_order INTEGER NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('complete', 'incomplete')),
        walk_revision INTEGER NOT NULL, cursor_json TEXT NOT NULL,
        created_at REAL NOT NULL, updated_at REAL NOT NULL,
        UNIQUE (principal_scope, pipeline_id, change_id))""",
    "CREATE INDEX idx_impacts_status ON impacts (principal_scope, pipeline_id, status, seq)",
    f"""CREATE TABLE holds (
        {_NS}, hold_id TEXT NOT NULL, contract_id TEXT NOT NULL, source_id TEXT NOT NULL,
        via_id TEXT NOT NULL, required_revision TEXT NOT NULL, change_id TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('open', 'cleared', 'superseded')),
        created_at REAL NOT NULL, closed_at REAL, evidence_json TEXT,
        PRIMARY KEY (principal_scope, pipeline_id, hold_id), {_CONTRACT_FK})""",
    "CREATE INDEX idx_holds_contract ON holds (principal_scope, pipeline_id, contract_id, status)",
    f"""CREATE TABLE subscriptions (
        {_NS}, subscription_id TEXT NOT NULL, principal TEXT NOT NULL,
        kind TEXT NOT NULL CHECK (kind IN ('source', 'ontology')), selector_json TEXT NOT NULL,
        role TEXT NOT NULL, status TEXT NOT NULL CHECK (status IN ('active', 'expired', 'cancelled')),
        expires_at REAL NOT NULL, created_at REAL NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, subscription_id))""",
    f"""CREATE TABLE outbox (
        seq INTEGER PRIMARY KEY AUTOINCREMENT, {_NS}, event_id TEXT NOT NULL,
        recipient TEXT NOT NULL, affected_revision TEXT NOT NULL, source_id TEXT NOT NULL,
        whisper_id TEXT NOT NULL UNIQUE, impact_ref TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN
            ('pending', 'inflight', 'deferred', 'sent', 'expired', 'suppressed', 'failed')),
        reason TEXT, attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at REAL NOT NULL,
        expires_at REAL NOT NULL, claim_token TEXT, claim_expires_at REAL,
        created_at REAL NOT NULL, sent_at REAL, acked_at REAL,
        UNIQUE (principal_scope, pipeline_id, event_id, recipient, affected_revision))""",
    "CREATE INDEX idx_outbox_due ON outbox (principal_scope, pipeline_id, status, next_attempt_at)",
    "CREATE INDEX idx_outbox_recipient ON outbox (principal_scope, pipeline_id, recipient, sent_at)",
    # Receiver-side deduplication of at-least-once delivery.
    f"""CREATE TABLE receipts (
        {_NS}, recipient TEXT NOT NULL, whisper_id TEXT NOT NULL,
        first_received_at REAL NOT NULL, deliveries INTEGER NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, recipient, whisper_id))""",
    f"""CREATE TABLE quarantines (
        {_NS}, item_id TEXT NOT NULL, state TEXT NOT NULL CHECK (state IN
            ('observed', 'contested', 'quarantined', 'restored', 'retired')),
        revision INTEGER NOT NULL, covered_json TEXT NOT NULL, item_revision TEXT NOT NULL,
        reason TEXT NOT NULL, actor TEXT NOT NULL, evidence_id TEXT, updated_at REAL NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, item_id))""",
    f"""CREATE TABLE signals (
        {_NS}, item_id TEXT NOT NULL, kind TEXT NOT NULL, origin TEXT NOT NULL,
        evidence_id TEXT NOT NULL, observed_at REAL NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, item_id, kind, origin, evidence_id))""",
    f"""CREATE TABLE branches (
        {_NS}, branch_id TEXT NOT NULL, name TEXT NOT NULL, principal TEXT NOT NULL,
        revision INTEGER NOT NULL, status TEXT NOT NULL CHECK (status IN ('open', 'merged', 'abandoned')),
        base_json TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, branch_id))""",
    f"""CREATE TABLE branch_items (
        {_NS}, branch_id TEXT NOT NULL, item_key TEXT NOT NULL, base_source_id TEXT, base_revision TEXT,
        status TEXT NOT NULL CHECK (status IN ('hypothesis', 'rejected', 'promoted')),
        layer TEXT NOT NULL, src TEXT NOT NULL, base_trust REAL NOT NULL, content TEXT NOT NULL,
        conditions_json TEXT NOT NULL, evidence_json TEXT NOT NULL, rejected_reason TEXT,
        updated_at REAL NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, branch_id, item_key), {_BRANCH_FK})""",
    f"""CREATE TABLE proposals (
        {_NS}, proposal_id TEXT NOT NULL, branch_id TEXT NOT NULL, branch_revision INTEGER NOT NULL,
        proposer TEXT NOT NULL, digest TEXT NOT NULL, base_json TEXT NOT NULL,
        items_json TEXT NOT NULL, conflicts_json TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN
            ('pending', 'blocked', 'approved', 'applying', 'partial', 'applied', 'stale')),
        approver TEXT, approval_id TEXT, approval_expires_at REAL, request_id TEXT,
        results_json TEXT NOT NULL DEFAULT '{{}}', created_at REAL NOT NULL, updated_at REAL NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, proposal_id), {_BRANCH_FK})""",
    f"""CREATE TABLE recommendations (
        {_NS}, kind TEXT NOT NULL CHECK (kind IN ('revalidate', 'consolidate')),
        subject_id TEXT NOT NULL, subject_revision TEXT NOT NULL, detail_json TEXT NOT NULL,
        created_at REAL NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, kind, subject_id, subject_revision))""",
    f"""CREATE TABLE jobs (
        {_NS}, job_name TEXT NOT NULL, holder TEXT, lease_token INTEGER NOT NULL,
        lease_expires_at REAL, paused INTEGER NOT NULL DEFAULT 0, cursor_json TEXT NOT NULL,
        checkpoint INTEGER NOT NULL DEFAULT 0, updated_at REAL NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, job_name))""",
    f"""CREATE TABLE audit (
        seq INTEGER PRIMARY KEY AUTOINCREMENT, {_NS}, at REAL NOT NULL, actor TEXT NOT NULL,
        action TEXT NOT NULL, entity_kind TEXT NOT NULL, entity_id TEXT NOT NULL,
        from_state TEXT, to_state TEXT, reason TEXT, evidence_id TEXT, detail_json TEXT NOT NULL)""",
    "CREATE INDEX idx_audit_entity ON audit (principal_scope, pipeline_id, entity_kind, entity_id, seq)",
    "CREATE TRIGGER audit_no_update BEFORE UPDATE ON audit"
    " BEGIN SELECT RAISE(ABORT, 'audit is append-only'); END",
    "CREATE TRIGGER audit_no_delete BEFORE DELETE ON audit"
    " BEGIN SELECT RAISE(ABORT, 'audit is append-only'); END",
)

# The change feed (ncp.consistency.changes). IF NOT EXISTS, because a downgrade leaves the tables behind.
CHANGES: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS change_feed (
        one INTEGER PRIMARY KEY CHECK (one = 1), feed_id TEXT NOT NULL,
        enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
        max_events INTEGER NOT NULL, max_age_seconds REAL NOT NULL, updated_at REAL NOT NULL)""",
    # One stream per principal and pipeline: seq has no gaps, and only its oldest rows are ever deleted.
    # ``change`` is the change itself and, on a second line, what was behind it for this task at that moment.
    f"""CREATE TABLE IF NOT EXISTS change_events (
        {_NS}, principal TEXT NOT NULL, seq INTEGER NOT NULL, event_id TEXT NOT NULL UNIQUE,
        task TEXT NOT NULL, kind TEXT NOT NULL, revision INTEGER, change TEXT NOT NULL, observed_at REAL NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, principal, seq))""",
    # The last deadline reported per contract, so that a worker says it once, also after a restart.
    f"""CREATE TABLE IF NOT EXISTS change_marks (
        {_NS}, contract_id TEXT NOT NULL, kind TEXT NOT NULL, generation TEXT NOT NULL,
        revision INTEGER NOT NULL, at REAL NOT NULL,
        PRIMARY KEY (principal_scope, pipeline_id, contract_id, kind))""",
)

# What every sidecar has.
MIGRATIONS: tuple[tuple[int, tuple[str, ...]], ...] = ((1, V1),)
# What a reviewer can add to one, and take away again, so that a package without it can still open the others.
OPTIONAL: tuple[tuple[int, tuple[str, ...]], ...] = ((2, CHANGES),)
