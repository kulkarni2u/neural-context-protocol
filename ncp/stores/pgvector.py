"""pgvector-backed durable store implementation for the 0.2.0 rollout."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import replace as dataclass_replace
import hashlib
import json
import logging
import math
import struct
import sys
from pathlib import Path
from typing import Any
import time
import weakref
from uuid import uuid4

from ncp.config import NCPConfig
from ncp.memory_policy import SourceAuthority, clamp_chunk_to_sources
from ncp.stores.base import (
    FORGET_TOMBSTONE_EXPIRES_AT,
    BaseStore,
    NCPStoreError,
    NCPStoreUnavailableError,
    _forget_selector,
    _validate_turn_chunk_relation,
    _vacuum_cutoff,
    complete_turn_sources,
    merge_outcome_chunk_rows,
    resolve_gc_limits,
    turn_source_rows,
)
from ncp.stores.bitemporal import collect_successor_ids, filter_bitemporal
from ncp.stores.improvement_common import ATTEMPT_LIST_FIELDS, validate_attempt_fields
from ncp.stores.calibration import (
    EQUIVALENT_CONSOLIDATION,
    MAX_ALIAS_DEPTH,
    FeedbackRow,
    ReputationUpdate,
    compute_feedback_updates,
    registered_skill_chunk_ids,
    rollup_reputation,
    validate_chunk_alias,
)
from ncp.stores.consolidation import (
    cluster_by_tags,
    find_merge_candidates,
    is_near_duplicate,
    merged_dissent_count,
    split_current_and_historical,
)
from ncp.stores.graph import (
    backfill_edges_for_chunk,
    infer_edges_for_chunk,
    may_supersede,
    parse_supersedes_ids,
    edge_target_hidden,
    resolve_caused_by_fallback,
)
from ncp.stores.pgvector_schema import SchemaSetup, next_step
from ncp.stores.policy_common import POLICY_SCHEMA, PolicyTables
from ncp.stores.redis_coordination import RedisCoordination
from ncp.stores.retrieval import (
    PG_CHUNK_COLUMNS,
    DEFAULT_RETRIEVAL_POLICY,
    RetrievalPolicy,
    apply_diversity_limit,
    blend_trust,
    build_lexical_candidates,
    normalize_result_limit,
    parse_pgvector_text,
    score_trust_recency_candidate,
    score_vector_distance,
    similarity_from_cosine_distance,
)
from ncp.tokens import estimate_tokens
from ncp.stores import overview_sql, task_sql
from ncp.stores.overview_facts import INBOX_MIN_CONFIDENCE, inbox_counts, live_whispers, newest_results, whisper_activity
from ncp.types import CalibrationReport, ChunkEdge, ConsolidationReport, ConsciousBlock, DecisionRecord, ImprovementAttempt, ImprovementProblem, NCPResponse, OutcomeRecord, OutcomeStats, SubconsciousChunk, TaskOpResult, TaskRecord, TaskStatus, TASK_TERMINAL_STATUSES, TurnRecord, Whisper

logger = logging.getLogger("ncp")

_IN_BATCH = 500  # ids per IN (...) query
_DROP_TURN_SOURCES = "DELETE FROM {schema}.{prefix}turn_chunks WHERE turn_id = %s AND relation LIKE 'source:%%'"
_FORGET_BATCH = 200  # forget's per-table queries bind each id up to twice


def calibration_lock_key(schema: str, table_prefix: str) -> int:
    """Signed 64-bit pg advisory-lock key for calibration on one schema/prefix."""
    digest = hashlib.sha256(f"{schema}.{table_prefix}calibrate".encode()).digest()
    return struct.unpack(">q", digest[:8])[0]


def consolidation_lock_key(schema: str, table_prefix: str) -> int:
    """Signed 64-bit pg advisory-lock key for consolidation on one schema/prefix."""
    digest = hashlib.sha256(f"{schema}.{table_prefix}consolidate".encode()).digest()
    return struct.unpack(">q", digest[:8])[0]


# An opened store runs what is missing of this, see pgvector_schema.py. The lock comes first: CREATE ... IF NOT
# EXISTS races in the catalog, and two openers that ALTER the same tables deadlock. Schema names are not quoted,
# so their case makes no difference to PostgreSQL.
PGVECTOR_SCHEMA_TEMPLATE = """
SELECT pg_advisory_xact_lock(hashtextextended(lower('ncp.schema:{schema}'), 0));
CREATE EXTENSION IF NOT EXISTS vector;
CREATE SCHEMA IF NOT EXISTS {schema};

CREATE TABLE IF NOT EXISTS {schema}.{prefix}chunks (
    chunk_id TEXT PRIMARY KEY,
    pipeline_id TEXT,
    scope TEXT DEFAULT 'pipeline',
    zone TEXT DEFAULT 'working',
    layer TEXT NOT NULL,
    chunk_type TEXT DEFAULT 'prose',
    content TEXT NOT NULL,
    src TEXT NOT NULL,
    written_by TEXT DEFAULT 'system',
    caused_by TEXT,
    conscious_hash TEXT,
    evidence_id TEXT,
    version INTEGER DEFAULT 1,
    supersedes TEXT,
    source_refs JSONB DEFAULT '[]'::jsonb,
    schema_version INTEGER DEFAULT 1,
    created_at DOUBLE PRECISION NOT NULL,
    base_trust DOUBLE PRECISION DEFAULT 0.7,
    generation INTEGER DEFAULT 0,
    result_confidence DOUBLE PRECISION,
    result_attempts INTEGER,
    conditions JSONB DEFAULT '[]'::jsonb,
    valid_while TEXT,
    expiry DOUBLE PRECISION,
    owner TEXT,
    meta JSONB DEFAULT '{{}}'::jsonb,
    embedding vector(1536),
    retrieval_count INTEGER DEFAULT 0,
    last_retrieved_at DOUBLE PRECISION,
    written_at_drift DOUBLE PRECISION DEFAULT 0.0,
    dissent_count INTEGER DEFAULT 0,
    verified BOOLEAN DEFAULT FALSE,
    valid_from DOUBLE PRECISION,
    valid_to DOUBLE PRECISION,
    superseded_by TEXT
);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}tombstones (
    chunk_id TEXT PRIMARY KEY,
    forward_ref TEXT,
    tombstoned_at DOUBLE PRECISION NOT NULL,
    expires_at DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}whispers (
    whisper_id TEXT PRIMARY KEY,
    pipeline_id TEXT,
    from_agent TEXT NOT NULL,
    target TEXT NOT NULL,
    whisper_type TEXT NOT NULL,
    payload TEXT NOT NULL,
    confidence DOUBLE PRECISION NOT NULL,
    ref TEXT,
    dissent_target TEXT,
    verified BOOLEAN DEFAULT FALSE,
    created_at DOUBLE PRECISION NOT NULL,
    expires_at DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}turn_records (
    turn_id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL,
    pipeline_id TEXT,
    task TEXT NOT NULL,
    slot TEXT NOT NULL,
    result TEXT NOT NULL,
    result_full TEXT NOT NULL,
    created_at DOUBLE PRECISION NOT NULL,
    expires_at DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}conscious_log (
    log_id BIGSERIAL PRIMARY KEY,
    agent_id TEXT NOT NULL,
    pipeline_id TEXT,
    snapshot_hash TEXT NOT NULL,
    snapshot_json JSONB NOT NULL,
    logged_at DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}cost_log (
    turn_id TEXT PRIMARY KEY,
    pipeline_id TEXT,
    agent_id TEXT NOT NULL,
    model TEXT NOT NULL,
    input_tokens INTEGER NOT NULL,
    output_tokens INTEGER NOT NULL,
    cache_read_tokens INTEGER DEFAULT 0,
    cost_usd DOUBLE PRECISION NOT NULL,
    latency_ms INTEGER,
    logged_at DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS {prefix}idx_chunks_pipeline
    ON {schema}.{prefix}chunks(pipeline_id, scope, zone);
CREATE INDEX IF NOT EXISTS {prefix}idx_chunks_layer
    ON {schema}.{prefix}chunks(layer);
CREATE INDEX IF NOT EXISTS {prefix}idx_chunks_created
    ON {schema}.{prefix}chunks(created_at);

CREATE INDEX IF NOT EXISTS {prefix}idx_chunks_caused_by
    ON {schema}.{prefix}chunks(caused_by) WHERE caused_by IS NOT NULL;
CREATE INDEX IF NOT EXISTS {prefix}idx_chunks_embedding
    ON {schema}.{prefix}chunks
    USING ivfflat (embedding vector_cosine_ops)
    WITH (lists = 100);
CREATE INDEX IF NOT EXISTS {prefix}idx_whispers_target
    ON {schema}.{prefix}whispers(target, expires_at);
CREATE INDEX IF NOT EXISTS {prefix}idx_whispers_pipeline
    ON {schema}.{prefix}whispers(pipeline_id, expires_at);
CREATE INDEX IF NOT EXISTS {prefix}idx_turns_agent
    ON {schema}.{prefix}turn_records(agent_id, pipeline_id);
CREATE INDEX IF NOT EXISTS {prefix}idx_conscious_agent
    ON {schema}.{prefix}conscious_log(agent_id, logged_at);
CREATE INDEX IF NOT EXISTS {prefix}idx_cost_pipeline
    ON {schema}.{prefix}cost_log(pipeline_id, logged_at);
CREATE INDEX IF NOT EXISTS {prefix}idx_chunks_expiry
    ON {schema}.{prefix}chunks(expiry)
    WHERE expiry IS NOT NULL;
CREATE INDEX IF NOT EXISTS {prefix}idx_turns_expires
    ON {schema}.{prefix}turn_records(expires_at);
CREATE INDEX IF NOT EXISTS {prefix}idx_tombstones_expires
    ON {schema}.{prefix}tombstones(expires_at);
CREATE INDEX IF NOT EXISTS {prefix}idx_whispers_expires
    ON {schema}.{prefix}whispers(expires_at);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}embedding_cost_log (
    id BIGSERIAL PRIMARY KEY,
    pipeline_id TEXT,
    op TEXT NOT NULL,
    char_count INTEGER NOT NULL,
    estimated_tokens INTEGER NOT NULL,
    logged_at DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS {prefix}idx_embedding_cost_pipeline
    ON {schema}.{prefix}embedding_cost_log(pipeline_id, logged_at);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}drift_history (
    session_id TEXT NOT NULL,
    turn INTEGER NOT NULL,
    drift_score DOUBLE PRECISION NOT NULL,
    ts DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS {prefix}idx_drift_session
    ON {schema}.{prefix}drift_history(session_id, turn);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}identities (
    identity_id TEXT PRIMARY KEY,
    public_key TEXT NOT NULL,
    alg TEXT NOT NULL DEFAULT 'ed25519',
    label TEXT,
    created_at DOUBLE PRECISION NOT NULL,
    revoked_at DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}reputation (
    identity_id TEXT PRIMARY KEY,
    alpha DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    beta DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    obs_count INTEGER NOT NULL DEFAULT 0,
    last_updated DOUBLE PRECISION NOT NULL DEFAULT 0.0
);

CREATE INDEX IF NOT EXISTS {prefix}idx_reputation_updated
    ON {schema}.{prefix}reputation(last_updated);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}outcomes (
    outcome_id TEXT PRIMARY KEY,
    turn_id TEXT,
    chunk_ids TEXT NOT NULL DEFAULT '[]',
    success INTEGER NOT NULL,
    weight DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    note TEXT,
    created_at DOUBLE PRECISION NOT NULL,
    consumed INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}outcome_applications (
    outcome_id TEXT NOT NULL,
    chunk_id TEXT NOT NULL,
    applied_at DOUBLE PRECISION NOT NULL,
    applied_step DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    PRIMARY KEY (outcome_id, chunk_id)
);

ALTER TABLE {schema}.{prefix}outcome_applications
    ADD COLUMN IF NOT EXISTS applied_step DOUBLE PRECISION NOT NULL DEFAULT 1.0;

ALTER TABLE {schema}.{prefix}cost_log
    ADD COLUMN IF NOT EXISTS cost_source TEXT NOT NULL DEFAULT 'measured';

ALTER TABLE {schema}.{prefix}whispers
    ADD COLUMN IF NOT EXISTS in_reply_to TEXT;
ALTER TABLE {schema}.{prefix}whispers
    ADD COLUMN IF NOT EXISTS thread_id TEXT;
ALTER TABLE {schema}.{prefix}whispers
    ADD COLUMN IF NOT EXISTS task_id TEXT;

CREATE INDEX IF NOT EXISTS {prefix}idx_outcomes_consumed
    ON {schema}.{prefix}outcomes (consumed);
CREATE INDEX IF NOT EXISTS {prefix}idx_chunks_superseded_by
    ON {schema}.{prefix}chunks (superseded_by)
    WHERE superseded_by IS NOT NULL;
CREATE INDEX IF NOT EXISTS {prefix}idx_whispers_thread
    ON {schema}.{prefix}whispers (pipeline_id, thread_id);
CREATE INDEX IF NOT EXISTS {prefix}idx_whispers_task
    ON {schema}.{prefix}whispers (pipeline_id, task_id);
CREATE INDEX IF NOT EXISTS {prefix}idx_conscious_pipeline_agent
    ON {schema}.{prefix}conscious_log (pipeline_id, agent_id, logged_at);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}chunk_aliases (
    alias_id TEXT PRIMARY KEY,
    target_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    pipeline_id TEXT,
    created_at DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}memo_entries (
    signature TEXT PRIMARY KEY,
    task TEXT NOT NULL,
    result_summary TEXT,
    chunk_ids TEXT NOT NULL DEFAULT '[]',
    outcome DOUBLE PRECISION DEFAULT 0.0,
    verified INTEGER DEFAULT 0,
    created_at DOUBLE PRECISION NOT NULL,
    last_hit_at DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    hit_count INTEGER NOT NULL DEFAULT 0,
    output_tokens_est INTEGER NOT NULL DEFAULT 0
);

ALTER TABLE {schema}.{prefix}memo_entries
    ADD COLUMN IF NOT EXISTS output_tokens_est INTEGER NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS {schema}.{prefix}memo_stats (
    stat_key TEXT PRIMARY KEY,
    stat_value BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}chunk_edges (
    edge_id TEXT PRIMARY KEY,
    src_chunk_id TEXT NOT NULL,
    dst_chunk_id TEXT NOT NULL,
    edge_type TEXT NOT NULL,
    weight DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    created_at DOUBLE PRECISION NOT NULL,
    created_by TEXT,
    UNIQUE (src_chunk_id, dst_chunk_id, edge_type)
);

CREATE INDEX IF NOT EXISTS {prefix}idx_chunk_edges_src
    ON {schema}.{prefix}chunk_edges(src_chunk_id);
CREATE INDEX IF NOT EXISTS {prefix}idx_chunk_edges_dst
    ON {schema}.{prefix}chunk_edges(dst_chunk_id);

-- CAP-T5 (dissent integrity): per-(chunk_id, identity_id) dedup so one
-- identity can't call ncp_emit_whisper(type=dissent) against the same chunk
-- unlimited times to inflate its dissent_count.
CREATE TABLE IF NOT EXISTS {schema}.{prefix}dissent_log (
    chunk_id TEXT NOT NULL,
    identity_id TEXT NOT NULL,
    created_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (chunk_id, identity_id)
);

-- Turn-to-chunk associations for turn-based outcomes. Mirrors migration 015.
CREATE TABLE IF NOT EXISTS {schema}.{prefix}turn_chunks (
    turn_id TEXT NOT NULL,
    chunk_id TEXT NOT NULL,
    relation TEXT NOT NULL,
    created_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (turn_id, chunk_id, relation)
);

-- Typed decision contract (spec 4h). Mirrors migration 014 so a fresh
-- install and a migrated install converge on the same shape.
CREATE TABLE IF NOT EXISTS {schema}.{prefix}decisions (
    decision_id TEXT PRIMARY KEY,
    schema_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL DEFAULT 1,
    slot TEXT NOT NULL,
    pipeline_id TEXT,
    agent_id TEXT,
    options TEXT NOT NULL DEFAULT '[]',
    choice TEXT NOT NULL DEFAULT 'null',
    probs TEXT NOT NULL DEFAULT '{{}}',
    -- DOUBLE PRECISION, not REAL: Postgres REAL is float4 (~7 digits), which
    -- loses tens of seconds off a unix timestamp. See migration 014.
    confidence DOUBLE PRECISION NOT NULL,
    confidence_source TEXT NOT NULL DEFAULT 'self_reported',
    backend TEXT NOT NULL DEFAULT 'unknown',
    state_hash TEXT NOT NULL DEFAULT '',
    chunk_ids TEXT NOT NULL DEFAULT '[]',
    turn_id TEXT,
    outcome_id TEXT,
    rationale TEXT,
    created_at DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS {prefix}decisions_schema_slot_idx
    ON {schema}.{prefix}decisions (schema_id, slot, created_at DESC);
CREATE INDEX IF NOT EXISTS {prefix}decisions_state_hash_idx
    ON {schema}.{prefix}decisions (state_hash);
CREATE INDEX IF NOT EXISTS {prefix}decisions_pipeline_idx
    ON {schema}.{prefix}decisions (pipeline_id, created_at DESC);

-- Task ledger (coordination primitives C). Mirrors migration 018 so a fresh
-- install and a migrated install converge on the same shape.
CREATE TABLE IF NOT EXISTS {schema}.{prefix}tasks (
    task_id TEXT PRIMARY KEY,
    pipeline_id TEXT NOT NULL,
    slot TEXT NOT NULL,
    title TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open',
    created_by TEXT NOT NULL,
    owner TEXT,
    lease_token TEXT,
    lease_expires_at DOUBLE PRECISION,
    heartbeat_at DOUBLE PRECISION,
    attempt INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    dedupe_key TEXT,
    parent_task_id TEXT,
    origin_whisper_id TEXT,
    checkpoint_chunk_id TEXT,
    result_chunk_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    result_turn_id TEXT,
    error TEXT,
    version INTEGER NOT NULL DEFAULT 0,
    created_at DOUBLE PRECISION NOT NULL,
    updated_at DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS {prefix}tasks_pipeline_status_idx
    ON {schema}.{prefix}tasks (pipeline_id, status, created_at);
CREATE INDEX IF NOT EXISTS {prefix}tasks_owner_status_idx
    ON {schema}.{prefix}tasks (owner, status);
CREATE UNIQUE INDEX IF NOT EXISTS {prefix}tasks_dedupe_idx
    ON {schema}.{prefix}tasks (pipeline_id, dedupe_key)
    WHERE dedupe_key IS NOT NULL;

-- v1.9.7 self-improvement. Mirrors migration 020 so a fresh install and a
-- migrated install converge on the same shape.
ALTER TABLE {schema}.{prefix}outcomes ADD COLUMN IF NOT EXISTS pipeline_id TEXT;
ALTER TABLE {schema}.{prefix}outcomes ADD COLUMN IF NOT EXISTS task TEXT;
ALTER TABLE {schema}.{prefix}outcomes ADD COLUMN IF NOT EXISTS slot TEXT;
ALTER TABLE {schema}.{prefix}outcomes ADD COLUMN IF NOT EXISTS model TEXT;
ALTER TABLE {schema}.{prefix}outcomes ADD COLUMN IF NOT EXISTS benchmark TEXT;
ALTER TABLE {schema}.{prefix}outcomes ADD COLUMN IF NOT EXISTS split TEXT;
ALTER TABLE {schema}.{prefix}outcomes ADD COLUMN IF NOT EXISTS eval_source TEXT NOT NULL DEFAULT 'self_report';
ALTER TABLE {schema}.{prefix}outcomes ADD COLUMN IF NOT EXISTS output_tokens INTEGER;
ALTER TABLE {schema}.{prefix}outcomes ADD COLUMN IF NOT EXISTS input_tokens INTEGER;
ALTER TABLE {schema}.{prefix}outcomes ADD COLUMN IF NOT EXISTS turns INTEGER;

CREATE INDEX IF NOT EXISTS {prefix}idx_outcomes_task_slot
    ON {schema}.{prefix}outcomes (task, slot);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}improvement_problems (
    problem_id TEXT PRIMARY KEY,
    pipeline_id TEXT,
    scope TEXT NOT NULL,
    name TEXT NOT NULL,
    opened_at DOUBLE PRECISION NOT NULL,
    alias_of TEXT
);
CREATE INDEX IF NOT EXISTS {prefix}idx_improvement_problems_scope
    ON {schema}.{prefix}improvement_problems (pipeline_id, scope);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}improvement_attempts (
    attempt_id TEXT PRIMARY KEY,
    problem_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'proposed',
    accepted INTEGER NOT NULL DEFAULT 0,
    what TEXT NOT NULL,
    rationale TEXT,
    files JSONB NOT NULL DEFAULT '[]'::jsonb,
    candidate_chunk_id TEXT,
    predicted JSONB NOT NULL DEFAULT '[]'::jsonb,
    fixed JSONB NOT NULL DEFAULT '[]'::jsonb,
    missed JSONB NOT NULL DEFAULT '[]'::jsonb,
    passed DOUBLE PRECISION,
    total DOUBLE PRECISION,
    mean_output_tokens DOUBLE PRECISION,
    anchor_rate DOUBLE PRECISION,
    anchor_output_tokens DOUBLE PRECISION,
    model TEXT,
    benchmark TEXT,
    note TEXT,
    created_at DOUBLE PRECISION NOT NULL,
    resolved_at DOUBLE PRECISION
);
CREATE INDEX IF NOT EXISTS {prefix}idx_improvement_attempts_problem
    ON {schema}.{prefix}improvement_attempts (problem_id);
CREATE INDEX IF NOT EXISTS {prefix}idx_improvement_attempts_candidate
    ON {schema}.{prefix}improvement_attempts (candidate_chunk_id);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}sidecar_witness (
    project TEXT PRIMARY KEY,
    record TEXT NOT NULL
);
""" + POLICY_SCHEMA


def _default_pgvector_connect(dsn: str) -> Any:
    try:
        import psycopg
    except ModuleNotFoundError as exc:  # pragma: no cover - depends on optional extra
        raise NCPStoreUnavailableError(
            "pgvector support requires psycopg. Install it with: pip install 'neural-context-protocol[pgvector]'"
        ) from exc
    return psycopg.connect(dsn)


def _validate_identifier(value: str, *, field: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field} cannot be empty")
    allowed = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_")
    if any(char not in allowed for char in cleaned):
        raise ValueError(f"{field} must contain only letters, digits, and underscores")
    if cleaned[0].isdigit():
        raise ValueError(f"{field} cannot start with a digit")
    return cleaned


def _close_pool(pool: Any) -> None:
    try:
        pool.close()
    except Exception:
        pass


def tombstones_statement(ids: Sequence[str], project: str | None) -> tuple[str, tuple[str, ...]]:
    """Rows of ``(kind, value)``: which of ``ids`` are tombstoned, and the sidecar witness record of ``project``.

    In one statement, because each one costs a round trip.
    """
    statement = (
        "SELECT 'tombstone' AS kind, chunk_id AS value FROM {schema}.{prefix}tombstones"
        f" WHERE chunk_id IN ({','.join(['%s'] * len(ids))})"
    )
    if project is None:
        return statement, tuple(ids)
    witness = "SELECT 'witness', record FROM {schema}.{prefix}sidecar_witness WHERE project = %s"
    return f"{statement} UNION ALL {witness}", (*ids, project)


class PgvectorStore(BaseStore):
    """Postgres/pgvector-backed durable store for the 0.2.0 rollout."""

    def __init__(
        self,
        dsn: str,
        *,
        schema: str = "ncp",
        table_prefix: str = "ncp_",
        connect_factory: Callable[[str], Any] | None = None,
        min_pool_connections: int = 2,
        max_pool_connections: int = 10,
        redis_url: str | None = None,
        redis_stream: str = "ncp:whispers",
        coordination: RedisCoordination | None = None,
        max_working_chunks: int | None = None,
        gc_threshold: int | None = None,
        max_working_chunks_per_pipeline: int = 0,
        ivfflat_probes: int = 10,
        retrieval_policy: RetrievalPolicy | None = None,
        config: NCPConfig | None = None,
        embedding_adapter: object | None = None,
    ) -> None:
        self.dsn = dsn
        self.schema = _validate_identifier(schema, field="schema")
        self.table_prefix = _validate_identifier(table_prefix, field="table_prefix")
        if connect_factory is not None:
            self._connect_factory = connect_factory
            self._pool: Any = None
        else:
            try:
                from psycopg_pool import ConnectionPool as _ConnectionPool  # type: ignore[import]
                pool = _ConnectionPool(
                    conninfo=dsn,
                    min_size=min_pool_connections,
                    max_size=max_pool_connections,
                    open=True,
                )
                self._pool = pool
                # Bind the pool, not ``self``: a closure over ``self`` makes a
                # reference cycle and keeps the pool alive until a cyclic GC.
                self._connect_factory = lambda _dsn: pool.getconn()
                # Close the pool when the store is collected or at interpreter
                # exit. ``atexit.register(self.close)`` pinned every store (and
                # its connections) for the life of the process.
                self._pool_finalizer = weakref.finalize(self, _close_pool, pool)
            except ImportError:  # pragma: no cover - psycopg_pool not installed
                self._pool = None
                self._connect_factory = _default_pgvector_connect
        self.coordination = coordination or (
            RedisCoordination(redis_url, stream=redis_stream) if redis_url else None
        )
        # Explicit arguments win; otherwise [pipeline] config, else 500/400.
        self.max_working_chunks, self.gc_threshold = resolve_gc_limits(
            max_working_chunks, gc_threshold, config
        )
        self.max_working_chunks_per_pipeline = max_working_chunks_per_pipeline
        self.retention_evictions = 0
        # CAP-C7/WI-P2: see SQLiteStore.last_write_inferred_edge_count.
        self.last_write_inferred_edge_count = 0
        self._ivfflat_probes = ivfflat_probes

        from ncp.stores.rerank import Reranker
        from ncp.config import load_config
        try:
            cfg = config or load_config()
            self.config = cfg
            self.reranker = Reranker(cfg)
            self.retrieval_policy = retrieval_policy or RetrievalPolicy(
                generation_penalty_base=cfg.retrieval_generation_penalty_base
            )
            self.reputation_gain = cfg.reputation_gain
            self.reputation_forget = cfg.reputation_forget
            self.reputation_confidence_k = cfg.reputation_confidence_k
        except Exception:
            self.config = None
            self.retrieval_policy = retrieval_policy or DEFAULT_RETRIEVAL_POLICY
            self.reputation_gain = 4.0
            self.reputation_forget = 0.99
            self.reputation_confidence_k = 20

            class DummyConfig:
                rerank_enabled = False
                rerank_provider = "local"
                rerank_model = None
                values: dict = {}
            self.reranker = Reranker(DummyConfig())  # type: ignore[arg-type]

        self._embedding_adapter = embedding_adapter
        # WI: running estimate of tokens fed into `_embedding_adapter.embed()`
        # calls made by this store instance (write-time + query-time). Zero
        # when no embedding adapter is configured. In-memory only, not
        # persisted -- consumed by benchmarks/costs accounting.
        self._embedding_calls_tokens_est: int = 0
        self._retrieval_fallback_count: int = 0
        try:
            self._init_db()
        except BaseException:
            self.close()  # nobody gets this store, so nobody else can close its pool
            raise

    def embedding_tokens_estimate(self) -> int:
        """Running estimate of tokens passed to `embedding_adapter.embed()`
        across this store instance's lifetime (write-time + query-time).
        Zero when no embedding adapter is configured."""
        return self._embedding_calls_tokens_est

    def retrieval_fallback_count(self) -> int:
        """Running count of `query()` calls where hybrid found zero candidates
        and `fallback_to_trust_recency=True` returned trust/recency-only results."""
        return self._retrieval_fallback_count

    @contextmanager
    def _connect(self) -> Iterator[Any]:
        connection = self._connect_with_retry()
        try:
            yield connection
            connection.commit()
        except Exception as exc:  # pragma: no cover - depends on runtime driver
            try:
                connection.rollback()
            except Exception:
                pass
            if isinstance(
                exc,
                (
                    AssertionError,
                    AttributeError,
                    KeyError,
                    LookupError,
                    RuntimeError,
                    TypeError,
                    ValueError,
                ),
            ):
                raise
            raise NCPStoreUnavailableError(
                f"pgvector store operation failed at {self.dsn}: {exc}"
            ) from exc
        finally:
            if self._pool is not None:
                try:
                    self._pool.putconn(connection)
                except Exception:
                    try:
                        connection.close()
                    except Exception:
                        pass
            else:
                try:
                    connection.close()
                except Exception:
                    pass

    def close(self) -> None:
        """Close all pooled connections. Call when the store is no longer needed."""
        if self._pool is not None:
            finalizer = getattr(self, "_pool_finalizer", None)
            if finalizer is not None:
                finalizer()  # runs _close_pool once and detaches
            else:
                _close_pool(self._pool)
            self._pool = None

    def _connect_with_retry(self, *, attempts: int = 2, delay_seconds: float = 0.1) -> Any:
        last_exc: Exception | None = None
        for attempt in range(attempts):
            try:
                return self._connect_factory(self.dsn)
            except NCPStoreUnavailableError:
                raise
            except Exception as exc:
                last_exc = exc
                if attempt < attempts - 1:
                    time.sleep(delay_seconds)
        raise NCPStoreUnavailableError(
            f"pgvector store unavailable at {self.dsn} after {attempts} attempts: {last_exc}"
        ) from last_exc

    def _init_db(self) -> None:
        setup = SchemaSetup(PGVECTOR_SCHEMA_TEMPLATE, self.schema, self.table_prefix)
        while not setup.done:
            try:
                with self._connect() as connection:
                    cursor = connection.cursor()
                    try:
                        if getattr(connection, "autocommit", False) is True:  # a caller's connection
                            cursor.execute("BEGIN")
                        steps = setup.transaction()
                        step = next_step(steps)
                        while step is not None:
                            cursor.execute(*step)
                            step = next_step(steps, cursor.fetchall() if len(step) > 1 else None)
                    finally:
                        self._close_cursor(cursor)
                setup.committed()
            except Exception as exc:
                time.sleep(setup.pause(exc))

    def _try_embed(self, text: str, *, pipeline_id: str | None, op: str) -> list[float] | None:
        """Best-effort embed for opportunistic (non-explicit-vector) call sites.

        `LocalEmbeddingAdapter` defers its heavy `TextEmbedding(...)` model
        construction to its first `embed()` call, so a network/model-download
        failure that used to surface at `create_store()` time can now surface
        here instead, on this store's first real write or query. Since these
        call sites treat embedding as an optional enhancement (unlike an
        explicit `retrieval_mode="vector"` request, which must still raise),
        a failure here is caught, logged once, and this store's embedding
        adapter is disabled for the rest of its lifetime -- so it falls back
        to lexical-only retrieval instead of retrying the same failing
        network call on every subsequent write/query.
        """
        adapter = self._embedding_adapter
        assert adapter is not None
        try:
            self._embedding_calls_tokens_est += estimate_tokens(text)
            vector = adapter.embed(text)
        except Exception as exc:
            logger.warning(
                "Embedding %s call failed (%s: %s); disabling embeddings for this "
                "store instance and falling back to lexical-only retrieval for its "
                "remaining lifetime.",
                op,
                type(exc).__name__,
                exc,
            )
            self._embedding_adapter = None
            return None
        self.log_embedding_cost(pipeline_id=pipeline_id, op=op, text=text)
        return vector

    def write(self, chunk: SubconsciousChunk, *, allow_duplicate: bool = False) -> bool:
        self.last_write_inferred_edge_count = 0
        chunk = self._validate_chunk_for_write(chunk)
        if self._embedding_adapter is not None and chunk.embedding is None:
            embedding = self._try_embed(chunk.content, pipeline_id=chunk.pipeline_id, op="write")
            if embedding is not None:
                chunk = chunk.model_copy(update={"embedding": embedding})
        if chunk.embedding is not None and len(chunk.embedding) != 1536:
            raise ValueError(f"embedding must have 1536 dimensions, got {len(chunk.embedding)}")
        with self._connect() as connection:
            self._soft_gc(connection)
            if self._is_forgotten(connection, chunk.chunk_id) or self._is_merged_away(
                connection, chunk.chunk_id
            ):
                return False
            self._assert_src_immutable(connection, chunk)
            if not allow_duplicate and self._is_duplicate(connection, chunk):
                return False
            backfilled_edges = backfill_edges_for_chunk(chunk)
            chunk = self._assert_edge_targets_owned(connection, chunk, backfilled_edges)
            cursor = connection.cursor()
            try:
                embedding_val = (
                    "[" + ",".join(str(f) for f in chunk.embedding) + "]"
                    if chunk.embedding is not None
                    else None
                )
                cursor.execute(
                    self._sql(
                        """
                        INSERT INTO {schema}.{prefix}chunks (
                            chunk_id, pipeline_id, scope, zone, layer, chunk_type, content, src,
                            written_by, caused_by, conscious_hash, evidence_id, version, supersedes,
                            source_refs, schema_version, created_at, base_trust, generation,
                            result_confidence, result_attempts, conditions, valid_while, expiry, owner, meta,
                            embedding, written_at_drift, verified, valid_from, valid_to, superseded_by
                        ) VALUES (
                            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                        )
                        ON CONFLICT (chunk_id) DO UPDATE SET
                            pipeline_id = EXCLUDED.pipeline_id,
                            scope = EXCLUDED.scope,
                            zone = EXCLUDED.zone,
                            layer = EXCLUDED.layer,
                            chunk_type = EXCLUDED.chunk_type,
                            content = EXCLUDED.content,
                            src = EXCLUDED.src,
                            written_by = EXCLUDED.written_by,
                            caused_by = EXCLUDED.caused_by,
                            conscious_hash = EXCLUDED.conscious_hash,
                            evidence_id = EXCLUDED.evidence_id,
                            version = EXCLUDED.version,
                            supersedes = EXCLUDED.supersedes,
                            source_refs = EXCLUDED.source_refs,
                            schema_version = EXCLUDED.schema_version,
                            created_at = EXCLUDED.created_at,
                            base_trust = EXCLUDED.base_trust,
                            generation = EXCLUDED.generation,
                            result_confidence = EXCLUDED.result_confidence,
                            result_attempts = EXCLUDED.result_attempts,
                            conditions = EXCLUDED.conditions,
                            valid_while = EXCLUDED.valid_while,
                            expiry = EXCLUDED.expiry,
                            owner = EXCLUDED.owner,
                            meta = EXCLUDED.meta,
                            embedding = EXCLUDED.embedding,
                            written_at_drift = EXCLUDED.written_at_drift,
                            verified = EXCLUDED.verified,
                            valid_from = EXCLUDED.valid_from
                        WHERE {prefix}chunks.src IS NOT DISTINCT FROM EXCLUDED.src
                            AND {prefix}chunks.written_by IS NOT DISTINCT FROM EXCLUDED.written_by
                            AND {prefix}chunks.pipeline_id IS NOT DISTINCT FROM EXCLUDED.pipeline_id
                        """
                    ),
                    (
                        chunk.chunk_id,
                        chunk.pipeline_id,
                        chunk.scope,
                        chunk.zone,
                        chunk.layer,
                        chunk.chunk_type,
                        chunk.content,
                        chunk.src,
                        chunk.written_by,
                        chunk.caused_by,
                        chunk.conscious_hash,
                        chunk.evidence_id,
                        1,
                        chunk.supersedes,
                        json.dumps(chunk.source_refs),
                        chunk.schema_version,
                        time.time(),
                        chunk.base_trust,
                        chunk.generation,
                        chunk.result_confidence,
                        chunk.result_attempts,
                        json.dumps(chunk.conditions),
                        chunk.valid_while,
                        chunk.expiry,
                        chunk.owner,
                        json.dumps({"raw_ref": chunk.raw_ref} if chunk.raw_ref else {}),
                        embedding_val,
                        chunk.written_at_drift,
                        bool(chunk.verified),
                        chunk.valid_from,
                        chunk.valid_to,
                        chunk.superseded_by,
                    ),
                )
                affected_rows = getattr(cursor, "rowcount", None)
            finally:
                self._close_cursor(cursor)
            if isinstance(affected_rows, int) and affected_rows == 0:
                raise ValueError(
                    f"chunk ownership changed concurrently for chunk_id={chunk.chunk_id}"
                )
            if backfilled_edges:
                allowed = self._filter_edges_by_pipeline_ownership(connection, backfilled_edges)
                if allowed:
                    self._upsert_chunk_edges_rows(connection, allowed)
            self._clamp_forward_derivation_children(connection, chunk.chunk_id)
            if self.config is not None and self.config.infer_edges:
                inferred_edges = infer_edges_for_chunk(
                    chunk,
                    self._edge_inference_candidates(
                        connection, chunk, limit=self.config.infer_scan_limit
                    ),
                    threshold=self.config.infer_similarity_threshold,
                    max_edges=self.config.infer_max_edges,
                    existing_dst_ids=self._existing_refines_dst_ids(connection, chunk.chunk_id),
                )
                if inferred_edges:
                    self._upsert_chunk_edges_rows(connection, inferred_edges)
                self.last_write_inferred_edge_count = len(inferred_edges)
            self._hard_gc(connection, pipeline_id=chunk.pipeline_id)
            if self.max_working_chunks_per_pipeline > 0 and chunk.zone == "working":
                self._enforce_retention(connection, pipeline_id=chunk.pipeline_id)
            return True

    def _edge_inference_candidates(
        self, connection: Any, chunk: SubconsciousChunk, *, limit: int
    ) -> list[SubconsciousChunk]:
        """Bounded, most-recent-first scan of same-pipeline chunks (CAP-C7/WI-P2).

        Exclusion (self, raw backups, empty content, existing edges) is owned
        by ``infer_edges_for_chunk`` -- this only bounds the scan so inference
        never issues an unbounded table read.
        """
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql(
                    """
                    SELECT * FROM {schema}.{prefix}chunks
                    WHERE COALESCE(pipeline_id, '') = COALESCE(%s, '')
                    ORDER BY created_at DESC
                    LIMIT %s
                    """
                ),
                (chunk.pipeline_id, max(0, int(limit))),
            )
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        return [self._row_to_chunk(row) for row in rows]

    def _existing_refines_dst_ids(self, connection: Any, src_chunk_id: str) -> set[str]:
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql(
                    "SELECT dst_chunk_id FROM {schema}.{prefix}chunk_edges"
                    " WHERE src_chunk_id = %s AND edge_type = 'refines'"
                ),
                (src_chunk_id,),
            )
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        return {str(row["dst_chunk_id"]) for row in rows}

    def query(
        self,
        text: str,
        *,
        k: int = 4,
        min_score: float = 0.01,
        layer: str | None = None,
        pipeline_id: str | None = None,
        scope: str | None = None,
        zone: str = "working",
        retrieval_mode: str = "hybrid",
        embedding: list[float] | None = None,
        diversity_limit: int = 2,
        fallback_to_trust_recency: bool = False,
        as_of: float | None = None,
        allow_embedding: bool = True,
        access_filter: Any | None = None,
    ) -> list[SubconsciousChunk]:
        _VALID_RETRIEVAL_MODES = ("hybrid", "trust_recency", "vector")
        if retrieval_mode not in _VALID_RETRIEVAL_MODES:
            raise ValueError(
                f"Unknown retrieval_mode {retrieval_mode!r}; expected one of {_VALID_RETRIEVAL_MODES}"
            )

        if retrieval_mode == "vector" and embedding is None and not allow_embedding:
            raise ValueError("vector retrieval requires an embedding when allow_embedding=False")
        if retrieval_mode == "vector":
            return self._query_vector(
                text=text, embedding=embedding, k=k, min_score=min_score,
                layer=layer, pipeline_id=pipeline_id, scope=scope, zone=zone,
                diversity_limit=diversity_limit, as_of=as_of,
                access_filter=access_filter,
            )
        if allow_embedding and embedding is None and self._embedding_adapter is not None:
            embedding = self._try_embed(text, pipeline_id=pipeline_id, op="query")
        if embedding is not None and len(embedding) != 1536:
            raise ValueError(f"embedding must have 1536 dimensions, got {len(embedding)}")

        with self._connect() as connection:
            rows = self._load_query_rows(
                connection,
                layer=layer,
                pipeline_id=pipeline_id,
                scope=scope,
                zone=zone,
                as_of=as_of,
                access_filter=access_filter,
                with_embedding=False,
                distance_to=embedding if retrieval_mode == "hybrid" else None,
            )
        if not rows:
            return []

        policy = self.retrieval_policy
        now = time.time()
        candidates: list[SubconsciousChunk] = []

        # CAP-T4: reputation-weighted retrieval blending
        blended_trust: dict[str, float] | None = None
        if self.config is not None and self.config.reputation_weight > 0.0:
            authors = {str(r["written_by"]) for r in rows}
            with self._connect() as connection:
                rep_data = self._load_reputation(connection, authors)
            rw = self.config.reputation_weight
            blended_trust = {
                str(row["chunk_id"]): blend_trust(
                    float(row["base_trust"]),
                    rep_data.get(str(row["written_by"])),
                    rw,
                )
                for row in rows
            }

        def _bt(row: dict) -> float:
            if blended_trust is not None:
                return blended_trust.get(str(row["chunk_id"]), float(row["base_trust"]))
            return float(row["base_trust"])

        if retrieval_mode == "trust_recency":
            for row in rows:
                score = score_trust_recency_candidate(
                    policy,
                    created_at=float(row["created_at"]),
                    now=now,
                    base_trust=_bt(row),
                    generation=int(row["generation"]),
                    written_at_drift=float(row["written_at_drift"]) if row.get("written_at_drift") is not None else 0.0,
                )
                if score < min_score:
                    continue
                chunk = self._row_to_chunk(row)
                chunk.relevance = max(0.0, min(1.0, score))
                candidates.append(chunk)
        else:
            lexical_candidates = build_lexical_candidates(
                text,
                [str(row["content"]) for row in rows],
            )

            for row, lexical_candidate in zip(rows, lexical_candidates, strict=True):
                vector_score = self._row_vector_score(row, embedding)
                if lexical_candidate.lexical_signal is None and vector_score is None:
                    continue

                age_seconds = max(0.0, now - float(row["created_at"]))
                hybrid_score = policy.score_with_vector(
                    bm25_normalized=lexical_candidate.lexical_signal or 0.0,
                    vector_normalized=vector_score,
                    age_seconds=age_seconds,
                    base_trust=_bt(row),
                    generation=int(row["generation"]),
                    written_at_drift=float(row["written_at_drift"]) if row.get("written_at_drift") is not None else 0.0,
                )
                if hybrid_score < min_score:
                    continue
                chunk = self._row_to_chunk(row)
                chunk.relevance = max(0.0, min(1.0, hybrid_score))
                candidates.append(chunk)

        ranked = sorted(candidates, key=lambda c: c.relevance, reverse=True)
        result_limit = normalize_result_limit(k)

        if fallback_to_trust_recency and retrieval_mode == "hybrid" and len(candidates) == 0:
            fallback_candidates: list[SubconsciousChunk] = []
            for row in rows:
                age_seconds = max(0.0, now - float(row["created_at"]))
                score = policy.score_no_bm25(
                    age_seconds=age_seconds,
                    base_trust=_bt(row),
                    generation=int(row["generation"]),
                    written_at_drift=float(row["written_at_drift"]) if row.get("written_at_drift") is not None else 0.0,
                )
                if score < min_score:
                    continue
                chunk = self._row_to_chunk(row)
                chunk.relevance = max(0.0, min(1.0, score * 0.5))
                fallback_candidates.append(chunk)
            fallback_candidates.sort(key=lambda c: c.relevance, reverse=True)
            ranked = ranked + fallback_candidates
            if fallback_candidates:
                self._retrieval_fallback_count += 1

        if self.reranker is not None and self.reranker.enabled:
            candidates_to_rerank = ranked[:result_limit * 4]
            ranked = self.reranker.rerank(text, candidates_to_rerank)

        results = apply_diversity_limit(
            ranked,
            k=result_limit,
            diversity_limit=diversity_limit,
            author_getter=lambda chunk: str(chunk.written_by),
        )

        if results:
            now = time.time()
            chunk_ids = [c.chunk_id for c in results]
            with self._connect() as connection:
                cursor = connection.cursor()
                try:
                    cursor.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}chunks"
                            " SET retrieval_count = retrieval_count + 1, last_retrieved_at = %s"
                            " WHERE chunk_id = ANY(%s) RETURNING chunk_id, embedding"
                        ),
                        (now, chunk_ids),
                    )
                    self._attach_embeddings(results, self._fetchall(cursor))
                finally:
                    self._close_cursor(cursor)
            for chunk in results:
                chunk.retrieval_count += 1
                chunk.last_retrieved_at = now

        return results

    def _query_vector(
        self,
        *,
        text: str,
        embedding: list[float] | None,
        k: int,
        min_score: float,
        layer: str | None,
        pipeline_id: str | None,
        scope: str | None,
        zone: str,
        diversity_limit: int = 2,
        blended_trust: dict[str, float] | None = None,
        as_of: float | None = None,
        access_filter: Any | None = None,
    ) -> list[SubconsciousChunk]:
        if embedding is None:
            if self._embedding_adapter is not None:
                self._embedding_calls_tokens_est += estimate_tokens(text)
                embedding = self._embedding_adapter.embed(text)
                self.log_embedding_cost(pipeline_id=pipeline_id, op="query", text=text)
            else:
                raise ValueError("retrieval_mode='vector' requires an embedding to be provided")
        if len(embedding) != 1536:
            raise ValueError(f"embedding must have 1536 dimensions, got {len(embedding)}")
        embedding_str = "[" + ",".join(str(f) for f in embedding) + "]"

        # Build WHERE clause (same filter logic as _load_query_rows)
        where_clauses = ["zone = %s", "embedding IS NOT NULL"]
        where_params: list[object] = [zone]
        if layer is not None:
            where_clauses.append("layer = %s")
            where_params.append(layer)
        if pipeline_id is None:
            where_clauses.append("(pipeline_id IS NULL OR scope = 'global')")
        else:
            where_clauses.append("(pipeline_id = %s OR scope = 'global')")
            where_params.append(pipeline_id)
        if scope is not None:
            where_clauses.append("scope = %s")
            where_params.append(scope)
        if access_filter is not None:
            af_clauses, af_params = access_filter.sql_clauses(placeholder="%s")
            where_clauses.extend(af_clauses)
            where_params.extend(af_params)
        now = time.time()
        # WI-006: exclude expired chunks from vector retrieval.
        where_clauses.append("(expiry IS NULL OR expiry > %s)")
        where_params.append(now)
        # CAP-C5: push bi-temporal visibility into SQL before ORDER BY ... LIMIT.
        if as_of is None:
            where_clauses.append("superseded_by IS NULL AND (valid_to IS NULL OR valid_to > %s)")
            where_params.append(now)
        else:
            where_clauses.append(
                "created_at <= %s AND (valid_from IS NULL OR valid_from <= %s)"
                " AND (valid_to IS NULL OR valid_to > %s)"
            )
            where_params.extend([as_of, as_of, as_of])

        # Always fetch k*4 to give the diversity loop enough candidates.
        result_limit = normalize_result_limit(k)
        limit = result_limit * 4
        # Params order: embedding (SELECT), WHERE params, embedding (ORDER BY), LIMIT
        all_params = tuple([embedding_str] + where_params + [embedding_str, limit])

        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    "SELECT set_config('ivfflat.probes', %s, true)",
                    (str(int(self._ivfflat_probes)),),
                )
                cursor.execute(
                    self._sql(
                        f"SELECT {PG_CHUNK_COLUMNS}, (embedding <=> %s::vector) AS vec_distance"
                        f" FROM {{schema}}.{{prefix}}chunks"
                        f" WHERE {' AND '.join(where_clauses)}"
                        " ORDER BY embedding <=> %s::vector LIMIT %s"
                    ),
                    all_params,
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
            rows = self._apply_bitemporal_filter(connection, rows, as_of=as_of)
            if blended_trust is None and rows and self.config is not None and self.config.reputation_weight > 0.0:
                authors = {str(r["written_by"]) for r in rows}
                rep_data = self._load_reputation(connection, authors)
                rw = self.config.reputation_weight
                blended_trust = {
                    str(row["chunk_id"]): blend_trust(
                        float(row["base_trust"]),
                        rep_data.get(str(row["written_by"])),
                        rw,
                    )
                    for row in rows
                }

        policy = self.retrieval_policy
        results: list[SubconsciousChunk] = []
        for row in rows:
            if row.get("vec_distance") is None:
                continue
            vector_normalized = score_vector_distance(float(row["vec_distance"]))
            cid = str(row["chunk_id"])
            base_trust = float(row.get("base_trust", 0.7))
            bt = blended_trust.get(cid, base_trust) if blended_trust is not None else base_trust
            age_seconds = max(0.0, now - float(row["created_at"])) if row.get("created_at") is not None else 0.0
            score = policy.score_with_vector(
                bm25_normalized=0.0,
                vector_normalized=vector_normalized,
                age_seconds=age_seconds,
                base_trust=bt,
                generation=int(row.get("generation") or 0),
                vector_mix=1.0,
                written_at_drift=float(row["written_at_drift"]) if row.get("written_at_drift") is not None else 0.0,
            )
            if score < min_score:
                continue
            chunk = self._row_to_chunk(row)
            chunk.relevance = max(0.0, min(1.0, score))
            results.append(chunk)

        results.sort(key=lambda c: c.relevance, reverse=True)

        if self.reranker is not None and self.reranker.enabled:
            results = self.reranker.rerank(text, results)

        results = apply_diversity_limit(
            results,
            k=result_limit,
            diversity_limit=diversity_limit,
            author_getter=lambda chunk: str(chunk.written_by),
        )

        if results:
            now = time.time()
            chunk_ids = [c.chunk_id for c in results]
            with self._connect() as connection:
                cursor = connection.cursor()
                try:
                    cursor.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}chunks"
                            " SET retrieval_count = retrieval_count + 1, last_retrieved_at = %s"
                            " WHERE chunk_id = ANY(%s) RETURNING chunk_id, embedding"
                        ),
                        (now, chunk_ids),
                    )
                    self._attach_embeddings(results, self._fetchall(cursor))
                finally:
                    self._close_cursor(cursor)
            for chunk in results:
                chunk.retrieval_count += 1
                chunk.last_retrieved_at = now

        return results

    def emit_whisper(self, whisper: Whisper) -> None:
        if self.coordination is None:
            raise NCPStoreUnavailableError(
                "pgvector whisper coordination requires Redis. Set NCP_REDIS_URL and ensure Redis is reachable."
            )
        self.coordination.emit_whisper(whisper)

    def supersede(
        self,
        old_chunk_id: str,
        new_chunk_id: str,
        *,
        valid_to: float | None = None,
        override_verified: bool = False,
    ) -> bool:
        """CAP-C5: mark ``old_chunk_id`` as honestly replaced by ``new_chunk_id``.

        The old row is never deleted -- only ``superseded_by`` and
        ``valid_to`` are updated in place, so a later ``as_of`` query can
        still recover it.

        Security fix (docs/NCP_SILENT_DISCONNECT_AUDIT.md finding 9): only
        applies when both chunks share the same pipeline scope -- see the
        matching fix/comment in ``ncp/stores/sqlite.py``.
        """
        if old_chunk_id == new_chunk_id:  # it would end, with nothing in its place
            return False
        resolved_valid_to = time.time() if valid_to is None else valid_to
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql("SELECT pipeline_id, src FROM {schema}.{prefix}chunks WHERE chunk_id = %s"),
                    (old_chunk_id,),
                )
                old_row = self._fetchone(cursor)
                cursor.execute(
                    self._sql("SELECT pipeline_id, src FROM {schema}.{prefix}chunks WHERE chunk_id = %s"),
                    (new_chunk_id,),
                )
                new_row = self._fetchone(cursor)
                if (
                    old_row is None
                    or new_row is None
                    or old_row["pipeline_id"] != new_row["pipeline_id"]
                ):
                    return False
                if not override_verified and not may_supersede(new_row["src"], old_row["src"]):
                    return False
                cursor.execute(
                    self._sql(
                        "UPDATE {schema}.{prefix}chunks"
                        " SET superseded_by = %s, valid_to = %s WHERE chunk_id = %s"
                    ),
                    (new_chunk_id, resolved_valid_to, old_chunk_id),
                )
                connection.commit()
                return cursor.rowcount > 0
            finally:
                self._close_cursor(cursor)

    def _upsert_chunk_edges_rows(self, connection: Any, edges: Sequence[ChunkEdge]) -> int:
        cursor = connection.cursor()
        try:
            for edge in edges:
                cursor.execute(
                    self._sql(
                        """
                        INSERT INTO {schema}.{prefix}chunk_edges (
                            edge_id, src_chunk_id, dst_chunk_id, edge_type, weight, created_at, created_by
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (src_chunk_id, dst_chunk_id, edge_type) DO UPDATE SET
                            weight = EXCLUDED.weight,
                            created_at = EXCLUDED.created_at,
                            created_by = EXCLUDED.created_by
                        """
                    ),
                    (
                        edge.edge_id,
                        edge.src_chunk_id,
                        edge.dst_chunk_id,
                        edge.edge_type,
                        edge.weight,
                        edge.created_at,
                        edge.created_by,
                    ),
                )
        finally:
            self._close_cursor(cursor)
        return len(edges)

    def add_chunk_edges(self, edges: Sequence[ChunkEdge]) -> int:
        """Public, caller-facing edge insertion. Security fix
        (docs/NCP_SILENT_DISCONNECT_AUDIT.md finding 9): only inserts edges
        whose src and dst chunks share the same pipeline scope -- see the
        matching fix/comment in ``ncp/stores/sqlite.py``.
        """
        if not edges:
            return 0
        with self._connect() as connection:
            allowed = self._filter_edges_by_pipeline_ownership(connection, edges)
            if not allowed:
                return 0
            count = self._upsert_chunk_edges_rows(connection, allowed)
            deriv_src_ids = [
                edge.src_chunk_id
                for edge in allowed
                if edge.edge_type in {"caused_by", "derived_from"}
            ]
            if deriv_src_ids:
                self._reclamp_derivation_for_chunks(connection, deriv_src_ids)
            return count

    def _reclamp_derivation_for_chunks(
        self,
        connection: Any,
        chunk_ids: Sequence[str],
    ) -> None:
        """Apply trust/scope ceilings, then follow lowered chunks to their children.

        A chunk is revisited only after a parent was lowered, and values only
        ever decrease, so this terminates on derivation cycles.
        """
        pending = list(chunk_ids)
        while pending:
            changed = self._reclamp_derivation_once(connection, pending)
            pending = [
                child
                for parent in changed
                for child in self._derivation_children(connection, parent)
            ]

    def _reclamp_derivation_once(
        self,
        connection: Any,
        chunk_ids: Sequence[str],
    ) -> list[str]:
        from ncp.memory_policy import enforce_derivation_invariants

        unique_ids = list(dict.fromkeys(cid for cid in chunk_ids if cid))
        if not unique_ids:
            return []
        ph = ",".join(["%s"] * len(unique_ids))
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql(
                    f"SELECT chunk_id, pipeline_id, base_trust, scope, caused_by, src"
                    f" FROM {{schema}}.{{prefix}}chunks WHERE chunk_id IN ({ph})"
                ),
                unique_ids,
            )
            child_rows = self._fetchall(cursor)
            if not child_rows:
                return []
            cursor.execute(
                self._sql(
                    f"SELECT src_chunk_id, dst_chunk_id FROM {{schema}}.{{prefix}}chunk_edges"
                    f" WHERE src_chunk_id IN ({ph}) AND edge_type IN ('caused_by', 'derived_from')"
                ),
                unique_ids,
            )
            edge_rows = self._fetchall(cursor)
            targets_by_child: dict[str, set[str]] = {}
            all_targets: set[str] = set()
            for row in child_rows:
                cid = str(row["chunk_id"])
                if row["caused_by"] and str(row["caused_by"]) != cid:
                    t = str(row["caused_by"])
                    targets_by_child.setdefault(cid, set()).add(t)
                    all_targets.add(t)
            for row in edge_rows:
                src, dst = str(row["src_chunk_id"]), str(row["dst_chunk_id"])
                if dst != src:
                    targets_by_child.setdefault(src, set()).add(dst)
                    all_targets.add(dst)
            if not all_targets:
                return []
            tph = ",".join(["%s"] * len(all_targets))
            cursor.execute(
                self._sql(
                    f"SELECT chunk_id, pipeline_id, base_trust, scope"
                    f" FROM {{schema}}.{{prefix}}chunks WHERE chunk_id IN ({tph})"
                ),
                list(all_targets),
            )
            target_map = {str(r["chunk_id"]): r for r in self._fetchall(cursor)}
            changed: list[str] = []
            for child in child_rows:
                cid = str(child["chunk_id"])
                if str(child["src"]) == "user_verified":
                    continue  # human-verified: never lowered by a later write
                tids = targets_by_child.get(cid)
                if not tids:
                    continue
                sources = [
                    SourceAuthority(
                        chunk_id=tid,
                        base_trust=float(target_map[tid]["base_trust"]),
                        scope="global" if str(target_map[tid]["scope"]) == "global" else "pipeline",
                    )
                    for tid in tids
                    if tid in target_map and target_map[tid]["pipeline_id"] == child["pipeline_id"]
                ]
                if not sources:
                    continue
                outcome = enforce_derivation_invariants(
                    base_trust=float(child["base_trust"]),
                    scope="global" if str(child["scope"]) == "global" else "pipeline",
                    sources=sources,
                )
                if outcome.clamped_trust or outcome.clamped_scope:
                    cursor.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}chunks SET base_trust = %s, scope = %s"
                            " WHERE chunk_id = %s"
                        ),
                        (outcome.base_trust, outcome.scope, cid),
                    )
                    changed.append(cid)
            return changed
        finally:
            self._close_cursor(cursor)

    def _derivation_children(
        self,
        connection: Any,
        target_chunk_id: str,
    ) -> list[str]:
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql(
                    "SELECT chunk_id FROM {schema}.{prefix}chunks"
                    " WHERE caused_by = %s AND chunk_id != %s"
                ),
                (target_chunk_id, target_chunk_id),
            )
            scalar_children = self._fetchall(cursor)
            cursor.execute(
                self._sql(
                    "SELECT src_chunk_id AS chunk_id FROM {schema}.{prefix}chunk_edges"
                    " WHERE dst_chunk_id = %s AND src_chunk_id != %s"
                    " AND edge_type IN ('caused_by', 'derived_from')"
                ),
                (target_chunk_id, target_chunk_id),
            )
            edge_children = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        child_ids = [str(r["chunk_id"]) for r in (*scalar_children, *edge_children)]
        return child_ids

    def _clamp_forward_derivation_children(
        self,
        connection: Any,
        target_chunk_id: str,
    ) -> None:
        """Clamp pre-existing children that forward-referenced ``target_chunk_id``."""
        child_ids = self._derivation_children(connection, target_chunk_id)
        if child_ids:
            self._reclamp_derivation_for_chunks(connection, child_ids)

    def _filter_edges_by_pipeline_ownership(
        self, connection: Any, edges: Sequence[ChunkEdge]
    ) -> list[ChunkEdge]:
        chunk_ids = list({edge.src_chunk_id for edge in edges} | {edge.dst_chunk_id for edge in edges})
        placeholders = ",".join(["%s"] * len(chunk_ids))
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql(
                    f"SELECT chunk_id, pipeline_id FROM {{schema}}.{{prefix}}chunks"
                    f" WHERE chunk_id IN ({placeholders})"
                ),
                chunk_ids,
            )
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        pipeline_by_id = {str(row["chunk_id"]): row["pipeline_id"] for row in rows}
        return [
            edge
            for edge in edges
            if edge.src_chunk_id in pipeline_by_id
            and edge.dst_chunk_id in pipeline_by_id
            and pipeline_by_id[edge.src_chunk_id] == pipeline_by_id[edge.dst_chunk_id]
        ]

    def _assert_edge_targets_owned(
        self,
        connection: Any,
        chunk: SubconsciousChunk,
        edges: Sequence[ChunkEdge],
    ) -> SubconsciousChunk:
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql(
                    "SELECT dst_chunk_id FROM {schema}.{prefix}chunk_edges"
                    " WHERE src_chunk_id = %s AND edge_type IN ('caused_by', 'derived_from')"
                ),
                (chunk.chunk_id,),
            )
            existing_deriv_rows = self._fetchall(cursor)
            existing_deriv_ids = {
                str(r["dst_chunk_id"])
                for r in existing_deriv_rows
                if str(r["dst_chunk_id"]) != chunk.chunk_id
            }
            derivation_ids = {
                edge.dst_chunk_id for edge in edges if edge.edge_type in {"caused_by", "derived_from"}
            } | existing_deriv_ids
            target_ids = list({edge.dst_chunk_id for edge in edges} | existing_deriv_ids)
            if not target_ids:
                return chunk
            placeholders = ",".join(["%s"] * len(target_ids))
            cursor.execute(
                self._sql(
                    f"SELECT chunk_id, pipeline_id, base_trust, scope FROM {{schema}}.{{prefix}}chunks"
                    f" WHERE chunk_id IN ({placeholders})"
                ),
                target_ids,
            )
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        ownership_ids = {edge.dst_chunk_id for edge in edges}
        derivation_sources: list[SourceAuthority] = []
        for row in rows:
            row_id = str(row["chunk_id"])
            if row_id in ownership_ids and row["pipeline_id"] != chunk.pipeline_id:
                if edge_target_hidden(row["pipeline_id"], row["scope"]):
                    continue  # same result as a missing target
                raise ValueError(
                    "edge target pipeline mismatch for "
                    f"chunk_id={chunk.chunk_id}: target={row['chunk_id']}"
                )
            if row_id in derivation_ids and row["pipeline_id"] == chunk.pipeline_id:
                derivation_sources.append(
                    SourceAuthority(
                        chunk_id=row_id,
                        base_trust=float(row["base_trust"]),
                        scope="global" if str(row["scope"]) == "global" else "pipeline",
                    )
                )
        if derivation_sources:
            chunk, _ = clamp_chunk_to_sources(chunk, derivation_sources)
        return chunk

    def get_chunk_edges(
        self,
        chunk_ids: Sequence[str],
        *,
        edge_types: Sequence[str] | None = None,
        direction: str = "out",
        limit: int | None = 200,
    ) -> list[ChunkEdge]:
        if direction not in ("out", "in", "both"):
            raise ValueError(f"Unknown direction {direction!r}; expected 'out', 'in', or 'both'")
        unique_ids = [cid for cid in dict.fromkeys(chunk_ids) if cid]
        if not unique_ids:
            return []
        capped_limit = None if limit is None else max(0, int(limit))
        edge_type_list = list(edge_types) if edge_types else []
        collected: dict[str, dict[str, Any]] = {}
        with self._connect() as connection:
            for start in range(0, len(unique_ids), _IN_BATCH):
                batch = unique_ids[start:start + _IN_BATCH]
                placeholders = ", ".join(["%s"] * len(batch))
                params: list[object] = []
                if direction == "out":
                    where = f"src_chunk_id IN ({placeholders})"
                    params.extend(batch)
                elif direction == "in":
                    where = f"dst_chunk_id IN ({placeholders})"
                    params.extend(batch)
                else:
                    where = f"(src_chunk_id IN ({placeholders}) OR dst_chunk_id IN ({placeholders}))"
                    params.extend(batch)
                    params.extend(batch)
                if edge_type_list:
                    type_placeholders = ", ".join(["%s"] * len(edge_type_list))
                    where += f" AND edge_type IN ({type_placeholders})"
                    params.extend(edge_type_list)
                sql = (
                    f"SELECT * FROM {{schema}}.{{prefix}}chunk_edges WHERE {where}"
                    " ORDER BY created_at DESC"
                )
                if capped_limit is not None:
                    sql += " LIMIT %s"
                    params.append(capped_limit)
                cursor = connection.cursor()
                try:
                    cursor.execute(self._sql(sql), tuple(params))
                    rows = self._fetchall(cursor)
                finally:
                    self._close_cursor(cursor)
                for row in rows:
                    collected.setdefault(str(row["edge_id"]), row)
        merged = sorted(collected.values(), key=lambda r: float(r["created_at"]), reverse=True)
        if capped_limit is not None:
            merged = merged[:capped_limit]
        return [self._row_to_chunk_edge(row) for row in merged]

    @staticmethod
    def _row_to_chunk_edge(row: dict[str, Any]) -> ChunkEdge:
        return ChunkEdge(
            edge_id=str(row["edge_id"]),
            src_chunk_id=str(row["src_chunk_id"]),
            dst_chunk_id=str(row["dst_chunk_id"]),
            edge_type=str(row["edge_type"]),
            weight=float(row["weight"]),
            created_at=float(row["created_at"]),
            created_by=row["created_by"],
        )

    def graph_data(
        self,
        *,
        pipeline_id: str | None = None,
        limit: int = 500,
        as_of: float | None = None,
    ) -> dict[str, object]:
        """See ``BaseStore.graph_data`` for the node/edge shape.

        ``as_of`` (CAP-C5, epoch seconds): ``None`` (default) is exactly the
        pre-WI-P4 behavior -- no bi-temporal filtering. When given, nodes are
        filtered with the same point-in-time visibility rule as
        ``_apply_bitemporal_filter`` (Python post-filter, mirroring the other
        as_of query paths on this backend), and edges recorded after ``as_of``
        are excluded.
        """
        capped_limit = max(0, int(limit))
        live_filter = f"chunk_id NOT IN (SELECT chunk_id FROM {self._table_name('tombstones')})"
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                select_cols = "chunk_id, layer, base_trust, src, written_by, content, caused_by, supersedes"
                if as_of is not None:
                    select_cols += ", created_at, valid_from, valid_to, superseded_by"
                if pipeline_id is not None:
                    cursor.execute(
                        f"SELECT {select_cols} FROM {self._table_name('chunks')}"
                        f" WHERE {live_filter} AND pipeline_id = %s"
                        " ORDER BY created_at DESC LIMIT %s",
                        (pipeline_id, capped_limit),
                    )
                else:
                    cursor.execute(
                        f"SELECT {select_cols} FROM {self._table_name('chunks')}"
                        f" WHERE {live_filter}"
                        " ORDER BY created_at DESC LIMIT %s",
                        (capped_limit,),
                    )
                chunk_rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)

            if as_of is not None:
                successor_ids = collect_successor_ids(chunk_rows)
                successor_created_at = (
                    self._load_successor_created_at(connection, successor_ids)
                    if successor_ids
                    else {}
                )
                chunk_rows = filter_bitemporal(
                    chunk_rows, as_of=as_of, now=time.time(), successor_created_at=successor_created_at
                )

            node_ids = [str(r["chunk_id"]) for r in chunk_rows]
            edge_rows: list[dict[str, Any]] = []
            if node_ids:
                placeholders = ", ".join(["%s"] * len(node_ids))
                select_edge_cols = "src_chunk_id, dst_chunk_id, edge_type, weight"
                edge_where = f"src_chunk_id IN ({placeholders}) OR dst_chunk_id IN ({placeholders})"
                edge_params: list[object] = [*node_ids, *node_ids]
                if as_of is not None:
                    edge_where = f"({edge_where}) AND created_at <= %s"
                    edge_params.append(as_of)
                cursor = connection.cursor()
                try:
                    cursor.execute(
                        f"SELECT {select_edge_cols}"
                        f" FROM {self._table_name('chunk_edges')}"
                        f" WHERE {edge_where}",
                        tuple(edge_params),
                    )
                    edge_rows = self._fetchall(cursor)
                finally:
                    self._close_cursor(cursor)

        nodes = [
            {
                "chunk_id": str(r["chunk_id"]),
                "layer": str(r["layer"]),
                "base_trust": float(r["base_trust"]),
                "src": str(r["src"]),
                "written_by": str(r["written_by"]),
                "summary": str(r["content"])[:80],
            }
            for r in chunk_rows
        ]

        edges: list[dict[str, object]] = []
        seen: set[tuple[str, str, str]] = set()
        for row in edge_rows:
            key = (str(row["src_chunk_id"]), str(row["dst_chunk_id"]), str(row["edge_type"]))
            seen.add(key)
            edges.append({"src": key[0], "dst": key[1], "type": key[2], "weight": float(row["weight"])})

        # Legacy-column fallback: chunks whose caused_by/supersedes predate the
        # edge table get a synthesized edge, unless a real row already covers it.
        for r in chunk_rows:
            cid = str(r["chunk_id"])
            cause = r["caused_by"]
            if cause:
                key = (cid, str(cause), "caused_by")
                if key not in seen:
                    seen.add(key)
                    edges.append({"src": key[0], "dst": key[1], "type": key[2], "weight": 1.0})
            for target in parse_supersedes_ids(r["supersedes"]):
                key = (cid, target, "supersedes")
                if key not in seen:
                    seen.add(key)
                    edges.append({"src": key[0], "dst": key[1], "type": key[2], "weight": 1.0})

        return {"nodes": nodes, "edges": edges}

    def record_dissent(self, chunk_id: str, *, identity_id: str | None = None) -> bool:
        """See ``BaseStore.record_dissent`` for the identity_id/dedup/reputation-gating contract."""
        normalized = chunk_id.removeprefix("ctx://sub/")
        with self._connect() as connection:
            if identity_id is None:
                cursor = connection.cursor()
                try:
                    cursor.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}chunks"
                            " SET dissent_count = dissent_count + 1 WHERE chunk_id = %s"
                        ),
                        (normalized,),
                    )
                    connection.commit()
                    return cursor.rowcount > 0
                finally:
                    self._close_cursor(cursor)

            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql("SELECT 1 FROM {schema}.{prefix}chunks WHERE chunk_id = %s"),
                    (normalized,),
                )
                exists = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
            if not exists:
                connection.commit()
                return False

            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "INSERT INTO {schema}.{prefix}dissent_log (chunk_id, identity_id, created_at)"
                        " VALUES (%s, %s, %s) ON CONFLICT DO NOTHING"
                    ),
                    (normalized, identity_id, time.time()),
                )
                inserted = cursor.rowcount > 0
            finally:
                self._close_cursor(cursor)
            if not inserted:
                # Already dissented against this chunk -- no-op, not a fresh penalty.
                connection.commit()
                return True

            threshold = self.config.dissent_min_author_reputation if self.config is not None else 0.0
            if threshold > 0.0:
                rep_data = self._load_reputation(connection, {identity_id})
                result = rep_data.get(identity_id)
                score = (result[0] / (result[0] + result[1])) if result is not None else 0.5
                if score < threshold:
                    # Below the reputation floor: dedup-recorded above, but no
                    # trust penalty from this dissenter.
                    connection.commit()
                    return True

            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "UPDATE {schema}.{prefix}chunks"
                        " SET dissent_count = dissent_count + 1 WHERE chunk_id = %s"
                    ),
                    (normalized,),
                )
                connection.commit()
                return True
            finally:
                self._close_cursor(cursor)

    def link_turn_chunks(self, turn_id: str, chunk_ids: Sequence[str], *, relation: str) -> int:
        _validate_turn_chunk_relation(relation)
        unique = list(dict.fromkeys(str(c) for c in chunk_ids if c))
        if not turn_id or not unique:
            return 0
        now = time.time()
        created = 0
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                for chunk_id in unique:
                    cursor.execute(
                        self._sql(
                            "INSERT INTO {schema}.{prefix}turn_chunks (turn_id, chunk_id, relation, created_at)"
                            " VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING"
                        ),
                        (turn_id, chunk_id, relation, now),
                    )
                    created += max(0, cursor.rowcount)
                connection.commit()
            finally:
                self._close_cursor(cursor)
        return created

    def link_turn_sources(self, turn_id: str, revisions: Mapping[str, str]) -> None:
        now = time.time()
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(self._sql(_DROP_TURN_SOURCES), (turn_id,))
                for chunk_id, relation in turn_source_rows(revisions):
                    cursor.execute(
                        self._sql(
                            "INSERT INTO {schema}.{prefix}turn_chunks (turn_id, chunk_id, relation, created_at)"
                            " VALUES (%s, %s, %s, %s)"
                        ),
                        (turn_id, chunk_id, relation, now),
                    )
                connection.commit()
            finally:
                self._close_cursor(cursor)

    def get_turn_sources(self, turn_ids: Sequence[str]) -> dict[str, dict[str, str]]:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "SELECT turn_id, chunk_id, relation FROM {schema}.{prefix}turn_chunks"
                        " WHERE turn_id = ANY(%s) AND relation LIKE %s ORDER BY turn_id, chunk_id"
                    ),
                    (list(turn_ids), "source:%"),
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
        return complete_turn_sources((row["turn_id"], row["chunk_id"], row["relation"]) for row in rows)

    def record_outcome(self, outcome: OutcomeRecord) -> bool:
        chunk_ids = outcome.chunk_ids
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                # Resolve turn_id to chunk_ids if needed
                if outcome.turn_id and not chunk_ids:
                    cursor.execute(
                        self._sql(
                            "SELECT chunk_id FROM {schema}.{prefix}turn_chunks"
                            " WHERE turn_id = %s AND relation IN ('wrote', 'retrieved')"
                            " ORDER BY CASE relation WHEN 'wrote' THEN 0 ELSE 1 END, created_at, chunk_id"
                        ),
                        (outcome.turn_id,),
                    )
                    linked_rows = cursor.fetchall()
                    cursor.execute(
                        self._sql(
                            "SELECT chunk_id FROM {schema}.{prefix}chunks"
                            " WHERE caused_by = %s OR conscious_hash = %s"
                        ),
                        (outcome.turn_id, outcome.turn_id),
                    )
                    legacy_rows = cursor.fetchall()
                    # Explicit links first, then legacy match; de-duplicated.
                    chunk_ids = merge_outcome_chunk_rows(linked_rows, legacy_rows)
                cursor.execute(
                    self._sql(
                        "INSERT INTO {schema}.{prefix}outcomes"
                        " (outcome_id, turn_id, chunk_ids, success, weight, note, created_at, consumed,"
                        " pipeline_id, task, slot, model, benchmark, split, eval_source,"
                        " output_tokens, input_tokens, turns)"
                        " VALUES (%s, %s, %s, %s, %s, %s, %s, 0, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
                        " ON CONFLICT (outcome_id) DO NOTHING"
                    ),
                    (
                        outcome.outcome_id,
                        outcome.turn_id,
                        json.dumps(chunk_ids),
                        1 if outcome.success else 0,
                        outcome.weight,
                        outcome.note,
                        outcome.created_at,
                        outcome.pipeline_id,
                        outcome.task,
                        outcome.slot,
                        outcome.model,
                        outcome.benchmark,
                        outcome.split,
                        outcome.eval_source,
                        outcome.output_tokens,
                        outcome.input_tokens,
                        outcome.turns,
                    ),
                )
                connection.commit()
                return cursor.rowcount > 0
            finally:
                self._close_cursor(cursor)

    @staticmethod
    def _row_to_outcome(row: dict[str, Any]) -> OutcomeRecord:
        return OutcomeRecord(
            outcome_id=str(row["outcome_id"]), turn_id=row["turn_id"],
            chunk_ids=json.loads(row["chunk_ids"]) if row["chunk_ids"] else [],
            success=bool(row["success"]), weight=float(row["weight"]),
            note=row["note"], created_at=float(row["created_at"]),
            consumed=bool(row["consumed"]),
            pipeline_id=row.get("pipeline_id"), task=row.get("task"),
            slot=row.get("slot"), model=row.get("model"),
            benchmark=row.get("benchmark"),
            split=row.get("split"),
            eval_source=row.get("eval_source") or "self_report",
            output_tokens=row.get("output_tokens"),
            input_tokens=row.get("input_tokens"), turns=row.get("turns"),
        )

    def get_outcome(self, outcome_id: str) -> OutcomeRecord | None:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql("SELECT * FROM {schema}.{prefix}outcomes WHERE outcome_id = %s"),
                    (outcome_id,),
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
        return self._row_to_outcome(rows[0]) if rows else None

    def list_outcomes(
        self,
        *,
        chunk_ids: Sequence[str] | None = None,
        consumed: bool | None = None,
        limit: int = 200,
    ) -> list[OutcomeRecord]:
        """Newest-first outcomes, read-only; mirrors ``SQLiteStore.list_outcomes``."""
        where = "" if consumed is None else "WHERE consumed = %s"
        params: list[object] = [] if consumed is None else [1 if consumed else 0]
        # chunk_ids is a JSON text column, so membership is filtered here over a
        # bounded window.
        scan_limit = max(1, min(2000, int(limit) * 10 if chunk_ids is not None else int(limit)))
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        f"SELECT * FROM {{schema}}.{{prefix}}outcomes {where}"
                        " ORDER BY created_at DESC LIMIT %s"
                    ),
                    (*params, scan_limit),
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
        wanted = set(chunk_ids) if chunk_ids is not None else None
        results: list[OutcomeRecord] = []
        for row in rows:
            record = self._row_to_outcome(row)
            if wanted is not None and wanted.isdisjoint(record.chunk_ids):
                continue
            results.append(record)
            if len(results) >= limit:
                break
        return results

    # ── improvement records (v1.9.7) ──────────────────────────────────────

    @staticmethod
    def _row_to_problem(row: dict[str, Any]) -> ImprovementProblem:
        return ImprovementProblem(
            problem_id=str(row["problem_id"]),
            pipeline_id=row["pipeline_id"],
            scope=str(row["scope"]),
            name=str(row["name"]),
            opened_at=float(row["opened_at"]),
            alias_of=row["alias_of"],
        )

    @staticmethod
    def _row_to_attempt(row: dict[str, Any]) -> ImprovementAttempt:
        def lst(name: str) -> list[str]:
            raw = row.get(name)
            if isinstance(raw, str):
                raw = json.loads(raw or "[]")
            return [str(x) for x in (raw or [])]

        def num(name: str) -> float | None:
            return float(row[name]) if row.get(name) is not None else None

        return ImprovementAttempt(
            attempt_id=str(row["attempt_id"]),
            problem_id=str(row["problem_id"]),
            kind=row["kind"],
            status=row["status"],
            accepted=bool(row["accepted"]),
            what=str(row["what"]),
            rationale=row.get("rationale"),
            files=lst("files"),
            candidate_chunk_id=row.get("candidate_chunk_id"),
            predicted=lst("predicted"),
            fixed=lst("fixed"),
            missed=lst("missed"),
            passed=num("passed"),
            total=num("total"),
            mean_output_tokens=num("mean_output_tokens"),
            anchor_rate=num("anchor_rate"),
            anchor_output_tokens=num("anchor_output_tokens"),
            model=row.get("model"),
            benchmark=row.get("benchmark"),
            note=row.get("note"),
            created_at=float(row["created_at"]),
            resolved_at=num("resolved_at"),
        )

    def _resolve_problem_row(self, cursor: Any, problem_id: str) -> dict[str, Any] | None:
        """Follow ``alias_of`` (cycle-guarded) to the surviving problem row."""
        seen: set[str] = set()
        current = problem_id
        row: dict[str, Any] | None = None
        while current not in seen:
            seen.add(current)
            cursor.execute(
                self._sql("SELECT * FROM {schema}.{prefix}improvement_problems WHERE problem_id = %s"),
                (current,),
            )
            row = self._fetchone(cursor)
            if row is None or not row["alias_of"]:
                return row
            current = str(row["alias_of"])
        return row

    def upsert_improvement_problem(self, problem: ImprovementProblem) -> ImprovementProblem:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "INSERT INTO {schema}.{prefix}improvement_problems"
                        " (problem_id, pipeline_id, scope, name, opened_at, alias_of)"
                        " VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (problem_id) DO NOTHING"
                    ),
                    (problem.problem_id, problem.pipeline_id, problem.scope, problem.name,
                     problem.opened_at, problem.alias_of),
                )
                row = self._resolve_problem_row(cursor, problem.problem_id)
                connection.commit()
            finally:
                self._close_cursor(cursor)
        assert row is not None
        return self._row_to_problem(row)

    def get_improvement_problem(self, problem_id: str) -> ImprovementProblem | None:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                row = self._resolve_problem_row(cursor, problem_id)
            finally:
                self._close_cursor(cursor)
        return self._row_to_problem(row) if row is not None else None

    def list_improvement_problems(
        self,
        *,
        pipeline_id: str | None = None,
        scope: str | None = None,
        limit: int = 100,
    ) -> list[ImprovementProblem]:
        clauses = ["alias_of IS NULL"]
        params: list[Any] = []
        if pipeline_id is not None:
            clauses.append("pipeline_id = %s")
            params.append(pipeline_id)
        if scope is not None:
            clauses.append("scope = %s")
            params.append(scope)
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "SELECT * FROM {schema}.{prefix}improvement_problems"
                        f" WHERE {' AND '.join(clauses)} ORDER BY opened_at, problem_id LIMIT %s"
                    ),
                    (*params, max(1, int(limit))),
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
        return [self._row_to_problem(r) for r in rows]

    def merge_improvement_problems(self, *, src_problem_id: str, dst_problem_id: str) -> None:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                src = self._resolve_problem_row(cursor, src_problem_id)
                dst = self._resolve_problem_row(cursor, dst_problem_id)
                if src is None:
                    raise ValueError(f"unknown improvement problem {src_problem_id!r}")
                if dst is None:
                    raise ValueError(f"unknown improvement problem {dst_problem_id!r}")
                src_id, dst_id = str(src["problem_id"]), str(dst["problem_id"])
                if src_id != dst_id:
                    if src["pipeline_id"] != dst["pipeline_id"]:
                        raise ValueError("cannot merge improvement problems across pipelines")
                    cursor.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}improvement_problems SET alias_of = %s WHERE problem_id = %s"
                        ),
                        (dst_id, src_id),
                    )
                    cursor.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}improvement_attempts SET problem_id = %s WHERE problem_id = %s"
                        ),
                        (dst_id, src_id),
                    )
                connection.commit()
            finally:
                self._close_cursor(cursor)

    def record_improvement_attempt(self, attempt: ImprovementAttempt) -> ImprovementAttempt:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                row = self._resolve_problem_row(cursor, attempt.problem_id)
                if row is None:
                    raise ValueError(f"unknown improvement problem {attempt.problem_id!r}")
                stored = attempt.model_copy(update={"problem_id": str(row["problem_id"])})
                cursor.execute(
                    self._sql(
                        "INSERT INTO {schema}.{prefix}improvement_attempts (attempt_id, problem_id, kind,"
                        " status, accepted, what, rationale, files, candidate_chunk_id, predicted, fixed,"
                        " missed, passed, total, mean_output_tokens, anchor_rate, anchor_output_tokens,"
                        " model, benchmark, note, created_at, resolved_at) VALUES (%s, %s, %s, %s, %s, %s,"
                        " %s, %s::jsonb, %s, %s::jsonb, %s::jsonb, %s::jsonb, %s, %s, %s, %s, %s, %s, %s,"
                        " %s, %s, %s)"
                    ),
                    (
                        stored.attempt_id, stored.problem_id, stored.kind, stored.status,
                        1 if stored.accepted else 0, stored.what, stored.rationale,
                        json.dumps(stored.files), stored.candidate_chunk_id,
                        json.dumps(stored.predicted), json.dumps(stored.fixed), json.dumps(stored.missed),
                        stored.passed, stored.total, stored.mean_output_tokens, stored.anchor_rate,
                        stored.anchor_output_tokens, stored.model, stored.benchmark, stored.note,
                        stored.created_at, stored.resolved_at,
                    ),
                )
                connection.commit()
            finally:
                self._close_cursor(cursor)
        return stored

    def update_improvement_attempt(self, attempt_id: str, **fields: Any) -> ImprovementAttempt:
        validate_attempt_fields(fields)
        sets: list[str] = []
        params: list[Any] = []
        for name, value in fields.items():
            if name in ATTEMPT_LIST_FIELDS:
                sets.append(f"{name} = %s::jsonb")
                params.append(json.dumps(list(value or [])))
                continue
            sets.append(f"{name} = %s")
            params.append((1 if value else 0) if name == "accepted" else value)
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                if sets:
                    cursor.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}improvement_attempts"
                            f" SET {', '.join(sets)} WHERE attempt_id = %s"
                        ),
                        (*params, attempt_id),
                    )
                cursor.execute(
                    self._sql("SELECT * FROM {schema}.{prefix}improvement_attempts WHERE attempt_id = %s"),
                    (attempt_id,),
                )
                row = self._fetchone(cursor)
                connection.commit()
            finally:
                self._close_cursor(cursor)
        if row is None:
            raise ValueError(f"unknown improvement attempt {attempt_id!r}")
        return self._row_to_attempt(row)

    def get_improvement_attempt(self, attempt_id: str) -> ImprovementAttempt | None:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql("SELECT * FROM {schema}.{prefix}improvement_attempts WHERE attempt_id = %s"),
                    (attempt_id,),
                )
                row = self._fetchone(cursor)
            finally:
                self._close_cursor(cursor)
        return self._row_to_attempt(row) if row is not None else None

    def list_improvement_attempts(
        self,
        *,
        problem_id: str | None = None,
        candidate_chunk_id: str | None = None,
        limit: int = 200,
    ) -> list[ImprovementAttempt]:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                clauses: list[str] = []
                params: list[Any] = []
                if problem_id is not None:
                    resolved = self._resolve_problem_row(cursor, problem_id)
                    clauses.append("problem_id = %s")
                    params.append(str(resolved["problem_id"]) if resolved is not None else problem_id)
                if candidate_chunk_id is not None:
                    clauses.append("candidate_chunk_id = %s")
                    params.append(candidate_chunk_id)
                where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
                cursor.execute(
                    self._sql(
                        f"SELECT * FROM {{schema}}.{{prefix}}improvement_attempts {where}"
                        " ORDER BY created_at, attempt_id LIMIT %s"
                    ),
                    (*params, max(1, int(limit))),
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
        return [self._row_to_attempt(r) for r in rows]

    def outcome_stats(
        self,
        *,
        chunk_ids: Sequence[str],
        model: str | None = None,
        exclude_chunk_ids: Sequence[str] = (),
        split: str | None = None,
    ) -> OutcomeStats:
        ids = list(dict.fromkeys(str(c) for c in chunk_ids))
        if not ids:
            return OutcomeStats(
                n=0, total_weight=0.0, success_weight=0.0, success_rate=None,
                mean_output_tokens=None, mean_turns=None,
            )
        # chunk_ids is stored as JSON text; jsonb_array_elements_text expands it
        # in SQL so every matching outcome counts (no row window).
        scope = (
            "EXISTS (SELECT 1 FROM jsonb_array_elements_text(o.chunk_ids::jsonb) j(value)"
            " WHERE j.value = ANY(%s))"
        )
        params: list[Any] = [ids]
        if model is not None:
            scope += " AND o.model = %s"
            params.append(model)
        if split is not None:
            scope += " AND o.split = %s"
            params.append(split)
        excluded = list(dict.fromkeys(str(c) for c in exclude_chunk_ids))
        if excluded:
            scope += (
                " AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements_text(o.chunk_ids::jsonb) x(value)"
                " WHERE x.value = ANY(%s))"
            )
            params.append(excluded)
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "SELECT COUNT(*) AS n, COALESCE(SUM(o.weight), 0.0) AS tw,"
                        " COALESCE(SUM(CASE WHEN o.success = 1 THEN o.weight ELSE 0 END), 0.0) AS sw,"
                        " AVG(o.output_tokens) AS mot, AVG(o.turns) AS mt"
                        f" FROM {{schema}}.{{prefix}}outcomes o WHERE {scope}"
                    ),
                    tuple(params),
                )
                agg = self._fetchone(cursor)
                cursor.execute(
                    self._sql(
                        "SELECT DISTINCT o.task AS task, o.success AS success"
                        f" FROM {{schema}}.{{prefix}}outcomes o WHERE o.task IS NOT NULL AND {scope}"
                    ),
                    tuple(params),
                )
                task_rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
        assert agg is not None
        total = float(agg["tw"])
        success = float(agg["sw"])
        return OutcomeStats(
            n=int(agg["n"]),
            total_weight=total,
            success_weight=success,
            success_rate=(success / total) if total > 0 else None,
            mean_output_tokens=float(agg["mot"]) if agg["mot"] is not None else None,
            mean_turns=float(agg["mt"]) if agg["mt"] is not None else None,
            tasks_succeeded=sorted({str(r["task"]) for r in task_rows if r["success"]}),
            tasks_failed=sorted({str(r["task"]) for r in task_rows if not r["success"]}),
        )

    def has_success_outcome(
        self, *, pipeline_id: str | None = None, task: str, slot: str | None = None
    ) -> bool:
        clauses = ["success = 1", "task = %s"]
        params: list[Any] = [task]
        if slot is not None:
            clauses.append("slot = %s")
            params.append(slot)
        if pipeline_id is not None:
            clauses.append("pipeline_id = %s")
            params.append(pipeline_id)
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "SELECT 1 FROM {schema}.{prefix}outcomes"
                        f" WHERE {' AND '.join(clauses)} LIMIT 1"
                    ),
                    tuple(params),
                )
                row = cursor.fetchone()
            finally:
                self._close_cursor(cursor)
        return row is not None

    def has_any_outcome(self, *, pipeline_id: str | None = None) -> bool:
        where = ""
        params: tuple[Any, ...] = ()
        if pipeline_id is not None:
            where = " WHERE pipeline_id = %s"
            params = (pipeline_id,)
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(f"SELECT 1 FROM {{schema}}.{{prefix}}outcomes{where} LIMIT 1"),
                    params,
                )
                row = cursor.fetchone()
            finally:
                self._close_cursor(cursor)
        return row is not None

    # ── typed decisions (spec 4h) ─────────────────────────────────────────

    _DECISION_COLUMNS = (
        "decision_id, schema_id, schema_version, slot, pipeline_id, agent_id,"
        " options, choice, probs, confidence, confidence_source, backend,"
        " state_hash, chunk_ids, turn_id, outcome_id, rationale, created_at"
    )

    @staticmethod
    def _decision_params(decision: DecisionRecord) -> tuple[object, ...]:
        return (
            decision.decision_id,
            decision.schema_id,
            decision.schema_version,
            decision.slot,
            decision.pipeline_id,
            decision.agent_id,
            json.dumps(decision.options),
            # JSON, not str(): a bool choice must come back a bool and an
            # object choice must come back a dict.
            json.dumps(decision.choice),
            json.dumps(decision.probs),
            decision.confidence,
            decision.confidence_source,
            decision.backend,
            decision.state_hash,
            json.dumps(decision.chunk_ids),
            decision.turn_id,
            decision.outcome_id,
            decision.rationale,
            decision.created_at,
        )

    @staticmethod
    def _row_to_decision(row: Sequence[Any]) -> DecisionRecord:
        return DecisionRecord(
            decision_id=str(row[0]),
            schema_id=str(row[1]),
            schema_version=int(row[2]),
            slot=str(row[3]),
            pipeline_id=row[4],
            agent_id=row[5],
            options=json.loads(row[6]) if row[6] else [],
            choice=json.loads(row[7]) if row[7] is not None else "",
            probs=json.loads(row[8]) if row[8] else {},
            confidence=float(row[9]),
            confidence_source=str(row[10]),
            backend=str(row[11]),
            state_hash=str(row[12] or ""),
            chunk_ids=json.loads(row[13]) if row[13] else [],
            turn_id=row[14],
            outcome_id=row[15],
            rationale=row[16],
            created_at=float(row[17]),
        )

    @staticmethod
    def _decision_filters(
        *,
        schema_id: str | None,
        slot: str | None,
        pipeline_id: str | None,
        backend: str | None,
        min_confidence: float,
    ) -> tuple[str, list[object]]:
        clauses = ["confidence >= %s"]
        params: list[object] = [float(min_confidence)]
        for column, value in (
            ("schema_id", schema_id),
            ("slot", slot),
            ("pipeline_id", pipeline_id),
            ("backend", backend),
        ):
            if value is not None:
                clauses.append(f"{column} = %s")
                params.append(value)
        return " AND ".join(clauses), params

    def record_decision_record(self, decision: DecisionRecord) -> bool:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        f"INSERT INTO {{schema}}.{{prefix}}decisions ({self._DECISION_COLUMNS})"
                        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
                        " ON CONFLICT (decision_id) DO UPDATE SET"
                        " outcome_id = EXCLUDED.outcome_id, confidence = EXCLUDED.confidence,"
                        " confidence_source = EXCLUDED.confidence_source"
                    ),
                    self._decision_params(decision),
                )
                connection.commit()
                return cursor.rowcount > 0
            finally:
                self._close_cursor(cursor)

    def get_decision(self, decision_id: str) -> DecisionRecord | None:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        f"SELECT {self._DECISION_COLUMNS} FROM {{schema}}.{{prefix}}decisions"
                        " WHERE decision_id = %s"
                    ),
                    (decision_id,),
                )
                row = cursor.fetchone()
            finally:
                self._close_cursor(cursor)
        return None if row is None else self._row_to_decision(row)

    def query_decisions(
        self,
        *,
        schema_id: str | None = None,
        slot: str | None = None,
        state_hash: str | None = None,
        pipeline_id: str | None = None,
        backend: str | None = None,
        min_confidence: float = 0.0,
        k: int = 5,
    ) -> list[DecisionRecord]:
        where, params = self._decision_filters(
            schema_id=schema_id,
            slot=slot,
            pipeline_id=pipeline_id,
            backend=backend,
            min_confidence=min_confidence,
        )
        if state_hash:
            order = (
                "ORDER BY CASE WHEN state_hash = %s THEN 0 ELSE 1 END,"
                " created_at DESC, confidence DESC"
            )
            order_params: list[object] = [state_hash]
        else:
            order = "ORDER BY created_at DESC, confidence DESC"
            order_params = []
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        f"SELECT {self._DECISION_COLUMNS} FROM {{schema}}.{{prefix}}decisions"
                        f" WHERE {where} {order} LIMIT %s"
                    ),
                    (*params, *order_params, max(1, int(k))),
                )
                rows = cursor.fetchall()
            finally:
                self._close_cursor(cursor)
        return [self._row_to_decision(row) for row in rows]

    def link_decision_outcome(self, decision_id: str, outcome_id: str) -> bool:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "UPDATE {schema}.{prefix}decisions SET outcome_id = %s"
                        " WHERE decision_id = %s"
                    ),
                    (outcome_id, decision_id),
                )
                connection.commit()
                return cursor.rowcount > 0
            finally:
                self._close_cursor(cursor)

    # ── task ledger (coordination primitives C, spec section 5) ───────────

    def _task_rows(self, cursor: Any, statement: task_sql.Statement) -> list[dict[str, Any]]:
        sql, params = statement
        cursor.execute(self._sql(sql), params)
        return self._fetchall(cursor)

    def expire_task_leases(
        self, pipeline_id: str | None = None, now: float | None = None
    ) -> list[TaskRecord]:
        now = time.time() if now is None else float(now)
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                rows = self._task_rows(cursor, task_sql.expire_stmt(now, pipeline_id, None))
            finally:
                self._close_cursor(cursor)
        return [task_sql.row_to_task(row) for row in rows]

    def create_task(self, task: TaskRecord) -> tuple[TaskRecord, bool]:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                rows = self._task_rows(cursor, task_sql.insert_stmt(task))
                if rows:
                    return task_sql.row_to_task(rows[0]), True
                assert task.dedupe_key is not None
                rows = self._task_rows(
                    cursor, task_sql.select_by_dedupe_stmt(task.pipeline_id, task.dedupe_key)
                )
            finally:
                self._close_cursor(cursor)
        return task_sql.row_to_task(rows[0]), False

    def claim_task(
        self,
        *,
        agent_id: str,
        task_id: str | None = None,
        pipeline_id: str | None = None,
        slot: str | None = None,
        lease_seconds: float = 300.0,
        now: float | None = None,
    ) -> TaskRecord | None:
        if task_id is None and pipeline_id is None:
            raise ValueError("claim_task requires task_id or pipeline_id")
        now = time.time() if now is None else float(now)
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                self._task_rows(cursor, task_sql.expire_stmt(now, pipeline_id, task_id))
                rows = self._task_rows(
                    cursor,
                    task_sql.claim_stmt(
                        agent_id=agent_id,
                        token=uuid4().hex,
                        now=now,
                        lease_seconds=lease_seconds,
                        task_id=task_id,
                        pipeline_id=pipeline_id,
                        slot=slot,
                    ),
                )
            finally:
                self._close_cursor(cursor)
        return task_sql.row_to_task(rows[0]) if rows else None

    def _task_owner_mutation(
        self,
        task_id: str,
        lease_token: str,
        now: float,
        mutation: tuple[str, tuple[Any, ...]],
    ) -> TaskOpResult:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                self._task_rows(cursor, task_sql.expire_stmt(now, None, task_id))
                rows = self._task_rows(
                    cursor,
                    task_sql.owner_update_stmt(
                        mutation[0], mutation[1], task_id=task_id, lease_token=lease_token, now=now
                    ),
                )
                if rows:
                    return TaskOpResult(
                        ok=True, task=task_sql.row_to_task(rows[0]), previous_status="claimed"
                    )
                current = self._task_rows(cursor, task_sql.select_stmt(task_id))
            finally:
                self._close_cursor(cursor)
        if not current:
            return TaskOpResult(ok=False, reason="not_found")
        task = task_sql.row_to_task(current[0])
        return TaskOpResult(ok=False, reason="lease_lost", task=task, previous_status=task.status)

    def heartbeat_task(
        self,
        task_id: str,
        lease_token: str,
        *,
        lease_seconds: float = 300.0,
        checkpoint_chunk_id: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        now = time.time() if now is None else float(now)
        return self._task_owner_mutation(
            task_id, lease_token, now, task_sql.heartbeat_set(now, lease_seconds, checkpoint_chunk_id)
        )

    def release_task(
        self,
        task_id: str,
        lease_token: str,
        *,
        error: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        now = time.time() if now is None else float(now)
        return self._task_owner_mutation(task_id, lease_token, now, task_sql.release_set(error))

    def complete_task(
        self,
        task_id: str,
        lease_token: str,
        *,
        status: TaskStatus,
        summary: str | None = None,
        result_chunk_ids: Sequence[str] | None = None,
        turn_id: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        if status not in ("done", "failed"):
            raise ValueError("complete_task status must be 'done' or 'failed'")
        now = time.time() if now is None else float(now)
        return self._task_owner_mutation(
            task_id,
            lease_token,
            now,
            task_sql.complete_set(status, summary, list(result_chunk_ids or []), turn_id),
        )

    def cancel_task(
        self,
        task_id: str,
        agent_id: str,
        *,
        reason: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        now = time.time() if now is None else float(now)
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                self._task_rows(cursor, task_sql.expire_stmt(now, None, task_id))
                current = self._task_rows(cursor, task_sql.select_stmt(task_id, for_update=True))
                if not current:
                    return TaskOpResult(ok=False, reason="not_found")
                before = task_sql.row_to_task(current[0])
                if before.created_by != agent_id:
                    return TaskOpResult(
                        ok=False, reason="not_allowed", task=before, previous_status=before.status
                    )
                if before.status not in ("open", "claimed"):
                    return TaskOpResult(
                        ok=False, reason="terminal", task=before, previous_status=before.status
                    )
                rows = self._task_rows(cursor, task_sql.cancel_stmt(task_id, reason, now))
            finally:
                self._close_cursor(cursor)
        return TaskOpResult(
            ok=True,
            task=task_sql.row_to_task(rows[0]),
            previous_status=before.status,
            previous_owner=before.owner,
        )

    def get_task(self, task_id: str, *, now: float | None = None) -> TaskRecord | None:
        now = time.time() if now is None else float(now)
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                self._task_rows(cursor, task_sql.expire_stmt(now, None, task_id))
                rows = self._task_rows(cursor, task_sql.select_stmt(task_id))
            finally:
                self._close_cursor(cursor)
        return task_sql.row_to_task(rows[0]) if rows else None

    def list_tasks(
        self,
        *,
        pipeline_id: str | None = None,
        status: TaskStatus | None = None,
        slot: str | None = None,
        owner: str | None = None,
        limit: int = 50,
        now: float | None = None,
    ) -> list[TaskRecord]:
        now = time.time() if now is None else float(now)
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                self._task_rows(cursor, task_sql.expire_stmt(now, pipeline_id, None))
                rows = self._task_rows(
                    cursor,
                    task_sql.list_stmt(
                        pipeline_id=pipeline_id, status=status, slot=slot, owner=owner, limit=limit
                    ),
                )
            finally:
                self._close_cursor(cursor)
        return [task_sql.row_to_task(row) for row in rows]

    def record_memo(
        self,
        signature: str,
        task: str,
        chunk_ids: list[str],
        result_summary: str | None = None,
        output_tokens_est: int | None = None,
    ) -> bool:
        if output_tokens_est is None:
            # No real token count available: estimate over the stored result.
            output_tokens_est = estimate_tokens(result_summary) if result_summary else 0
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        """
                        INSERT INTO {schema}.{prefix}memo_entries AS me
                            (signature, task, result_summary, chunk_ids, outcome, verified,
                             created_at, last_hit_at, hit_count, output_tokens_est)
                        VALUES (%s, %s, %s, %s, 0.0, 0, %s, 0.0, 0, %s)
                        ON CONFLICT (signature) DO UPDATE SET
                            task = EXCLUDED.task,
                            outcome = CASE WHEN me.result_summary IS NOT DISTINCT FROM EXCLUDED.result_summary
                                AND me.chunk_ids = EXCLUDED.chunk_ids THEN me.outcome ELSE 0.0 END,
                            verified = CASE WHEN me.result_summary IS NOT DISTINCT FROM EXCLUDED.result_summary
                                AND me.chunk_ids = EXCLUDED.chunk_ids THEN me.verified ELSE 0 END,
                            created_at = CASE WHEN me.result_summary IS NOT DISTINCT FROM EXCLUDED.result_summary
                                AND me.chunk_ids = EXCLUDED.chunk_ids THEN me.created_at ELSE EXCLUDED.created_at END,
                            result_summary = EXCLUDED.result_summary,
                            chunk_ids = EXCLUDED.chunk_ids,
                            output_tokens_est = EXCLUDED.output_tokens_est
                        """
                    ),
                    (
                        signature, task, result_summary, json.dumps(chunk_ids),
                        time.time(), max(0, int(output_tokens_est)),
                    ),
                )
                connection.commit()
                return cursor.rowcount > 0
            finally:
                self._close_cursor(cursor)

    def lookup_memo(self, signature: str) -> dict | None:
        """Look up a memo, unconditionally counting a hit if found and fresh.

        See ``BaseStore.lookup_memo`` for why callers that apply further
        usability gating should prefer ``peek_memo`` + ``record_memo_hit``/
        ``record_memo_miss`` instead.
        """
        memo = self.peek_memo(signature)
        if memo is None:
            self._bump_memo_miss()
            return None
        self.record_memo_hit(signature)
        return memo

    def peek_memo(self, signature: str) -> dict | None:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "SELECT * FROM {schema}.{prefix}memo_entries WHERE signature = %s"
                    ),
                    (signature,),
                )
                row = self._fetchone(cursor)
            finally:
                self._close_cursor(cursor)
        if row is None:
            return None
        max_age = self.config.memoization_max_age_hours if self.config is not None else 24
        age_seconds = time.time() - float(row["created_at"])
        if age_seconds > max_age * 3600:
            return None
        return dict(row)

    def record_memo_hit(self, signature: str) -> None:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "UPDATE {schema}.{prefix}memo_entries"
                        " SET hit_count = hit_count + 1, last_hit_at = %s"
                        " WHERE signature = %s"
                    ),
                    (time.time(), signature),
                )
                connection.commit()
            finally:
                self._close_cursor(cursor)

    def record_memo_miss(self) -> None:
        self._bump_memo_miss()

    def update_memo_outcome(
        self, signature: str, outcome: float, verified: bool = False, *,
        only_if: tuple[str | None, list[str]] | None = None,
    ) -> bool:
        matches, expected = "", ()  # type: tuple[str, tuple[str | None, ...]]
        if only_if is not None:
            matches = " AND result_summary IS NOT DISTINCT FROM %s AND chunk_ids = %s"
            expected = (only_if[0], json.dumps(only_if[1]))
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "UPDATE {schema}.{prefix}memo_entries"
                        " SET outcome = %s, verified = %s WHERE signature = %s" + matches
                    ),
                    (outcome, 1 if verified else 0, signature, *expected),
                )
                connection.commit()
                return cursor.rowcount > 0
            finally:
                self._close_cursor(cursor)

    def _bump_memo_miss(self) -> None:
        """Increment the S4.1 memoization miss counter."""
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "INSERT INTO {schema}.{prefix}memo_stats AS ms (stat_key, stat_value)"
                        " VALUES ('misses', 1)"
                        " ON CONFLICT (stat_key) DO UPDATE SET stat_value = ms.stat_value + 1"
                    )
                )
                connection.commit()
            finally:
                self._close_cursor(cursor)

    def memo_stats(self) -> dict[str, int]:
        """Aggregate memoization telemetry: hits, misses, entries, tokens saved.

        ``estimated_tokens_saved`` is an estimate: SUM(hit_count * output_tokens_est).
        """
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "SELECT COUNT(*) AS entry_count,"
                        " COALESCE(SUM(hit_count), 0) AS hits,"
                        " COALESCE(SUM(hit_count * output_tokens_est), 0) AS tokens_saved"
                        " FROM {schema}.{prefix}memo_entries"
                    )
                )
                row = self._fetchone(cursor)
                cursor.execute(
                    self._sql(
                        "SELECT stat_value FROM {schema}.{prefix}memo_stats"
                        " WHERE stat_key = 'misses'"
                    )
                )
                miss_row = self._fetchone(cursor)
            finally:
                self._close_cursor(cursor)
        return {
            "hits": int(row["hits"]) if row is not None else 0,
            "misses": int(miss_row["stat_value"]) if miss_row is not None else 0,
            "entry_count": int(row["entry_count"]) if row is not None else 0,
            "estimated_tokens_saved": int(row["tokens_saved"]) if row is not None else 0,
        }

    def drain_whispers(
        self,
        *,
        agent_id: str,
        pipeline_id: str | None = None,
        max_items: int = 3,
        min_confidence: float = 0.60,
    ) -> list[Whisper]:
        if self.coordination is None:
            raise NCPStoreUnavailableError(
                "pgvector whisper coordination requires Redis. Set NCP_REDIS_URL and ensure Redis is reachable."
            )
        threshold = self.config.whisper_min_author_reputation if self.config is not None else 0.0
        # CAP-T4: when reputation gating is enabled, peek first and acknowledge
        # only accepted whispers so low-reputation whispers are not dropped.
        if threshold > 0.0:
            peeked = self.coordination.peek_whispers(
                agent_id=agent_id,
                pipeline_id=pipeline_id,
                # The whole queue: rejected whispers stay queued, so any fixed
                # window could fill up with them and hide accepted ones.
                max_items=sys.maxsize,
                min_confidence=min_confidence,
            )
            if not peeked:
                return []
            authors = {w.from_agent for w in peeked}
            with self._connect() as connection:
                rep_data = self._load_reputation(connection, authors)
            accepted: list[Whisper] = []
            for w in peeked:
                result = rep_data.get(w.from_agent)
                score = (result[0] / (result[0] + result[1])) if result is not None else 0.5
                if score >= threshold:
                    accepted.append(w)
                    if len(accepted) >= max_items:
                        break
            if accepted:
                self.coordination.acknowledge_whispers(
                    [w.whisper_id for w in accepted], agent_id=agent_id
                )
            return accepted
        return self.coordination.drain_whispers(
            agent_id=agent_id,
            pipeline_id=pipeline_id,
            max_items=max_items,
            min_confidence=min_confidence,
        )

    def peek_whispers(
        self,
        *,
        agent_id: str,
        pipeline_id: str | None = None,
        max_items: int = 3,
        min_confidence: float = 0.60,
        task_ids: Sequence[str] | None = None,
        whisper_types: Sequence[str] | None = None,
    ) -> list[Whisper]:
        if self.coordination is None:
            raise NCPStoreUnavailableError(
                "pgvector whisper coordination requires Redis. Set NCP_REDIS_URL and ensure Redis is reachable."
            )
        return self.coordination.peek_whispers(
            agent_id=agent_id,
            pipeline_id=pipeline_id,
            max_items=max_items,
            min_confidence=min_confidence,
            task_ids=task_ids,
            whisper_types=whisper_types,
        )

    def get_whisper(self, whisper_id: str) -> Whisper | None:
        if self.coordination is None:
            return None
        return self.coordination.get_whisper(whisper_id)

    def acknowledge_whispers(self, whisper_ids: Sequence[str], *, agent_id: str | None = None) -> int:
        if self.coordination is None:
            raise NCPStoreUnavailableError(
                "pgvector whisper coordination requires Redis. Set NCP_REDIS_URL and ensure Redis is reachable."
            )
        return self.coordination.acknowledge_whispers(list(whisper_ids), agent_id=agent_id)

    def whisper_pending(self, whisper_id: str) -> bool:
        """Return True if the whisper is still queued (Redis when configured, else Postgres)."""
        if self.coordination is not None:
            return self.coordination.get_whisper(whisper_id) is not None
        now = time.time()
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "SELECT 1 FROM {schema}.{prefix}whispers"
                        " WHERE whisper_id = %s AND expires_at > %s"
                    ),
                    (whisper_id, now),
                )
                return self._fetchone(cursor) is not None
            finally:
                self._close_cursor(cursor)

    def get_chunks_by_ids(
        self, ids: Sequence[str], *, as_of: float | None = None
    ) -> list[SubconsciousChunk]:
        unique_ids = [cid for cid in dict.fromkeys(ids) if cid]
        if not unique_ids:
            return []
        now = time.time()
        rows: list[dict[str, Any]] = []
        with self._connect() as connection:
            for start in range(0, len(unique_ids), _IN_BATCH):
                batch = unique_ids[start:start + _IN_BATCH]
                placeholders = ",".join(["%s"] * len(batch))
                cursor = connection.cursor()
                try:
                    cursor.execute(
                        self._sql(
                            "SELECT * FROM {schema}.{prefix}chunks"
                            f" WHERE chunk_id IN ({placeholders})"
                            " AND chunk_id NOT IN (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                            " AND (expiry IS NULL OR expiry > %s)"
                        ),
                        (*batch, now),
                    )
                    rows.extend(self._fetchall(cursor))
                finally:
                    self._close_cursor(cursor)
            rows = self._apply_bitemporal_filter(connection, rows, as_of=as_of)
        return [self._row_to_chunk(row) for row in rows]

    def get_chunk_records_by_ids(self, ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        unique_ids = [cid for cid in dict.fromkeys(ids) if cid]
        if not unique_ids:
            return {}
        with self._connect() as connection:
            return (self._chunk_records(connection, unique_ids))[0]

    def get_chunk_records_and_witness(
        self, ids: Sequence[str], project: str
    ) -> tuple[dict[str, dict[str, Any]], str | None]:
        unique_ids = [cid for cid in dict.fromkeys(ids) if cid]
        if not unique_ids:
            return {}, self.get_sidecar_witness(project)
        with self._connect() as connection:
            return self._chunk_records(connection, unique_ids, project)

    def _chunk_records(
        self, connection: Any, unique_ids: list[str], project: str | None = None
    ) -> tuple[dict[str, dict[str, Any]], str | None]:
        """The records, and the witness record of ``project`` if one is named."""
        record: str | None = None
        out: dict[str, dict[str, Any]] = {}
        tombstoned_ids: set[str] = set()
        rows: list[dict[str, Any]] = []
        for offset in range(0, len(unique_ids), 500):
            batch = unique_ids[offset : offset + 500]
            placeholders = ",".join(["%s"] * len(batch))
            cursor = connection.cursor()
            try:
                statement, params = tombstones_statement(batch, project if offset == 0 else None)
                cursor.execute(self._sql(statement), params)
                for r in self._fetchall(cursor):
                    if r["kind"] == "witness":
                        record = str(r["value"])
                    else:
                        tombstoned_ids.add(str(r["value"]))
                cursor.execute(
                    self._sql(
                        f"SELECT * FROM {{schema}}.{{prefix}}chunks"
                        f" WHERE chunk_id IN ({placeholders})"
                    ),
                    tuple(batch),
                )
                rows.extend(self._fetchall(cursor))
            finally:
                self._close_cursor(cursor)
        for row in rows:
            chunk = self._row_to_chunk(row)
            out[chunk.chunk_id] = {
                "chunk": chunk,
                "tombstoned": chunk.chunk_id in tombstoned_ids,
                "created_at": float(row["created_at"]),
            }
        for cid in tombstoned_ids:
            out.setdefault(cid, {"chunk": None, "tombstoned": True})
        return out, record

    def get_chunk_copies(self, ids: Sequence[str]) -> list[str]:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "SELECT chunk_id FROM {schema}.{prefix}chunks WHERE meta->>'raw_ref' = ANY(%s) ORDER BY chunk_id"
                    ),
                    (list(ids),),
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
        return [str(row["chunk_id"]) for row in rows]

    def get_chunk_aliases_for(self, ids: Sequence[str]) -> dict[str, str]:
        unique_ids = [cid for cid in dict.fromkeys(ids) if cid]
        if not unique_ids:
            return {}
        from ncp.stores.calibration import MAX_ALIAS_DEPTH
        aliases: dict[str, str] = {}
        with self._connect() as connection:
            frontier = list(unique_ids)
            seen: set[str] = set()
            for _ in range(MAX_ALIAS_DEPTH):
                if not frontier:
                    break
                seen.update(frontier)
                ph = ",".join(["%s"] * len(frontier))
                cursor = connection.cursor()
                try:
                    cursor.execute(
                        self._sql(
                            f"SELECT alias_id, target_id"
                            f" FROM {{schema}}.{{prefix}}chunk_aliases"
                            f" WHERE alias_id IN ({ph})"
                        ),
                        tuple(frontier),
                    )
                    rows = self._fetchall(cursor)
                finally:
                    self._close_cursor(cursor)
                next_frontier: list[str] = []
                for row in rows:
                    loser = str(row["alias_id"])
                    keeper = str(row["target_id"])
                    aliases[loser] = keeper
                    if keeper not in seen:
                        next_frontier.append(keeper)
                frontier = next_frontier
        return aliases

    def get_working_zone(
        self,
        *,
        pipeline_id: str | None = None,
        layer: str | None = None,
        as_of: float | None = None,
    ) -> Sequence[SubconsciousChunk]:
        with self._connect() as connection:
            rows = self._load_query_rows(
                connection,
                layer=layer,
                pipeline_id=pipeline_id,
                scope=None,
                zone="working",
                as_of=as_of,
            )
        return [self._row_to_chunk(row) for row in rows]

    def log_turn_record(self, record: TurnRecord) -> None:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                # They belong to the text this replaces.
                cursor.execute(self._sql(_DROP_TURN_SOURCES), (record.turn_id,))
                cursor.execute(
                    self._sql(
                        """
                        INSERT INTO {schema}.{prefix}turn_records (
                            turn_id, agent_id, pipeline_id, task, slot, result, result_full, created_at, expires_at
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (turn_id) DO UPDATE SET
                            agent_id = EXCLUDED.agent_id,
                            pipeline_id = EXCLUDED.pipeline_id,
                            task = EXCLUDED.task,
                            slot = EXCLUDED.slot,
                            result = EXCLUDED.result,
                            result_full = EXCLUDED.result_full,
                            created_at = EXCLUDED.created_at,
                            expires_at = EXCLUDED.expires_at
                        """
                    ),
                    (
                        record.turn_id,
                        record.agent_id,
                        record.pipeline_id,
                        record.task,
                        record.slot,
                        record.result,
                        record.result_full,
                        record.created_at,
                        record.expires_at,
                    ),
                )
            finally:
                self._close_cursor(cursor)

    def resolve_recent_ref(self, ref: str) -> TurnRecord | None:
        if not ref.startswith("r:sub/"):
            return None
        turn_id = ref.split("/", 1)[1]
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql("SELECT * FROM {schema}.{prefix}turn_records WHERE turn_id = %s"),
                    (turn_id,),
                )
                row = self._fetchone(cursor)
            finally:
                self._close_cursor(cursor)
        return None if row is None else TurnRecord(**row)

    def recent_turns(self, *, pipeline_id: str | None, limit: int = 20) -> list[TurnRecord]:
        """CAP-T5/Sprint 5d parity: most recent turn records, oldest-first.

        Mirrors ``SQLiteStore.recent_turns`` exactly: most-recent ``limit``
        rows for the pipeline (or pipeline_id IS NULL), returned oldest-first
        so callers can feed them straight into computed drift.
        """
        capped_limit = max(0, int(limit))
        if capped_limit == 0:
            return []
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                if pipeline_id is None:
                    cursor.execute(
                        self._sql(
                            "SELECT * FROM {schema}.{prefix}turn_records"
                            " WHERE pipeline_id IS NULL ORDER BY created_at DESC LIMIT %s"
                        ),
                        (capped_limit,),
                    )
                else:
                    cursor.execute(
                        self._sql(
                            "SELECT * FROM {schema}.{prefix}turn_records"
                            " WHERE pipeline_id = %s ORDER BY created_at DESC LIMIT %s"
                        ),
                        (pipeline_id, capped_limit),
                    )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
        records = [TurnRecord(**row) for row in rows]
        records.reverse()
        return records

    def log_cost(self, *, agent_id: str, response: NCPResponse) -> None:
        self.log_cost_raw(
            agent_id=agent_id,
            model=response.model,
            input_tokens=response.input_tokens,
            output_tokens=response.output_tokens,
            cost_usd=response.cost_usd,
            pipeline_id=response.pipeline_id,
            turn_id=response.turn_id,
            latency_ms=response.latency_ms,
        )

    def log_cost_raw(
        self,
        *,
        agent_id: str,
        model: str,
        input_tokens: int,
        output_tokens: int,
        cost_usd: float,
        pipeline_id: str | None = None,
        turn_id: str,
        latency_ms: int = 0,
    ) -> None:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        """
                        INSERT INTO {schema}.{prefix}cost_log (
                            turn_id, pipeline_id, agent_id, model, input_tokens, output_tokens,
                            cache_read_tokens, cost_usd, latency_ms, logged_at
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (turn_id) DO UPDATE SET
                            pipeline_id = EXCLUDED.pipeline_id,
                            agent_id = EXCLUDED.agent_id,
                            model = EXCLUDED.model,
                            input_tokens = EXCLUDED.input_tokens,
                            output_tokens = EXCLUDED.output_tokens,
                            cache_read_tokens = EXCLUDED.cache_read_tokens,
                            cost_usd = EXCLUDED.cost_usd,
                            latency_ms = EXCLUDED.latency_ms,
                            logged_at = EXCLUDED.logged_at
                        """
                    ),
                    (
                        turn_id,
                        pipeline_id,
                        agent_id,
                        model,
                        input_tokens,
                        output_tokens,
                        0,
                        cost_usd,
                        latency_ms,
                        time.time(),
                    ),
                )
            finally:
                self._close_cursor(cursor)

    def log_embedding_cost(
        self,
        *,
        pipeline_id: str | None,
        op: str,
        text: str,
    ) -> None:
        """Record one embedding-adapter call for cost visibility (Finding 3).

        Best-effort only: this sits directly on the write()/query() hot path
        next to the real ``embed()`` call, so a logging failure here must
        never be able to break the actual write or query.
        """
        try:
            char_count = len(text)
            estimated_tokens = estimate_tokens(text)
            with self._connect() as connection:
                cursor = connection.cursor()
                try:
                    cursor.execute(
                        self._sql(
                            """
                            INSERT INTO {schema}.{prefix}embedding_cost_log (
                                pipeline_id, op, char_count, estimated_tokens, logged_at
                            ) VALUES (%s, %s, %s, %s, %s)
                            """
                        ),
                        (pipeline_id, op, char_count, estimated_tokens, time.time()),
                    )
                finally:
                    self._close_cursor(cursor)
        except Exception:
            pass

    def embedding_cost_summary(
        self,
        *,
        pipeline_id: str | None = None,
    ) -> dict[str, object]:
        """Return aggregate embedding-adapter call stats, analogous to cost_summary()."""
        try:
            with self._connect() as connection:
                cursor = connection.cursor()
                try:
                    statement = (
                        "SELECT "
                        "COUNT(*) AS entry_count, "
                        "COALESCE(SUM(char_count), 0) AS char_count_total, "
                        "COALESCE(SUM(estimated_tokens), 0) AS estimated_tokens_total "
                        f"FROM {self._table_name('embedding_cost_log')}"
                    )
                    params: tuple[object, ...] = ()
                    if pipeline_id is not None:
                        statement += " WHERE pipeline_id = %s"
                        params = (pipeline_id,)
                    cursor.execute(statement, params)
                    total_row = self._fetchone(cursor)
                finally:
                    self._close_cursor(cursor)

                cursor = connection.cursor()
                try:
                    statement = (
                        "SELECT op, COUNT(*) AS calls, "
                        "COALESCE(SUM(estimated_tokens), 0) AS estimated_tokens_total "
                        f"FROM {self._table_name('embedding_cost_log')}"
                    )
                    params = ()
                    if pipeline_id is not None:
                        statement += " WHERE pipeline_id = %s"
                        params = (pipeline_id,)
                    statement += " GROUP BY op ORDER BY op ASC"
                    cursor.execute(statement, params)
                    by_op_rows = self._fetchall(cursor)
                finally:
                    self._close_cursor(cursor)
        except Exception:
            return {
                "summary": {"entry_count": 0, "char_count_total": 0, "estimated_tokens_total": 0},
                "by_op": [],
            }

        if total_row is None:
            return {
                "summary": {"entry_count": 0, "char_count_total": 0, "estimated_tokens_total": 0},
                "by_op": [],
            }
        return {
            "summary": {
                "entry_count": int(total_row["entry_count"]),
                "char_count_total": int(total_row["char_count_total"]),
                "estimated_tokens_total": int(total_row["estimated_tokens_total"]),
            },
            "by_op": [
                {
                    "op": str(row["op"]),
                    "calls": int(row["calls"]),
                    "estimated_tokens_total": int(row["estimated_tokens_total"]),
                }
                for row in by_op_rows
            ],
        }

    def log_drift_history(self, *, session_id: str, turn: int, drift_score: float) -> None:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        """
                        INSERT INTO {schema}.{prefix}drift_history (session_id, turn, drift_score, ts)
                        VALUES (%s, %s, %s, %s)
                        """
                    ),
                    (session_id, turn, drift_score, time.time()),
                )
            finally:
                self._close_cursor(cursor)

    def resolve_identity(
        self,
        agent_id: str,
        *,
        pipeline_id: str | None = None,
        signature: str | None = None,
        content: str | None = None,
    ) -> str:
        if signature is not None and content is not None:
            from ncp.identity import canonical_authorship_payload

            payload = canonical_authorship_payload(agent_id, content, pipeline_id)
            if self.verify_authorship(agent_id, payload, signature):
                return agent_id
        return agent_id

    def verify_authorship(
        self, identity_id: str, payload: bytes | str, signature: str
    ) -> bool:
        """Verify a signature for ``identity_id``; False if unknown or revoked."""

        from ncp.identity import verify_signature

        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "SELECT public_key, revoked_at FROM {schema}.{prefix}identities"
                        " WHERE identity_id = %s"
                    ),
                    (identity_id,),
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
        if not rows:
            return False
        row = rows[0]
        if row.get("revoked_at") is not None:
            return False
        return verify_signature(str(row["public_key"]), payload, signature)

    def register_identity(
        self,
        *,
        identity_id: str,
        public_key: str,
        label: str | None,
        alg: str = "ed25519",
    ) -> None:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        """
                        INSERT INTO {schema}.{prefix}identities
                            (identity_id, public_key, alg, label, created_at, revoked_at)
                        VALUES (%s, %s, %s, %s, %s, NULL)
                        ON CONFLICT(identity_id) DO UPDATE SET
                            public_key = EXCLUDED.public_key,
                            alg = EXCLUDED.alg,
                            label = EXCLUDED.label
                        """
                    ),
                    (identity_id, public_key, alg, label, time.time()),
                )
            finally:
                self._close_cursor(cursor)

    def list_identities(self) -> list[dict[str, object]]:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        """
                        SELECT identity_id, public_key, alg, label, created_at, revoked_at
                        FROM {schema}.{prefix}identities
                        ORDER BY created_at DESC
                        """
                    )
                )
                return self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)

    def revoke_identity(self, identity_id: str) -> bool:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        """
                        UPDATE {schema}.{prefix}identities
                        SET revoked_at = %s
                        WHERE identity_id = %s AND revoked_at IS NULL
                        """
                    ),
                    (time.time(), identity_id),
                )
                return int(getattr(cursor, "rowcount", 0)) > 0
            finally:
                self._close_cursor(cursor)

    def list_reputation(self, *, top: int = 20) -> list[dict[str, object]]:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        """
                        SELECT r.identity_id, i.label, r.alpha, r.beta, r.obs_count, r.last_updated
                        FROM {schema}.{prefix}reputation r
                        LEFT JOIN {schema}.{prefix}identities i ON i.identity_id = r.identity_id
                        ORDER BY (r.alpha / (r.alpha + r.beta)) DESC, r.obs_count DESC
                        LIMIT %s
                        """
                    ),
                    (top,),
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)

        result: list[dict[str, object]] = []
        for row in rows:
            alpha = float(row["alpha"])
            beta = float(row["beta"])
            obs_count = int(row["obs_count"])
            result.append(
                {
                    "identity_id": str(row["identity_id"]),
                    "label": row["label"],
                    "alpha": alpha,
                    "beta": beta,
                    "score": alpha / (alpha + beta),
                    "confidence": obs_count / (obs_count + self.reputation_confidence_k),
                    "obs_count": obs_count,
                    "last_updated": float(row["last_updated"]),
                }
            )
        return result

    def log_conscious(self, conscious: ConsciousBlock, *, snapshot_hash: str) -> None:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        """
                        INSERT INTO {schema}.{prefix}conscious_log (
                            agent_id, pipeline_id, snapshot_hash, snapshot_json, logged_at
                        ) VALUES (%s, %s, %s, %s, %s)
                        """
                    ),
                    (
                        conscious.agent_id,
                        conscious.pipeline_id,
                        snapshot_hash,
                        conscious.model_dump_json(),
                        time.time(),
                    ),
                )
            finally:
                self._close_cursor(cursor)

    def load_latest_conscious(self, *, pipeline_id: str | None, agent_id: str) -> ConsciousBlock | None:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                if pipeline_id is None:
                    cursor.execute(
                        self._sql(
                            """
                            SELECT snapshot_json FROM {schema}.{prefix}conscious_log
                            WHERE agent_id = %s AND pipeline_id IS NULL
                            ORDER BY logged_at DESC
                            LIMIT 1
                            """
                        ),
                        (agent_id,),
                    )
                else:
                    cursor.execute(
                        self._sql(
                            """
                            SELECT snapshot_json FROM {schema}.{prefix}conscious_log
                            WHERE agent_id = %s AND pipeline_id = %s
                            ORDER BY logged_at DESC
                            LIMIT 1
                            """
                        ),
                        (agent_id, pipeline_id),
                    )
                row = self._fetchone(cursor)
            finally:
                self._close_cursor(cursor)
        if row is None:
            return None
        payload = row["snapshot_json"]
        try:
            if isinstance(payload, str):
                return ConsciousBlock.model_validate_json(payload)
            return ConsciousBlock.model_validate(payload)
        except ValueError:
            return None

    def get_pipeline_goal_versions(
        self,
        *,
        pipeline_id: str,
        current_agent: str | None = None,
    ) -> dict[str, int]:
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        """
                        SELECT agent_id, snapshot_json FROM {schema}.{prefix}conscious_log
                        WHERE pipeline_id = %s
                        ORDER BY logged_at DESC
                        """
                    ),
                    (pipeline_id,),
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
        versions: dict[str, int] = {}
        seen_agents: set[str] = set()
        for row in rows:
            agent = str(row["agent_id"])
            if agent in seen_agents:
                continue
            if current_agent is not None and agent == current_agent:
                continue
            seen_agents.add(agent)
            try:
                payload = row["snapshot_json"]
                if isinstance(payload, str):
                    snapshot = json.loads(payload)
                elif isinstance(payload, dict):
                    snapshot = payload
                else:
                    continue
                versions[agent] = int(snapshot.get("goal_version", 1))
            except (json.JSONDecodeError, TypeError, ValueError):
                continue
        return versions

    def consolidate(
        self,
        *,
        pipeline_id: str | None = None,
        dry_run: bool = False,
        similarity_threshold: float = 0.65,
        trust_floor: float = 0.10,
    ) -> ConsolidationReport:
        started = time.monotonic()
        report = ConsolidationReport(dry_run=dry_run, pipeline_id=pipeline_id)

        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                if not dry_run:
                    cursor.execute(
                        "SELECT pg_advisory_xact_lock(%s)",
                        (consolidation_lock_key(self.schema, self.table_prefix),),
                    )
                if pipeline_id is not None:
                    cursor.execute(
                        self._sql(
                            "SELECT * FROM {schema}.{prefix}chunks"
                            " WHERE chunk_id NOT IN (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                            " AND pipeline_id = %s"
                        ),
                        (pipeline_id,),
                    )
                else:
                    cursor.execute(
                        self._sql(
                            "SELECT * FROM {schema}.{prefix}chunks"
                            " WHERE chunk_id NOT IN (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                        )
                    )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)

            all_chunks = [self._row_to_chunk(row) for row in rows]
            now = time.time()
            unexpired = [c for c in all_chunks if c.expiry is None or c.expiry > now]
            report.skipped += len(all_chunks) - len(unexpired)
            all_chunks = unexpired
            # Historical (superseded / expired) versions are never merge candidates.
            all_chunks, historical = split_current_and_historical(all_chunks, now=now)
            report.skipped += len(historical)
            exempt_skill_ids = registered_skill_chunk_ids(
                (c.chunk_id, c.conditions) for c in all_chunks if c.src == "skill_ref"
            )
            protected_ids = {
                c.chunk_id
                for c in all_chunks
                if c.src == "user_verified" or c.chunk_id in exempt_skill_ids
            }
            eligible = [c for c in all_chunks if c.base_trust >= trust_floor]
            report.skipped += len(all_chunks) - len(eligible)
            clusters = cluster_by_tags(eligible)
            report.clusters_scanned = len(clusters)

            for cluster in clusters:
                candidates = find_merge_candidates(cluster, similarity_threshold=similarity_threshold)
                for keeper, losers in candidates:
                    group = [keeper, *losers]
                    protected_in_group = [c for c in group if c.chunk_id in protected_ids]
                    if protected_in_group:
                        if keeper.chunk_id not in protected_ids:
                            keeper = max(
                                protected_in_group,
                                key=lambda c: (
                                    1 if c.src == "user_verified" else 0,
                                    c.base_trust,
                                    -c.age_seconds,
                                ),
                            )
                        losers = [
                            c
                            for c in group
                            if c.chunk_id != keeper.chunk_id and c.chunk_id not in protected_ids
                        ]
                        report.skipped += sum(1 for c in protected_in_group if c.chunk_id != keeper.chunk_id)
                        if not losers:
                            report.skipped += 1
                            continue
                    loser_ids = [c.chunk_id for c in losers]
                    report.merge_log.append({
                        "kept": keeper.chunk_id,
                        "merged": loser_ids,
                        "layer": keeper.layer,
                        "zone": keeper.zone,
                        "pipeline_id": keeper.pipeline_id,
                    })
                    if not dry_run:
                        cursor = connection.cursor()
                        try:
                            prior_supersedes = parse_supersedes_ids(keeper.supersedes)
                            merged_supersedes = list(dict.fromkeys([*prior_supersedes, *loser_ids]))
                            supersedes_json = json.dumps(merged_supersedes)
                            new_gen = keeper.generation + 1
                            dissenters: dict[str, set[str]] = {}
                            for cid in [keeper.chunk_id, *loser_ids]:
                                cursor.execute(
                                    self._sql(
                                        "SELECT identity_id FROM {schema}.{prefix}dissent_log WHERE chunk_id = %s"
                                    ),
                                    (cid,),
                                )
                                dissenters[cid] = {str(r["identity_id"]) for r in self._fetchall(cursor)}
                            total_dissent = merged_dissent_count(
                                {c.chunk_id: c.dissent_count for c in (keeper, *losers)}, dissenters
                            )
                            if keeper.caused_by in loser_ids:
                                # A deleted source must not stay referenced by its keeper.
                                cursor.execute(
                                    self._sql(
                                        "UPDATE {schema}.{prefix}chunks SET caused_by = NULL WHERE chunk_id = %s"
                                    ),
                                    (keeper.chunk_id,),
                                )
                            total_retrieval = keeper.retrieval_count + sum(c.retrieval_count for c in losers)
                            rederived: list[str] = []
                            for loser_id in loser_ids:
                                cursor.execute(
                                    self._sql("DELETE FROM {schema}.{prefix}chunks WHERE chunk_id = %s"),
                                    (loser_id,),
                                )
                                # Repoint historical rows so version chains never dangle.
                                cursor.execute(
                                    self._sql(
                                        "UPDATE {schema}.{prefix}chunks"
                                        " SET superseded_by = %s WHERE superseded_by = %s"
                                    ),
                                    (keeper.chunk_id, loser_id),
                                )
                                rederived += [
                                    child
                                    for child in self._derivation_children(connection, loser_id)
                                    if child != keeper.chunk_id
                                ]
                                cursor.execute(
                                    self._sql(
                                        "UPDATE {schema}.{prefix}chunk_edges AS c SET dst_chunk_id = %s"
                                        " WHERE c.dst_chunk_id = %s AND c.src_chunk_id != %s"
                                        " AND c.edge_type IN ('caused_by', 'derived_from')"
                                        " AND NOT EXISTS (SELECT 1 FROM {schema}.{prefix}chunk_edges AS e"
                                        " WHERE e.src_chunk_id = c.src_chunk_id"
                                        " AND e.edge_type = c.edge_type AND e.dst_chunk_id = %s)"
                                    ),
                                    (keeper.chunk_id, loser_id, keeper.chunk_id, keeper.chunk_id),
                                )
                                cursor.execute(
                                    self._sql(
                                        "DELETE FROM {schema}.{prefix}chunk_edges"
                                        " WHERE dst_chunk_id = %s"
                                        " AND edge_type IN ('caused_by', 'derived_from')"
                                    ),
                                    (loser_id,),
                                )
                                # Dissent history follows the content, so a dissenter
                                # cannot penalise the keeper a second time.
                                if dissenters[loser_id]:
                                    cursor.execute(
                                        self._sql(
                                            "INSERT INTO {schema}.{prefix}dissent_log (chunk_id, identity_id, created_at)"
                                            " SELECT %s, identity_id, created_at FROM {schema}.{prefix}dissent_log"
                                            " WHERE chunk_id = %s ON CONFLICT DO NOTHING"
                                        ),
                                        (keeper.chunk_id, loser_id),
                                    )
                                    cursor.execute(
                                        self._sql("DELETE FROM {schema}.{prefix}dissent_log WHERE chunk_id = %s"),
                                        (loser_id,),
                                    )
                                cursor.execute(
                                    self._sql(
                                        "UPDATE {schema}.{prefix}chunks"
                                        " SET caused_by = %s WHERE caused_by = %s AND chunk_id != %s"
                                    ),
                                    (keeper.chunk_id, loser_id, keeper.chunk_id),
                                )
                                cursor.execute(
                                    self._sql(
                                        "INSERT INTO {schema}.{prefix}tombstones (chunk_id, forward_ref, tombstoned_at, expires_at)"
                                        " VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING"
                                    ),
                                    (loser_id, keeper.chunk_id, time.time(), time.time() + 86400),
                                )
                                # Durable (unlike the expiring tombstone): lets outcome
                                # feedback recorded against the loser credit the keeper.
                                validate_chunk_alias(loser_id, keeper.chunk_id, EQUIVALENT_CONSOLIDATION)
                                cursor.execute(
                                    self._sql(
                                        "INSERT INTO {schema}.{prefix}chunk_aliases"
                                        " (alias_id, target_id, reason, pipeline_id, created_at)"
                                        " VALUES (%s, %s, %s, %s, %s)"
                                        " ON CONFLICT (alias_id) DO UPDATE SET target_id = EXCLUDED.target_id,"
                                        " reason = EXCLUDED.reason, pipeline_id = EXCLUDED.pipeline_id,"
                                        " created_at = EXCLUDED.created_at"
                                    ),
                                    (loser_id, keeper.chunk_id, EQUIVALENT_CONSOLIDATION, keeper.pipeline_id, time.time()),
                                )
                            cursor.execute(
                                self._sql(
                                    "UPDATE {schema}.{prefix}chunks SET generation = %s, supersedes = %s,"
                                    " dissent_count = %s, retrieval_count = %s WHERE chunk_id = %s"
                                ),
                                (new_gen, supersedes_json, total_dissent, total_retrieval, keeper.chunk_id),
                            )
                            self._reclamp_derivation_for_chunks(connection, rederived)
                        finally:
                            self._close_cursor(cursor)
                    report.merged += 1
                    report.tombstoned += len(loser_ids)

                report.skipped += sum(
                    1 for c in cluster
                    if not any(
                        c.chunk_id == k.chunk_id or c.chunk_id in [m.chunk_id for m in ls]
                        for k, ls in candidates
                    )
                )

        if not dry_run and report.merged > 0:
            self._emit_consolidation_whisper(pipeline_id=pipeline_id)

        report.duration_seconds = time.monotonic() - started
        return report

    def calibrate(
        self,
        *,
        pipeline_id: str | None = None,
        chunk_id: str | None = None,
        trust: float | None = None,
        dry_run: bool = False,
        decay_factor: float = 0.85,
        recency_half_life_seconds: float = 14400,
        feedback_mode: bool = False,
        feedback_weight: float = 0.15,
        propagation_factor: float = 0.5,
        dissent_weight: float = 0.2,
        propagation_max_hops: int = 1,
        outcome_step: float = 1.0,
    ) -> CalibrationReport:
        """Re-score base_trust on live chunks.

        Manual mode: chunk_id + trust sets a specific chunk's base_trust directly.
        Batch mode: pipeline_id applies decay to eligible chunks.
        Feedback mode: applies a net trust delta per chunk (retrieval boost minus
        dissent penalty) and propagates a fraction (``propagation_factor``) of it
        up to ``propagation_max_hops`` hops along ``caused_by`` ancestry (default
        1 hop, matching legacy behavior).
        """
        started = time.monotonic()
        report = CalibrationReport(dry_run=dry_run, pipeline_id=pipeline_id)

        if chunk_id is not None:
            # --- Manual pinpoint override ---
            if trust is None:
                raise ValueError("trust is required when chunk_id is provided")
            if not 0.0 <= trust <= 1.0:
                raise ValueError("trust must be between 0.0 and 1.0")
            with self._connect() as connection:
                cursor = connection.cursor()
                try:
                    cursor.execute(
                        self._sql(
                            "SELECT chunk_id, base_trust, src FROM {schema}.{prefix}chunks"
                            " WHERE chunk_id = %s AND chunk_id NOT IN"
                            " (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                        ),
                        (chunk_id,),
                    )
                    row = self._fetchone(cursor)
                finally:
                    self._close_cursor(cursor)

                if row is None:
                    report.skipped += 1
                    report.duration_seconds = time.monotonic() - started
                    return report

                old_trust = float(row["base_trust"])
                report.change_log.append({
                    "chunk_id": chunk_id,
                    "old_trust": old_trust,
                    "new_trust": trust,
                    "reason": "manual_override",
                })
                if not dry_run:
                    cursor = connection.cursor()
                    try:
                        cursor.execute(
                            self._sql(
                                "UPDATE {schema}.{prefix}chunks SET base_trust = %s WHERE chunk_id = %s"
                            ),
                            (trust, chunk_id),
                        )
                        updated = int(getattr(cursor, "rowcount", 0)) > 0
                    finally:
                        self._close_cursor(cursor)
                    if updated:
                        report.adjusted += 1
                    else:
                        report.skipped += 1
                else:
                    report.adjusted += 1
        else:
            # --- Batch decay mode ---
            now = time.time()
            cutoff_age = recency_half_life_seconds

            with self._connect() as connection:
                cursor = connection.cursor()
                try:
                    if not dry_run:
                        # Serialize writing calibrations per store: two concurrent
                        # passes would both read the same unapplied outcomes and
                        # retrieval counts and double-count them into reputation.
                        # Released at commit; taken before any read so the pass
                        # sees the previous pass's committed state.
                        cursor.execute("SELECT pg_advisory_xact_lock(%s)", (self._calibration_lock_key(),))
                    if pipeline_id is not None:
                        cursor.execute(
                            self._sql(
                                "SELECT chunk_id, base_trust, src, written_by, generation, created_at,"
                                " retrieval_count, caused_by, dissent_count, pipeline_id,"
                                " CASE WHEN src = 'skill_ref' THEN conditions END AS skill_conditions"
                                " FROM {schema}.{prefix}chunks"
                                " WHERE chunk_id NOT IN (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                                " AND pipeline_id = %s"
                            ),
                            (pipeline_id,),
                        )
                    else:
                        cursor.execute(
                            self._sql(
                                "SELECT chunk_id, base_trust, src, written_by, generation, created_at,"
                                " retrieval_count, caused_by, dissent_count, pipeline_id,"
                                " CASE WHEN src = 'skill_ref' THEN conditions END AS skill_conditions"
                                " FROM {schema}.{prefix}chunks"
                                " WHERE chunk_id NOT IN (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                            )
                        )
                    rows = self._fetchall(cursor)
                finally:
                    self._close_cursor(cursor)

                # R9: user-registered skills are never batch-decayed.
                exempt_skill_ids = registered_skill_chunk_ids(
                    (str(r["chunk_id"]), r["skill_conditions"])
                    for r in rows
                    if r.get("skill_conditions")
                )
                updates: list[tuple[float, str]] = []
                feedback_rows: list[FeedbackRow] = []
                chunk_author: dict[str, str] = {}
                consumed_feedback_ids: list[str] = []
                for row in rows:
                    cid = str(row["chunk_id"])
                    src = str(row["src"])
                    base_trust = float(row["base_trust"])
                    generation = int(row["generation"])
                    age_seconds = max(0.0, now - float(row["created_at"]))
                    rc = int(row["retrieval_count"]) if row["retrieval_count"] is not None else 0

                    if src == "user_verified":
                        report.protected += 1
                        continue

                    if not feedback_mode:
                        if cid in exempt_skill_ids:
                            report.protected += 1
                        elif age_seconds > cutoff_age and base_trust > 0.5 and generation == 0:
                            new_trust = max(0.0, base_trust * decay_factor)
                            report.change_log.append({
                                "chunk_id": cid, "old_trust": base_trust,
                                "new_trust": new_trust, "reason": "batch_decay",
                            })
                            updates.append((new_trust, cid))
                            report.adjusted += 1
                        else:
                            report.skipped += 1
                    else:
                        written_by = str(row["written_by"])
                        chunk_author[cid] = self.resolve_identity(written_by, pipeline_id=pipeline_id)
                        feedback_rows.append(
                            FeedbackRow(
                                chunk_id=cid,
                                pipeline_id=row["pipeline_id"],
                                base_trust=base_trust,
                                retrieval_count=rc,
                                caused_by=row["caused_by"],
                                dissent_count=int(row["dissent_count"]) if row["dissent_count"] is not None else 0,
                            )
                        )

                # CAP-T3: initialize outcome tracking
                consumed_outcome_ids: list[str] = []
                applied_now: list[tuple[str, str, float]] = []
                if feedback_mode and feedback_rows:
                    # WI-G3: chunks without a caused_by scalar (e.g. edges added
                    # via the MCP edges arg only) still get an ancestor via a
                    # caused_by edge row, so multi-hop propagation can walk them.
                    missing_parent_ids = [row.chunk_id for row in feedback_rows if not row.caused_by]
                    if missing_parent_ids and propagation_factor > 0.0 and propagation_max_hops > 0:
                        fallback_edges = self.get_chunk_edges(
                            missing_parent_ids, edge_types=["caused_by"], direction="out", limit=None
                        )
                        fallback_parent = resolve_caused_by_fallback(fallback_edges)
                        if fallback_parent:
                            feedback_rows = [
                                dataclass_replace(row, caused_by=fallback_parent[row.chunk_id])
                                if row.chunk_id in fallback_parent
                                else row
                                for row in feedback_rows
                            ]

                    outcomes = self._load_unconsumed_outcomes(connection, pipeline_id=pipeline_id)
                    outcome_evidence = None
                    if outcomes:
                        from ncp.stores.calibration import (
                            apply_outcome_step_aliases,
                            compute_outcome_evidence,
                            scope_outcome_steps,
                            settled_outcome_ids,
                        )
                        prior_steps = self._load_outcome_application_steps(
                            connection, [o.outcome_id for o in outcomes]
                        )
                        outcomes, prior_steps, alias_audit = apply_outcome_step_aliases(
                            outcomes,
                            self._load_chunk_aliases(connection, [cid for o in outcomes for cid in o.chunk_ids]),
                            prior_steps,
                        )
                        report.change_log.extend(alias_audit)
                        scoped, pair_deltas, applied_now = scope_outcome_steps(
                            outcomes,
                            {r.chunk_id for r in feedback_rows},
                            prior_steps,
                            outcome_step=outcome_step,
                        )
                        if scoped:
                            outcome_evidence = compute_outcome_evidence(
                                scoped,
                                self_report_weight=self.config.calibration_self_report_weight if self.config is not None else 1.0,
                                outcome_step=outcome_step,
                                pair_steps=pair_deltas,
                            )
                        calibratable = self._calibratable_chunk_ids(
                            connection,
                            [cid for o in outcomes for cid in o.chunk_ids],
                        )
                        cumulative_steps = dict(prior_steps)
                        for oid, cid, new_step in applied_now:
                            cumulative_steps[(oid, cid)] = max(cumulative_steps.get((oid, cid), 0.0), new_step)
                        settled_pairs = {
                            pair for pair, step in cumulative_steps.items() if step >= 1.0 - 1e-12
                        }
                        consumed_outcome_ids = settled_outcome_ids(
                            outcomes, settled_pairs, calibratable
                        )

                    fb = compute_feedback_updates(
                        feedback_rows,
                        feedback_weight=feedback_weight,
                        propagation_factor=propagation_factor,
                        dissent_weight=dissent_weight,
                        usage_prior_weight=self.config.usage_prior_weight if self.config is not None else 1.0,
                        outcome_evidence=outcome_evidence,
                        propagation_max_hops=propagation_max_hops,
                    )
                    updates.extend(fb.updates)
                    report.change_log.extend(fb.change_log)
                    report.feedback_adjusted += fb.adjusted
                    report.outcome_propagated += fb.outcome_propagated
                    report.skipped += fb.skipped
                    consumed_feedback_ids = fb.consumed_chunk_ids

                    prior = self._load_reputation(
                        connection,
                        {chunk_author[cid] for cid in chunk_author},
                    )
                    rep_updates = rollup_reputation(
                        fb.change_log,
                        chunk_author,
                        prior,
                        gain=self.reputation_gain,
                        forget=self.reputation_forget,
                        K_CONF=self.reputation_confidence_k,
                        outcome_evidence=outcome_evidence,
                    )
                    report.change_log.extend(
                        {
                            "identity_id": update.identity_id,
                            "reason": "reputation_rollup",
                            "alpha": update.new_alpha,
                            "beta": update.new_beta,
                            "obs_delta": update.obs_delta,
                        }
                        for update in rep_updates
                    )
                else:
                    rep_updates = ()

                if not dry_run and updates:
                    update_cursor = connection.cursor()
                    try:
                        for new_trust, cid in updates:
                            update_cursor.execute(
                                self._sql(
                                    "UPDATE {schema}.{prefix}chunks SET base_trust = %s WHERE chunk_id = %s"
                                ),
                                (new_trust, cid),
                            )
                    finally:
                        self._close_cursor(update_cursor)
                if feedback_mode and not dry_run:
                    self._upsert_reputation_updates(connection, rep_updates, now=now)
                    if consumed_feedback_ids:
                        reset_cursor = connection.cursor()
                        try:
                            placeholders = ",".join(["%s"] * len(consumed_feedback_ids))
                            reset_cursor.execute(
                                self._sql(
                                    "UPDATE {schema}.{prefix}chunks"
                                    " SET retrieval_count = 0, dissent_count = 0"
                                    f" WHERE chunk_id IN ({placeholders})"
                                ),
                                tuple(consumed_feedback_ids),
                            )
                        finally:
                            self._close_cursor(reset_cursor)
                    self._record_outcome_applications(connection, applied_now, now=now)
                    if consumed_outcome_ids:
                        self._mark_outcomes_consumed(connection, consumed_outcome_ids)

        report.duration_seconds = time.monotonic() - started
        return report

    def overview_rows(
        self,
        *,
        pipelines: Sequence[str] | None = None,
        pipeline_prefix: str | None = None,
        since: float | None = None,
        viewer: str | None = None,
        now: float | None = None,
        include_tasks: bool = True,
        stale_open_seconds: float = 1800.0,
    ) -> list[dict[str, Any]]:
        """Grouped-SQL cross-pipeline overview facts (mirrors ``SQLiteStore.overview_rows``).

        Pipelines are discovered from chunks, turns, decisions and tasks, plus
        queued whispers when Redis coordination is configured. The viewer's
        inbox and the newest queued ``result`` whisper are read from Redis by
        peeking only; if Redis is absent or unreachable those facts are empty.
        """
        now = time.time() if now is None else float(now)
        cutoff = None if since is None else now - float(since)
        wanted = None if pipelines is None else set(pipelines)
        if include_tasks:
            try:
                self.expire_task_leases(None, now)
            except NCPStoreError:
                include_tasks = False

        queued: list[Whisper] = []
        if self.coordination is not None:
            try:
                queued = live_whispers(self.coordination.scan_whispers(), now)
            except Exception:
                queued = []

        stmts = overview_sql.statements(
            now=now, cutoff=cutoff, include_tasks=include_tasks, stale_open_seconds=stale_open_seconds
        )
        facts: dict[str, list[dict[str, Any]]] = {}
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                for name, (sql, params) in stmts.items():
                    cursor.execute(self._sql(sql), params)
                    facts[name] = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)

        activity = overview_sql.select_pipelines(
            facts["activity"],
            whisper_activity(queued),
            wanted=wanted,
            prefix=pipeline_prefix,
            cutoff=cutoff,
        )
        if not activity:
            return []
        inbox: dict[str, dict[str, int]] = {}
        if viewer and self.coordination is not None:
            for pid in activity:
                try:
                    peeked = self.coordination.peek_whispers(
                        agent_id=viewer, pipeline_id=pid, max_items=200, min_confidence=INBOX_MIN_CONFIDENCE
                    )
                    inbox[pid] = inbox_counts(live_whispers(peeked, now))
                except Exception:
                    inbox[pid] = {}
        return overview_sql.build_rows(
            activity,
            facts,
            include_tasks=include_tasks,
            viewer=viewer,
            inbox=inbox,
            result_whisper=newest_results(queued),
        )

    def viz_data(self, *, pipeline_id: str | None = None) -> dict[str, object]:
        """Return structured data for the operator viz view."""
        now = time.time()
        live_filter = (
            f"chunk_id NOT IN (SELECT chunk_id FROM {self._table_name('tombstones')})"
        )

        with self._connect() as connection:
            # 1. Chunk distribution: layer x zone counts (live chunks only)
            cursor = connection.cursor()
            try:
                if pipeline_id is not None:
                    cursor.execute(
                        f"SELECT layer, zone, COUNT(*) AS count FROM {self._table_name('chunks')}"
                        f" WHERE {live_filter} AND pipeline_id = %s"
                        " GROUP BY layer, zone ORDER BY layer, zone",
                        (pipeline_id,),
                    )
                else:
                    cursor.execute(
                        f"SELECT layer, zone, COUNT(*) AS count FROM {self._table_name('chunks')}"
                        f" WHERE {live_filter}"
                        " GROUP BY layer, zone ORDER BY layer, zone"
                    )
                dist_rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)

            chunk_distribution = [
                {"layer": str(r["layer"]), "zone": str(r["zone"]), "count": int(r["count"])}
                for r in dist_rows
            ]

            # 2. Age brackets
            bracket_sql = (
                f"SELECT "
                f"  CASE "
                f"    WHEN (%s - created_at) < 3600 THEN '<1h' "
                f"    WHEN (%s - created_at) < 14400 THEN '1-4h' "
                f"    WHEN (%s - created_at) < 86400 THEN '4-24h' "
                f"    ELSE '>24h' "
                f"  END AS bracket, "
                f"  COUNT(*) AS count, "
                f"  AVG(base_trust) AS avg_trust "
                f"FROM {self._table_name('chunks')} "
                f"WHERE {live_filter}"
            )
            bracket_params: list[object] = [now, now, now, now]
            if pipeline_id is not None:
                bracket_sql += " AND pipeline_id = %s"
                bracket_params.append(pipeline_id)
            bracket_sql += " GROUP BY bracket ORDER BY bracket"

            cursor = connection.cursor()
            try:
                cursor.execute(bracket_sql, tuple(bracket_params))
                bracket_rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)

            # Top layer per bracket
            bracket_top_layer: dict[str, str] = {}
            for bracket_label, age_min, age_max in [
                ("<1h", 0, 3600),
                ("1-4h", 3600, 14400),
                ("4-24h", 14400, 86400),
                (">24h", 86400, None),
            ]:
                tl_sql = (
                    f"SELECT layer, COUNT(*) AS cnt FROM {self._table_name('chunks')}"
                    f" WHERE (%s - created_at) >= %s AND {live_filter}"
                )
                tl_params: list[object] = [now, age_min]
                if age_max is not None:
                    tl_sql += " AND (%s - created_at) < %s"
                    tl_params.extend([now, age_max])
                if pipeline_id is not None:
                    tl_sql += " AND pipeline_id = %s"
                    tl_params.append(pipeline_id)
                tl_sql += " GROUP BY layer ORDER BY cnt DESC LIMIT 1"
                cursor = connection.cursor()
                try:
                    cursor.execute(tl_sql, tuple(tl_params))
                    tl_row = self._fetchone(cursor)
                finally:
                    self._close_cursor(cursor)
                if tl_row is not None:
                    bracket_top_layer[bracket_label] = str(tl_row["layer"])

            age_brackets = [
                {
                    "bracket": str(r["bracket"]),
                    "count": int(r["count"]),
                    "avg_trust": round(float(r["avg_trust"]), 4) if r["avg_trust"] is not None else 0.0,
                    "top_layer": bracket_top_layer.get(str(r["bracket"]), "-"),
                }
                for r in bracket_rows
            ]

            # 3. Top chunks by base_trust DESC (live only)
            cursor = connection.cursor()
            try:
                if pipeline_id is not None:
                    cursor.execute(
                        f"SELECT chunk_id, layer, zone, pipeline_id, base_trust, created_at"
                        f" FROM {self._table_name('chunks')}"
                        f" WHERE {live_filter} AND pipeline_id = %s"
                        " ORDER BY base_trust DESC, created_at DESC LIMIT 5",
                        (pipeline_id,),
                    )
                else:
                    cursor.execute(
                        f"SELECT chunk_id, layer, zone, pipeline_id, base_trust, created_at"
                        f" FROM {self._table_name('chunks')}"
                        f" WHERE {live_filter}"
                        " ORDER BY base_trust DESC, created_at DESC LIMIT 5"
                    )
                top_rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)

            top_chunks = [
                {
                    "chunk_id": str(r["chunk_id"])[:16],
                    "layer": str(r["layer"]),
                    "zone": str(r["zone"]),
                    "pipeline_id": r["pipeline_id"],
                    "base_trust": float(r["base_trust"]),
                    "age_seconds": round(now - float(r["created_at"]), 1),
                }
                for r in top_rows
            ]

            # 4. Pipeline summary (live chunks only)
            cursor = connection.cursor()
            try:
                if pipeline_id is not None:
                    cursor.execute(
                        f"SELECT pipeline_id, COUNT(*) AS chunk_count, MAX(created_at) AS last_activity"
                        f" FROM {self._table_name('chunks')}"
                        f" WHERE {live_filter} AND pipeline_id = %s"
                        " GROUP BY pipeline_id ORDER BY last_activity DESC",
                        (pipeline_id,),
                    )
                else:
                    cursor.execute(
                        f"SELECT pipeline_id, COUNT(*) AS chunk_count, MAX(created_at) AS last_activity"
                        f" FROM {self._table_name('chunks')}"
                        f" WHERE {live_filter} AND pipeline_id IS NOT NULL"
                        " GROUP BY pipeline_id ORDER BY last_activity DESC LIMIT 20"
                    )
                pipe_rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)

            pipeline_summary = [
                {
                    "pipeline_id": str(r["pipeline_id"]),
                    "chunk_count": int(r["chunk_count"]),
                    "last_activity": float(r["last_activity"]),
                }
                for r in pipe_rows
                if r["pipeline_id"] is not None
            ]

        # 5. Whisper queue (from Redis coordination if available)
        whisper_queue: dict[str, object]
        if self.coordination is not None:
            try:
                stats = self.coordination.whisper_stats(pipeline_id=pipeline_id)
                by_type = stats.get("by_type", {})
                whisper_queue = {
                    "total": int(stats.get("count", 0)),
                    "by_type": {str(k): int(v) for k, v in by_type.items()} if isinstance(by_type, dict) else {},
                }
            except Exception:
                whisper_queue = {"total": 0, "by_type": {}}
        else:
            whisper_queue = {"total": 0, "by_type": {}}

        return {
            "chunk_distribution": chunk_distribution,
            "age_brackets": age_brackets,
            "top_chunks": top_chunks,
            "pipeline_summary": pipeline_summary,
            "whisper_queue": whisper_queue,
        }

    def _emit_consolidation_whisper(self, *, pipeline_id: str | None) -> None:
        whisper = Whisper(
            from_agent="ncp_consolidator",
            target="*",
            whisper_type="consolidation_ready",
            payload=f"consolidation_complete pipeline:{pipeline_id or 'all'}",
            confidence=1.0,
            pipeline_id=pipeline_id,
        )
        try:
            self.emit_whisper(whisper)
        except Exception:
            pass

    def status_detail(self, *, pipeline_id: str | None = None) -> dict[str, object]:
        with self._connect() as connection:
            overview = {
                "chunk_count": self._count_rows(connection, "chunks", pipeline_id=pipeline_id),
                "tombstone_count": self._count_rows(connection, "tombstones"),
                "turn_record_count": self._count_rows(connection, "turn_records", pipeline_id=pipeline_id),
                "conscious_snapshot_count": self._count_rows(connection, "conscious_log", pipeline_id=pipeline_id),
                "cost_entry_count": self._count_rows(connection, "cost_log", pipeline_id=pipeline_id),
            }
            overview["pipeline_count"] = self._count_distinct_pipelines(connection)
            overview["cost_usd_total"] = self._sum_cost(connection, pipeline_id=pipeline_id)
            latest_chunk = self._max_column(connection, "chunks", "created_at", pipeline_id=pipeline_id)
            latest_turn = self._max_column(connection, "turn_records", "created_at", pipeline_id=pipeline_id)
            latest_cost = self._max_column(connection, "cost_log", "logged_at", pipeline_id=pipeline_id)
            layer_counts = self._layer_counts(connection, pipeline_id=pipeline_id)
            recent_pipelines = self._recent_pipelines(connection, pipeline_id=pipeline_id)

        whisper_stats = (
            self.coordination.whisper_stats(pipeline_id=pipeline_id)
            if self.coordination is not None
            else {"count": 0, "last_activity_at": None}
        )
        overview["whisper_count"] = int(whisper_stats["count"] or 0)
        activity_candidates = [
            value
            for value in (latest_chunk, latest_turn, latest_cost, whisper_stats["last_activity_at"])
            if value is not None
        ]
        overview["last_activity_at"] = max(activity_candidates) if activity_candidates else None
        return {
            "overview": overview,
            "layer_counts": layer_counts,
            "recent_pipelines": recent_pipelines,
        }

    def cost_summary(
        self,
        *,
        pipeline_id: str | None = None,
        limit: int = 10,
    ) -> dict[str, object]:
        with self._connect() as connection:
            summary = self._cost_summary_row(connection, pipeline_id=pipeline_id)
            by_agent = self._cost_group_rows(connection, group_by="agent_id", pipeline_id=pipeline_id)
            by_model = self._cost_group_rows(connection, group_by="model", pipeline_id=pipeline_id)
            recent_entries = self._recent_cost_rows(connection, pipeline_id=pipeline_id, limit=limit)
        return {
            "summary": summary,
            "by_agent": by_agent,
            "by_model": by_model,
            "recent_entries": recent_entries,
        }

    def _sql(self, statement: str) -> str:
        return statement.format(schema=self.schema, prefix=self.table_prefix)

    def _table_name(self, logical_name: str) -> str:
        return f"{self.schema}.{self.table_prefix}{logical_name}"

    def _load_reputation(
        self,
        connection: Any,
        identity_ids: set[str],
    ) -> dict[str, tuple[float, float]]:
        if not identity_ids:
            return {}
        placeholders = ", ".join(["%s"] * len(identity_ids))
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql(
                    f"""
                    SELECT identity_id, alpha, beta
                    FROM {{schema}}.{{prefix}}reputation
                    WHERE identity_id IN ({placeholders})
                    """
                ),
                tuple(sorted(identity_ids)),
            )
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        return {
            str(row["identity_id"]): (float(row["alpha"]), float(row["beta"]))
            for row in rows
        }

    def _load_unconsumed_outcomes(
        self,
        connection: Any,
        *,
        pipeline_id: str | None = None,
    ) -> list[OutcomeRecord]:
        cursor = connection.cursor()
        try:
            if pipeline_id is not None:
                cursor.execute(
                    self._sql(
                        "SELECT * FROM {schema}.{prefix}outcomes WHERE consumed = 0"
                        " AND (pipeline_id = %s OR pipeline_id IS NULL)"
                        " ORDER BY created_at ASC"
                    ),
                    (pipeline_id,),
                )
            else:
                cursor.execute(
                    self._sql(
                        "SELECT * FROM {schema}.{prefix}outcomes WHERE consumed = 0 ORDER BY created_at ASC"
                    )
                )
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        results: list[OutcomeRecord] = []
        for row in rows:
            results.append(self._row_to_outcome(row))
        return results

    def _load_outcome_applications(
        self, connection: Any, outcome_ids: Sequence[str]
    ) -> set[tuple[str, str]]:
        return set(self._load_outcome_application_steps(connection, outcome_ids).keys())

    def _load_outcome_application_steps(
        self, connection: Any, outcome_ids: Sequence[str]
    ) -> dict[tuple[str, str], float]:
        steps: dict[tuple[str, str], float] = {}
        ids = list(dict.fromkeys(outcome_ids))
        for start in range(0, len(ids), _IN_BATCH):
            batch = ids[start:start + _IN_BATCH]
            placeholders = ",".join(["%s"] * len(batch))
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "SELECT outcome_id, chunk_id, applied_step"
                        " FROM {schema}.{prefix}outcome_applications"
                        f" WHERE outcome_id IN ({placeholders})"
                    ),
                    tuple(batch),
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
            for row in rows:
                key = (str(row["outcome_id"]), str(row["chunk_id"]))
                raw_step = row.get("applied_step")
                step = 1.0 if raw_step is None else float(raw_step)
                steps[key] = max(steps.get(key, 0.0), step)
        return steps

    def _calibration_lock_key(self) -> int:
        """Advisory-lock key shared by sync and async stores on the same schema/prefix."""
        return calibration_lock_key(self.schema, self.table_prefix)

    def _load_chunk_aliases(self, connection: Any, chunk_ids: Sequence[str]) -> dict[str, str]:
        """Equivalent-consolidation aliases reachable from ``chunk_ids`` (loser -> keeper)."""
        aliases: dict[str, str] = {}
        frontier = list(dict.fromkeys(chunk_ids))
        for _ in range(MAX_ALIAS_DEPTH):
            if not frontier:
                break
            found: list[str] = []
            for start in range(0, len(frontier), _IN_BATCH):
                batch = frontier[start:start + _IN_BATCH]
                placeholders = ",".join(["%s"] * len(batch))
                cursor = connection.cursor()
                try:
                    cursor.execute(
                        self._sql(
                            "SELECT alias_id, target_id FROM {schema}.{prefix}chunk_aliases"
                            f" WHERE alias_id IN ({placeholders}) AND reason = %s"
                        ),
                        (*batch, EQUIVALENT_CONSOLIDATION),
                    )
                    rows = self._fetchall(cursor)
                finally:
                    self._close_cursor(cursor)
                for row in rows:
                    alias_id, target_id = str(row["alias_id"]), str(row["target_id"])
                    if alias_id not in aliases:
                        aliases[alias_id] = target_id
                        found.append(target_id)
            frontier = [cid for cid in dict.fromkeys(found) if cid not in aliases]
        return aliases

    def _calibratable_chunk_ids(
        self,
        connection: Any,
        chunk_ids: Sequence[str],
        *,
        pipeline_id: str | None = None,
    ) -> set[str]:
        """Chunk ids that still exist, are not tombstoned and are not user_verified."""
        found: set[str] = set()
        ids = list(dict.fromkeys(chunk_ids))
        for start in range(0, len(ids), _IN_BATCH):
            batch = ids[start:start + _IN_BATCH]
            placeholders = ",".join(["%s"] * len(batch))
            params: list[Any] = list(batch)
            pipeline_clause = ""
            if pipeline_id is not None:
                pipeline_clause = " AND pipeline_id = %s"
                params.append(pipeline_id)
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "SELECT chunk_id FROM {schema}.{prefix}chunks"
                        f" WHERE chunk_id IN ({placeholders})"
                        " AND src != 'user_verified'"
                        f"{pipeline_clause}"
                        " AND chunk_id NOT IN (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                    ),
                    tuple(params),
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
            found.update(str(row["chunk_id"]) for row in rows)
        return found

    def _record_outcome_applications(
        self,
        connection: Any,
        pairs: Sequence[tuple[str, str]] | Sequence[tuple[str, str, float]],
        *,
        now: float,
    ) -> None:
        if not pairs:
            return
        cursor = connection.cursor()
        try:
            for entry in pairs:
                oid, cid = entry[0], entry[1]
                step = float(entry[2]) if len(entry) == 3 else 1.0
                cursor.execute(
                    self._sql(
                        "INSERT INTO {schema}.{prefix}outcome_applications"
                        " (outcome_id, chunk_id, applied_at, applied_step) VALUES (%s, %s, %s, %s)"
                        " ON CONFLICT (outcome_id, chunk_id) DO UPDATE SET"
                        " applied_at = EXCLUDED.applied_at,"
                        " applied_step = GREATEST({schema}.{prefix}outcome_applications.applied_step, EXCLUDED.applied_step)"
                    ),
                    (oid, cid, now, step),
                )
        finally:
            self._close_cursor(cursor)

    def _mark_outcomes_consumed(
        self, connection: Any, outcome_ids: list[str]
    ) -> None:
        if not outcome_ids:
            return
        placeholders = ",".join(["%s"] * len(outcome_ids))
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql(
                    f"UPDATE {{schema}}.{{prefix}}outcomes SET consumed = 1"
                    f" WHERE outcome_id IN ({placeholders})"
                ),
                tuple(outcome_ids),
            )
        finally:
            self._close_cursor(cursor)

    def _upsert_reputation_updates(
        self,
        connection: Any,
        updates: tuple[ReputationUpdate, ...],
        *,
        now: float,
    ) -> None:
        cursor = connection.cursor()
        try:
            for update in updates:
                cursor.execute(
                    self._sql(
                        """
                        INSERT INTO {schema}.{prefix}reputation AS rep
                            (identity_id, alpha, beta, obs_count, last_updated)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT(identity_id) DO UPDATE SET
                            alpha = 1.0 + (rep.alpha - 1.0) * %s + (EXCLUDED.alpha - 1.0),
                            beta = 1.0 + (rep.beta - 1.0) * %s + (EXCLUDED.beta - 1.0),
                            obs_count = rep.obs_count + EXCLUDED.obs_count,
                            last_updated = EXCLUDED.last_updated
                        """
                    ),
                    (
                        update.identity_id,
                        1.0 + update.positive_evidence,
                        1.0 + update.negative_evidence,
                        update.obs_delta,
                        now,
                        self.reputation_forget,
                        self.reputation_forget,
                    ),
                )
        finally:
            self._close_cursor(cursor)

    def list_turns(self, *, pipeline_id: str | None = None, limit: int = 50) -> list[TurnRecord]:
        """Mirrors ``SQLiteStore.list_turns``: ``pipeline_id=None`` means all pipelines."""
        capped_limit = max(0, int(limit))
        if capped_limit == 0:
            return []
        where = "" if pipeline_id is None else "WHERE pipeline_id = %s"
        params: tuple[object, ...] = () if pipeline_id is None else (pipeline_id,)
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(
                        "SELECT * FROM {schema}.{prefix}turn_records "
                        + where
                        # COLLATE "C": the same id tie-break order as SQLite.
                        + ' ORDER BY created_at DESC, turn_id COLLATE "C" DESC LIMIT %s'
                    ),
                    (*params, capped_limit),
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)
        records = [TurnRecord(**row) for row in rows]
        records.reverse()
        return records

    def list_chunks(
        self,
        *,
        pipeline_id: str | None = None,
        layer: str | None = None,
        zone: str | None = None,
        src: str | None = None,
        written_by: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> dict[str, object]:
        """Mirrors ``SQLiteStore.list_chunks`` (embeddings are never selected)."""
        clauses: list[str] = []
        params: list[object] = []
        for column, value in (
            ("pipeline_id", pipeline_id),
            ("layer", layer),
            ("zone", zone),
            ("src", src),
            ("written_by", written_by),
        ):
            if value is not None:
                clauses.append(f"c.{column} = %s")
                params.append(value)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""

        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql("SELECT COUNT(*) AS count FROM {schema}.{prefix}chunks c " + where),
                    params,
                )
                count_row = self._fetchone(cursor)
                cursor.execute(
                    self._sql(
                        """
                        SELECT
                            c.chunk_id, c.pipeline_id, c.scope, c.zone, c.layer, c.chunk_type,
                            c.content, c.src, c.written_by, c.caused_by, c.supersedes,
                            c.superseded_by, c.version, c.base_trust, c.created_at,
                            c.generation, c.source_refs,
                            t.chunk_id AS tombstone_chunk_id
                        FROM {schema}.{prefix}chunks c
                        LEFT JOIN {schema}.{prefix}tombstones t ON t.chunk_id = c.chunk_id
                        """
                        + where
                        + ' ORDER BY c.created_at DESC, c.chunk_id COLLATE "C" DESC LIMIT %s OFFSET %s'
                    ),
                    [*params, max(1, min(200, int(limit))), max(0, int(offset))],
                )
                rows = self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)

        chunks = [
            {
                "chunk_id": str(row["chunk_id"]),
                "pipeline_id": row["pipeline_id"],
                "scope": str(row["scope"]),
                "zone": str(row["zone"]),
                "layer": str(row["layer"]),
                "chunk_type": str(row["chunk_type"]),
                "content": str(row["content"]),
                "src": str(row["src"]),
                "written_by": str(row["written_by"]),
                "caused_by": row["caused_by"],
                "supersedes": row["supersedes"],
                "superseded_by": row["superseded_by"],
                "version": int(row["version"]),
                "base_trust": float(row["base_trust"]),
                "created_at": float(row["created_at"]),
                "generation": int(row["generation"]),
                "source_refs": self._decode_json_list(row["source_refs"]),
                "tombstoned": row["tombstone_chunk_id"] is not None,
            }
            for row in rows
        ]
        return {"chunks": chunks, "total": 0 if count_row is None else int(count_row["count"])}

    def list_whispers(
        self,
        *,
        pipeline_id: str | None = None,
        target: str | None = None,
        include_expired: bool = False,
        limit: int = 100,
    ) -> list[dict]:
        """Mirrors ``SQLiteStore.list_whispers``, reading where whispers live.

        With Redis coordination that is Redis (read-only scan), which drops a
        whisper a few seconds after it expires, so ``include_expired`` shows
        far fewer expired rows than SQLite does. Without it, the Postgres table.
        """
        now = time.time()
        capped_limit = max(1, min(200, int(limit)))
        rows: list[dict[str, Any]]
        if self.coordination is not None:
            rows = [
                {**w.model_dump(), "expires_at": w.created_at + w.ttl_seconds}
                for w in self.coordination.scan_whispers()
                if (pipeline_id is None or w.pipeline_id == pipeline_id)
                and (target is None or w.target == target)
                and (include_expired or w.created_at + w.ttl_seconds > now)
            ]
            rows.sort(key=lambda row: (row["created_at"], row["whisper_id"]), reverse=True)
            rows = rows[:capped_limit]
        else:
            clauses: list[str] = []
            params: list[object] = []
            if pipeline_id is not None:
                clauses.append("pipeline_id = %s")
                params.append(pipeline_id)
            if target is not None:
                clauses.append("target = %s")
                params.append(target)
            if not include_expired:
                clauses.append("expires_at > %s")
                params.append(now)
            where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            with self._connect() as connection:
                cursor = connection.cursor()
                try:
                    cursor.execute(
                        self._sql(
                            "SELECT whisper_id, pipeline_id, from_agent, target, whisper_type,"
                            " payload, confidence, ref, created_at, expires_at"
                            " FROM {schema}.{prefix}whispers "
                            + where
                            + ' ORDER BY created_at DESC, whisper_id COLLATE "C" DESC LIMIT %s'
                        ),
                        [*params, capped_limit],
                    )
                    rows = self._fetchall(cursor)
                finally:
                    self._close_cursor(cursor)

        return [
            {
                "whisper_id": str(row["whisper_id"]),
                "pipeline_id": row["pipeline_id"],
                "from_agent": str(row["from_agent"]),
                "target": str(row["target"]),
                "whisper_type": str(row["whisper_type"]),
                "payload": str(row["payload"]),
                "confidence": float(row["confidence"]),
                "ref": row["ref"],
                "created_at": float(row["created_at"]),
                "expires_at": float(row["expires_at"]),
                "expired": float(row["expires_at"]) <= now,
            }
            for row in rows
        ]

    def _fetchall(self, cursor: Any) -> list[dict[str, Any]]:
        rows = cursor.fetchall()
        return [self._normalize_row(row, getattr(cursor, "description", None)) for row in rows]

    def _fetchone(self, cursor: Any) -> dict[str, Any] | None:
        row = cursor.fetchone()
        if row is None:
            return None
        return self._normalize_row(row, getattr(cursor, "description", None))

    def _normalize_row(
        self,
        row: Any,
        description: Sequence[Sequence[Any]] | None,
    ) -> dict[str, Any]:
        if isinstance(row, dict):
            return row
        mapping = getattr(row, "_mapping", None)
        if mapping is not None:
            return dict(mapping)
        if description is None:
            raise TypeError("cursor description is required to normalize pgvector rows")
        columns = [str(column[0]) for column in description]
        return {column: row[index] for index, column in enumerate(columns)}

    def _load_query_rows(
        self,
        connection: Any,
        *,
        layer: str | None,
        pipeline_id: str | None,
        scope: str | None,
        zone: str,
        as_of: float | None = None,
        access_filter: Any | None = None,
        with_embedding: bool = True,
        distance_to: list[float] | None = None,
    ) -> list[dict[str, Any]]:
        """Rows visible to a query, newest first.

        ``with_embedding=False`` leaves the vectors in the database;
        ``distance_to`` adds their cosine distance to it as ``vec_distance``.
        """
        columns = "*" if with_embedding else PG_CHUNK_COLUMNS
        select_params: list[object] = []
        if distance_to is not None:
            columns += ", (embedding <=> %s::vector) AS vec_distance"
            select_params.append("[" + ",".join(str(f) for f in distance_to) + "]")
        clauses = ["zone = %s"]
        params: list[object] = [zone]
        if layer is not None:
            clauses.append("layer = %s")
            params.append(layer)
        if pipeline_id is None:
            clauses.append("(pipeline_id IS NULL OR scope = 'global')")
        else:
            clauses.append("(pipeline_id = %s OR scope = 'global')")
            params.append(pipeline_id)
        if scope is not None:
            clauses.append("scope = %s")
            params.append(scope)
        if access_filter is not None:
            af_clauses, af_params = access_filter.sql_clauses(placeholder="%s")
            clauses.extend(af_clauses)
            params.extend(af_params)
        # WI-006: never surface chunks whose expiry has passed.
        clauses.append("(expiry IS NULL OR expiry > %s)")
        params.append(time.time())
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql(
                    f"SELECT {columns} FROM {{schema}}.{{prefix}}chunks"
                    f" WHERE {' AND '.join(clauses)} ORDER BY created_at DESC"
                ),
                tuple(select_params + params),
            )
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        return self._apply_bitemporal_filter(connection, rows, as_of=as_of)

    def _apply_bitemporal_filter(
        self,
        connection: Any,
        rows: list[dict[str, Any]],
        *,
        as_of: float | None,
    ) -> list[dict[str, Any]]:
        """CAP-C5: apply bi-temporal visibility as a Python post-filter.

        Kept out of the SQL WHERE clause deliberately: it keeps the query
        text backward compatible (important for callers/tests that pattern-
        match on it) and sidesteps schema/prefix-substitution gymnastics for
        the self-referential "was the successor itself recorded by as_of"
        check, which only needs one small follow-up lookup when ``as_of`` is
        given and at least one row is superseded.
        """
        now = time.time()
        if as_of is None:
            return filter_bitemporal(rows, as_of=None, now=now)
        successor_ids = collect_successor_ids(rows)
        successor_created_at = (
            self._load_successor_created_at(connection, successor_ids) if successor_ids else {}
        )
        return filter_bitemporal(rows, as_of=as_of, now=now, successor_created_at=successor_created_at)

    def _load_successor_created_at(
        self, connection: Any, chunk_ids: set[str]
    ) -> dict[str, float]:
        if not chunk_ids:
            return {}
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql(
                    "SELECT chunk_id, created_at FROM {schema}.{prefix}chunks WHERE chunk_id = ANY(%s)"
                ),
                (list(chunk_ids),),
            )
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        return {str(row["chunk_id"]): float(row["created_at"]) for row in rows}

    def _count_rows(self, connection: Any, table: str, *, pipeline_id: str | None = None) -> int:
        cursor = connection.cursor()
        try:
            statement = f"SELECT COUNT(*) AS count FROM {self._table_name(table)}"
            params: tuple[object, ...] = ()
            if pipeline_id is not None and table in {"chunks", "turn_records", "conscious_log", "cost_log"}:
                statement += " WHERE pipeline_id = %s"
                params = (pipeline_id,)
            cursor.execute(statement, params)
            row = self._fetchone(cursor)
        finally:
            self._close_cursor(cursor)
        return int(row["count"] if row is not None else 0)

    def _count_distinct_pipelines(self, connection: Any) -> int:
        cursor = connection.cursor()
        try:
            cursor.execute(f"SELECT COUNT(DISTINCT pipeline_id) AS count FROM {self._table_name('chunks')}")
            row = self._fetchone(cursor)
        finally:
            self._close_cursor(cursor)
        return int(row["count"] if row is not None else 0)

    def _sum_cost(self, connection: Any, *, pipeline_id: str | None = None) -> float:
        cursor = connection.cursor()
        try:
            statement = f"SELECT COALESCE(SUM(cost_usd), 0.0) AS total FROM {self._table_name('cost_log')}"
            params: tuple[object, ...] = ()
            if pipeline_id is not None:
                statement += " WHERE pipeline_id = %s"
                params = (pipeline_id,)
            cursor.execute(statement, params)
            row = self._fetchone(cursor)
        finally:
            self._close_cursor(cursor)
        return float(row["total"] if row is not None else 0.0)

    def _max_column(
        self,
        connection: Any,
        table: str,
        column: str,
        *,
        pipeline_id: str | None = None,
    ) -> float | None:
        cursor = connection.cursor()
        try:
            statement = f"SELECT MAX({column}) AS latest FROM {self._table_name(table)}"
            params: tuple[object, ...] = ()
            if pipeline_id is not None and table in {"chunks", "turn_records", "conscious_log", "cost_log"}:
                statement += " WHERE pipeline_id = %s"
                params = (pipeline_id,)
            cursor.execute(statement, params)
            row = self._fetchone(cursor)
        finally:
            self._close_cursor(cursor)
        if row is None or row["latest"] is None:
            return None
        return float(row["latest"])

    def _layer_counts(self, connection: Any, *, pipeline_id: str | None = None) -> dict[str, int]:
        cursor = connection.cursor()
        try:
            statement = (
                f"SELECT layer, COUNT(*) AS count FROM {self._table_name('chunks')}"
                + (" WHERE pipeline_id = %s" if pipeline_id is not None else "")
                + " GROUP BY layer ORDER BY count DESC, layer ASC"
            )
            cursor.execute(statement, () if pipeline_id is None else (pipeline_id,))
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        return {str(row["layer"]): int(row["count"]) for row in rows}

    def _recent_pipelines(self, connection: Any, *, pipeline_id: str | None = None) -> list[dict[str, object]]:
        cursor = connection.cursor()
        try:
            statement = (
                "SELECT pipeline_id, COUNT(*) AS chunk_count, MAX(created_at) AS last_chunk_at "
                f"FROM {self._table_name('chunks')} "
            )
            params: tuple[object, ...] = ()
            if pipeline_id is None:
                statement += "WHERE pipeline_id IS NOT NULL "
            else:
                statement += "WHERE pipeline_id = %s "
                params = (pipeline_id,)
            statement += "GROUP BY pipeline_id ORDER BY last_chunk_at DESC LIMIT 5"
            cursor.execute(statement, params)
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        return [
            {
                "pipeline_id": str(row["pipeline_id"]),
                "chunk_count": int(row["chunk_count"]),
                "last_chunk_at": float(row["last_chunk_at"]),
            }
            for row in rows
            if row["pipeline_id"] is not None
        ]

    def _cost_summary_row(self, connection: Any, *, pipeline_id: str | None = None) -> dict[str, object]:
        cursor = connection.cursor()
        try:
            statement = (
                "SELECT "
                "COALESCE(SUM(cost_usd), 0.0) AS cost_usd_total, "
                "COALESCE(SUM(input_tokens), 0) AS input_tokens_total, "
                "COALESCE(SUM(output_tokens), 0) AS output_tokens_total, "
                "COALESCE(SUM(cache_read_tokens), 0) AS cache_read_tokens_total, "
                "COUNT(*) AS entry_count, "
                "COALESCE(AVG(latency_ms), 0.0) AS avg_latency_ms "
                f"FROM {self._table_name('cost_log')}"
            )
            params: tuple[object, ...] = ()
            if pipeline_id is not None:
                statement += " WHERE pipeline_id = %s"
                params = (pipeline_id,)
            cursor.execute(statement, params)
            row = self._fetchone(cursor)
        finally:
            self._close_cursor(cursor)
        return {
            "cost_usd_total": float(row["cost_usd_total"]),
            "input_tokens_total": int(row["input_tokens_total"]),
            "output_tokens_total": int(row["output_tokens_total"]),
            "cache_read_tokens_total": int(row["cache_read_tokens_total"]),
            "entry_count": int(row["entry_count"]),
            "avg_latency_ms": float(row["avg_latency_ms"]),
        }

    def _cost_group_rows(
        self,
        connection: Any,
        *,
        group_by: str,
        pipeline_id: str | None = None,
    ) -> list[dict[str, object]]:
        cursor = connection.cursor()
        try:
            statement = (
                f"SELECT {group_by}, COUNT(*) AS turns, COALESCE(SUM(cost_usd), 0.0) AS cost_usd_total "
                f"FROM {self._table_name('cost_log')}"
            )
            params: tuple[object, ...] = ()
            if pipeline_id is not None:
                statement += " WHERE pipeline_id = %s"
                params = (pipeline_id,)
            statement += f" GROUP BY {group_by} ORDER BY cost_usd_total DESC, {group_by} ASC"
            cursor.execute(statement, params)
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        return [
            {
                group_by: str(row[group_by]),
                "turns": int(row["turns"]),
                "cost_usd_total": float(row["cost_usd_total"]),
            }
            for row in rows
        ]

    def _recent_cost_rows(
        self,
        connection: Any,
        *,
        pipeline_id: str | None = None,
        limit: int,
    ) -> list[dict[str, object]]:
        cursor = connection.cursor()
        try:
            statement = (
                "SELECT turn_id, pipeline_id, agent_id, model, input_tokens, output_tokens, "
                "cache_read_tokens, cost_usd, latency_ms, logged_at "
                f"FROM {self._table_name('cost_log')}"
            )
            params: list[object] = []
            if pipeline_id is not None:
                statement += " WHERE pipeline_id = %s"
                params.append(pipeline_id)
            statement += " ORDER BY logged_at DESC LIMIT %s"
            params.append(max(1, limit))
            cursor.execute(statement, tuple(params))
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        return [
            {
                "turn_id": str(row["turn_id"]),
                "pipeline_id": row["pipeline_id"],
                "agent_id": str(row["agent_id"]),
                "model": str(row["model"]),
                "input_tokens": int(row["input_tokens"]),
                "output_tokens": int(row["output_tokens"]),
                "cache_read_tokens": int(row["cache_read_tokens"]),
                "cost_usd": float(row["cost_usd"]),
                "latency_ms": int(row["latency_ms"] or 0),
                "logged_at": float(row["logged_at"]),
            }
            for row in rows
        ]

    def _row_to_chunk(self, row: dict[str, Any]) -> SubconsciousChunk:
        created_at = float(row["created_at"])
        raw_meta = row.get("meta")
        meta = json.loads(raw_meta) if isinstance(raw_meta, str) and raw_meta else (raw_meta if isinstance(raw_meta, dict) else {})
        return SubconsciousChunk(
            chunk_id=str(row["chunk_id"]),
            layer=str(row["layer"]),
            content=str(row["content"]),
            src=str(row["src"]),
            written_by=str(row["written_by"]),
            caused_by=row["caused_by"],
            conscious_hash=row["conscious_hash"],
            evidence_id=row["evidence_id"],
            generation=int(row["generation"]),
            base_trust=float(row["base_trust"]),
            written_at_drift=float(row["written_at_drift"]) if row.get("written_at_drift") is not None else 0.0,
            result_confidence=row["result_confidence"],
            result_attempts=row["result_attempts"],
            conditions=self._decode_json_list(row["conditions"]),
            valid_while=row["valid_while"],
            expiry=row["expiry"],
            owner=row["owner"],
            chunk_type=str(row["chunk_type"]),
            pipeline_id=row["pipeline_id"],
            scope=str(row["scope"]),
            zone=str(row["zone"]),
            schema_version=int(row["schema_version"]),
            supersedes=row["supersedes"],
            source_refs=self._decode_json_list(row["source_refs"]),
            raw_ref=meta.get("raw_ref") if isinstance(meta, dict) else None,
            age_seconds=max(0.0, time.time() - created_at),
            retrieval_count=int(row["retrieval_count"]) if row.get("retrieval_count") is not None else 0,
            last_retrieved_at=float(row["last_retrieved_at"]) if row.get("last_retrieved_at") is not None else None,
            dissent_count=int(row["dissent_count"]) if row.get("dissent_count") is not None else 0,
            verified=bool(row.get("verified")) if row.get("verified") is not None else False,
            embedding=self._decode_embedding(row.get("embedding")),
            valid_from=float(row["valid_from"]) if row.get("valid_from") is not None else None,
            valid_to=float(row["valid_to"]) if row.get("valid_to") is not None else None,
            superseded_by=row.get("superseded_by"),
        )

    def _decode_json_list(self, value: Any) -> list[str]:
        if isinstance(value, list):
            return [str(item) for item in value]
        if value in (None, ""):
            return []
        if isinstance(value, str):
            return [str(item) for item in json.loads(value)]
        raise TypeError(f"Unsupported JSON list payload: {type(value)!r}")

    def _decode_embedding(self, value: Any) -> list[float] | None:
        if value in (None, ""):
            return None
        if isinstance(value, list):
            return [float(item) for item in value]
        if isinstance(value, tuple):
            return [float(item) for item in value]
        if isinstance(value, str):
            text = value.strip()
            if not text:
                return None
            if text.startswith("[") and text.endswith("]"):
                return parse_pgvector_text(text)
        return None

    def _row_vector_score(
        self, row: dict[str, Any], query_embedding: list[float] | None
    ) -> float | None:
        if query_embedding is None:
            return None
        if "vec_distance" in row:
            return similarity_from_cosine_distance(row["vec_distance"])
        return self._vector_similarity_score(
            query_embedding=query_embedding, row_embedding=row.get("embedding")
        )

    def _attach_embeddings(
        self, results: list[SubconsciousChunk], rows: list[dict[str, Any]]
    ) -> None:
        """Set ``chunk.embedding`` on returned results (MMR selection reads it)."""
        by_id = {
            str(row["chunk_id"]): row["embedding"]
            for row in rows
            if "chunk_id" in row and "embedding" in row
        }
        for chunk in results:
            if chunk.chunk_id in by_id:
                chunk.embedding = self._decode_embedding(by_id[chunk.chunk_id])

    def _vector_similarity_score(
        self,
        *,
        query_embedding: list[float] | None,
        row_embedding: Any,
    ) -> float | None:
        if query_embedding is None:
            return None
        candidate = self._decode_embedding(row_embedding)
        if not candidate or len(candidate) != len(query_embedding):
            return None
        dot = sum(left * right for left, right in zip(query_embedding, candidate, strict=True))
        query_norm = math.sqrt(sum(value * value for value in query_embedding))
        candidate_norm = math.sqrt(sum(value * value for value in candidate))
        if query_norm == 0.0 or candidate_norm == 0.0:
            return None
        cosine = dot / (query_norm * candidate_norm)
        cosine = max(-1.0, min(1.0, cosine))
        return (cosine + 1.0) / 2.0

    def _with_runtime_age(self, chunk: SubconsciousChunk) -> SubconsciousChunk:
        return chunk.model_copy(update={"age_seconds": max(0.0, chunk.age_seconds)})

    def _validate_chunk_for_write(self, chunk: SubconsciousChunk) -> SubconsciousChunk:
        validated = SubconsciousChunk.model_validate(chunk.model_dump())
        return self._with_runtime_age(validated)

    def _assert_src_immutable(self, connection: Any, chunk: SubconsciousChunk) -> None:
        """Reject a write that reuses an existing ``chunk_id`` unless it
        comes from the same author and pipeline -- see the matching fix/comment in
        ``ncp/stores/sqlite.py`` (docs/NCP_SILENT_DISCONNECT_AUDIT.md
        finding 9)."""
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql(
                    "SELECT src, written_by, pipeline_id"
                    " FROM {schema}.{prefix}chunks WHERE chunk_id = %s"
                ),
                (chunk.chunk_id,),
            )
            row = self._fetchone(cursor)
        finally:
            self._close_cursor(cursor)
        if row is None:
            return
        existing_src = str(row["src"])
        if existing_src != chunk.src:
            raise ValueError(
                f"src is immutable for chunk_id={chunk.chunk_id}: existing={existing_src} new={chunk.src}"
            )
        existing_written_by = str(row["written_by"])
        if existing_written_by != chunk.written_by:
            raise ValueError(
                f"written_by is immutable for chunk_id={chunk.chunk_id}: "
                f"existing={existing_written_by} new={chunk.written_by}"
            )
        existing_pipeline_id = row["pipeline_id"]
        if existing_pipeline_id != chunk.pipeline_id:
            raise ValueError(
                f"pipeline_id is immutable for chunk_id={chunk.chunk_id}: "
                f"existing={existing_pipeline_id} new={chunk.pipeline_id}"
            )

    def _is_duplicate(self, connection: Any, chunk: SubconsciousChunk) -> bool:
        # Bounded, most-recent-first scan (mirrors _edge_inference_candidates):
        # working-zone row count is already capped by max_working_chunks, but
        # "proven"/"global" zones are not, so an unbounded scan here made every
        # write to a long-lived non-working (zone, layer, pipeline_id) strictly
        # slower forever as that combination accumulated rows.
        limit = self.config.dedup_scan_limit if self.config is not None else 200
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql(
                    """
                    SELECT content, chunk_id FROM {schema}.{prefix}chunks
                    WHERE zone = %s AND layer = %s AND COALESCE(pipeline_id, '') = COALESCE(%s, '')
                      AND chunk_id != %s
                    ORDER BY created_at DESC
                    LIMIT %s
                    """
                ),
                (chunk.zone, chunk.layer, chunk.pipeline_id, chunk.chunk_id, max(0, int(limit))),
            )
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        # A declared correction is never a duplicate of the chunk it supersedes.
        superseded = set(parse_supersedes_ids(chunk.supersedes))
        return any(
            is_near_duplicate(chunk.content, str(row["content"]))
            for row in rows
            if row.get("chunk_id") not in superseded
        )

    def _is_merged_away(self, connection: Any, chunk_id: str) -> bool:
        """True when consolidation retired ``chunk_id``; see ``SQLiteStore._is_merged_away``."""
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql(
                    "SELECT 1 FROM {schema}.{prefix}chunk_aliases WHERE alias_id = %s"
                    " AND NOT EXISTS (SELECT 1 FROM {schema}.{prefix}chunks WHERE chunk_id = %s)"
                ),
                (chunk_id, chunk_id),
            )
            return cursor.fetchone() is not None
        finally:
            self._close_cursor(cursor)

    def vacuum(self, older_than_seconds: float, dry_run: bool = False) -> dict[str, int]:
        """Delete aged rows from append-only tables; mirrors ``SQLiteStore.vacuum``."""
        cutoff = _vacuum_cutoff(older_than_seconds)
        counts: dict[str, int] = {}
        with self._connect() as connection:
            for table, where, params in self._vacuum_plan(cutoff):
                verb = "SELECT COUNT(*) AS count FROM" if dry_run else "DELETE FROM"
                cursor = connection.cursor()
                try:
                    cursor.execute(f"{verb} {self._table_name(table)} t WHERE {where}", params)
                    if dry_run:
                        row = self._fetchone(cursor)
                        counts[table] = int(row["count"]) if row is not None else 0
                    else:
                        counts[table] = max(0, int(getattr(cursor, "rowcount", 0) or 0))
                finally:
                    self._close_cursor(cursor)
        return counts

    def _is_forgotten(self, connection: Any, chunk_id: str) -> bool:
        """True when ``forget`` left its non-expiring tombstone for ``chunk_id``."""
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql("SELECT 1 FROM {schema}.{prefix}tombstones WHERE chunk_id = %s AND expires_at >= %s"),
                (chunk_id, FORGET_TOMBSTONE_EXPIRES_AT),
            )
            return cursor.fetchone() is not None
        finally:
            self._close_cursor(cursor)

    def _forget_targets(
        self,
        connection: Any,
        chunk_ids: Sequence[str],
        written_by: str | None,
        pipeline_id: str | None,
    ) -> list[tuple[dict[str, Any], str]]:
        """Selected chunks plus their raw_ref backups, as ``(row, kind)``."""
        ids, written_by, pipeline_id = _forget_selector(chunk_ids, written_by, pipeline_id)
        clauses: list[str] = []
        params: list[object] = []
        if written_by is not None:
            clauses.append("written_by = %s")
            params.append(written_by)
        if pipeline_id is not None:
            # A pipeline selector never reaches cross-pipeline (global) memory.
            clauses.append("pipeline_id = %s AND COALESCE(scope, 'pipeline') <> 'global'")
            params.append(pipeline_id)
        chunks = self._table_name("chunks")

        def select(where: list[str], where_params: list[object]) -> list[dict[str, Any]]:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    f"SELECT chunk_id, pipeline_id, scope, layer, src, written_by, content, meta"
                    f" FROM {chunks} WHERE {' AND '.join(where)} ORDER BY created_at, chunk_id",
                    where_params,
                )
                return self._fetchall(cursor)
            finally:
                self._close_cursor(cursor)

        selected: dict[str, dict[str, Any]] = {}
        batches: list[list[str] | None] = (
            [ids[i:i + _FORGET_BATCH] for i in range(0, len(ids), _FORGET_BATCH)] if ids else [None]
        )
        for batch in batches:
            where = list(clauses)
            batch_params = list(params)
            if batch is not None:
                where.append(f"chunk_id IN ({', '.join(['%s'] * len(batch))})")
                batch_params.extend(batch)
            for row in select(where, batch_params):
                selected[str(row["chunk_id"])] = row
        targets: list[tuple[dict[str, Any], str]] = [(row, "chunk") for row in selected.values()]
        # The backup holding the original text a noise-filtered chunk came from.
        backups: dict[str, object] = {}
        for row in selected.values():
            meta = row.get("meta")
            if isinstance(meta, str):
                try:
                    meta = json.loads(meta)
                except ValueError:
                    meta = None
            raw_ref = meta.get("raw_ref") if isinstance(meta, dict) else None
            if isinstance(raw_ref, str) and raw_ref and raw_ref not in selected:
                backups.setdefault(raw_ref, row["pipeline_id"])
        for backup_id, owner_pipeline in backups.items():
            for row in select(["chunk_id = %s"], [backup_id]):
                if row["pipeline_id"] == owner_pipeline:
                    targets.append((row, "raw_ref"))
        return targets

    @contextmanager
    def policy_transaction(self, workspace_id: str, project_id: str) -> Iterator[PolicyTables]:
        with self._connect() as connection:
            cursor = connection.cursor()

            def execute(statement: str, values: tuple[Any, ...]) -> list[dict[str, Any]]:
                cursor.execute(statement.replace("{t}", self._table_name("")).replace("?", "%s"), values)
                return self._fetchall(cursor) if cursor.description is not None else []

            try:
                if getattr(connection, "autocommit", False) is True:  # a caller's connection
                    cursor.execute("BEGIN")
                # The server or role default may be off.
                cursor.execute("SET LOCAL synchronous_commit = on")
                # A statement after this one sees what the last holder has committed.
                cursor.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                               (json.dumps(["ncp.policy", self._table_name(""), workspace_id, project_id]),))
                yield PolicyTables(execute, workspace_id, project_id)
            finally:
                self._close_cursor(cursor)

    def get_sidecar_witness(self, project: str) -> str | None:
        with self._connect() as connection:
            return self._sidecar_witness(connection, project)

    def _sidecar_witness(self, connection: Any, project: str) -> str | None:
        cursor = connection.cursor()
        try:
            cursor.execute(
                self._sql("SELECT record FROM {schema}.{prefix}sidecar_witness WHERE project = %s"),
                (project,),
            )
            rows = self._fetchall(cursor)
        finally:
            self._close_cursor(cursor)
        return str(rows[0]["record"]) if rows else None

    def swap_sidecar_witness(self, project: str, old: str | None, new: str | None) -> bool:
        params: tuple[str | None, ...]
        if old is None:
            if new is None:
                raise ValueError("removing a sidecar witness record takes the record to remove")
            statement = (
                "INSERT INTO {schema}.{prefix}sidecar_witness (project, record) VALUES (%s, %s)"
                " ON CONFLICT DO NOTHING"
            )
            params = (project, new)
        elif new is None:
            statement = "DELETE FROM {schema}.{prefix}sidecar_witness WHERE project = %s AND record = %s"
            params = (project, old)
        else:
            statement = "UPDATE {schema}.{prefix}sidecar_witness SET record = %s WHERE project = %s AND record = %s"
            params = (new, project, old)
        with self._connect() as connection:
            cursor = connection.cursor()
            try:
                # The server or role default may be off.
                cursor.execute("SET LOCAL synchronous_commit = on")
                cursor.execute(self._sql(statement), params)
                changed = cursor.rowcount == 1
            finally:
                self._close_cursor(cursor)
        return changed

    def forget_candidates(
        self,
        *,
        chunk_ids: Sequence[str] = (),
        written_by: str | None = None,
        pipeline_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """List what ``forget`` would delete; see ``BaseStore.forget_candidates``."""
        with self._connect() as connection:
            targets = self._forget_targets(connection, chunk_ids, written_by, pipeline_id)
        return [
            {
                "chunk_id": str(row["chunk_id"]),
                "kind": kind,
                "pipeline_id": row["pipeline_id"],
                "scope": row["scope"],
                "layer": row["layer"],
                "src": row["src"],
                "written_by": row["written_by"],
                "preview": " ".join(str(row["content"]).split())[:80],
            }
            for row, kind in targets
        ]

    def forget(
        self,
        *,
        chunk_ids: Sequence[str] = (),
        written_by: str | None = None,
        pipeline_id: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, int]:
        """Delete chunks on request and tombstone them; mirrors ``SQLiteStore.forget``."""
        counts = {
            name: 0
            for name in (
                "chunks", "raw_ref_chunks", "chunk_edges", "turn_chunks", "chunk_aliases",
                "outcome_applications", "dissent_log", "memo_entries", "tombstones",
            )
        }
        with self._connect() as connection:
            targets = self._forget_targets(connection, chunk_ids, written_by, pipeline_id)
            ids = [str(row["chunk_id"]) for row, _ in targets]
            counts["chunks"] = sum(1 for _, kind in targets if kind == "chunk")
            counts["raw_ref_chunks"] = len(targets) - counts["chunks"]
            counts["tombstones"] = len(ids)
            now = time.time()
            for start in range(0, len(ids), _FORGET_BATCH):
                batch = ids[start:start + _FORGET_BATCH]
                marks = ", ".join(["%s"] * len(batch))
                memo_where = " OR ".join("position(%s in chunk_ids) > 0" for _ in batch)
                plan: list[tuple[str, str, list[object]]] = [
                    ("chunk_edges", f"src_chunk_id IN ({marks}) OR dst_chunk_id IN ({marks})", batch + batch),
                    ("turn_chunks", f"chunk_id IN ({marks})", batch),
                    ("chunk_aliases", f"alias_id IN ({marks}) OR target_id IN ({marks})", batch + batch),
                    ("outcome_applications", f"chunk_id IN ({marks})", batch),
                    ("dissent_log", f"chunk_id IN ({marks})", batch),
                    ("memo_entries", memo_where, [f'"{chunk_id}"' for chunk_id in batch]),
                ]
                for table, where, params in plan:
                    verb = "SELECT COUNT(*) AS count FROM" if dry_run else "DELETE FROM"
                    cursor = connection.cursor()
                    try:
                        cursor.execute(f"{verb} {self._table_name(table)} WHERE {where}", params)
                        if dry_run:
                            row = self._fetchone(cursor)
                            counts[table] += int(row["count"]) if row is not None else 0
                        else:
                            counts[table] += max(0, int(getattr(cursor, "rowcount", 0) or 0))
                    finally:
                        self._close_cursor(cursor)
                if dry_run:
                    continue
                cursor = connection.cursor()
                try:
                    cursor.execute(f"DELETE FROM {self._table_name('chunks')} WHERE chunk_id IN ({marks})", batch)
                    for chunk_id in batch:
                        cursor.execute(
                            self._sql(
                                "INSERT INTO {schema}.{prefix}tombstones"
                                " (chunk_id, forward_ref, tombstoned_at, expires_at) VALUES (%s, NULL, %s, %s)"
                                " ON CONFLICT (chunk_id) DO UPDATE SET forward_ref = NULL,"
                                " tombstoned_at = EXCLUDED.tombstoned_at, expires_at = EXCLUDED.expires_at"
                            ),
                            (chunk_id, now, FORGET_TOMBSTONE_EXPIRES_AT),
                        )
                finally:
                    self._close_cursor(cursor)
        return counts

    def _vacuum_plan(self, cutoff: float) -> list[tuple[str, str, tuple[object, ...]]]:
        """Postgres twin of ``ncp.stores.sqlite._sqlite_vacuum_plan`` (rows aliased ``t``)."""
        live_chunk = (
            f"SELECT chunk_id FROM {self._table_name('chunks')}"
            f" UNION SELECT alias_id FROM {self._table_name('chunk_aliases')}"
            f" UNION SELECT chunk_id FROM {self._table_name('tombstones')}"
        )
        terminal = ", ".join(f"'{status}'" for status in sorted(TASK_TERMINAL_STATUSES))
        tasks = self._table_name("tasks")
        return [
            (
                "conscious_log",
                f"t.logged_at < %s AND EXISTS (SELECT 1 FROM {self._table_name('conscious_log')} n"
                " WHERE n.agent_id = t.agent_id AND n.pipeline_id IS NOT DISTINCT FROM t.pipeline_id"
                " AND (n.logged_at > t.logged_at OR (n.logged_at = t.logged_at AND n.log_id > t.log_id)))",
                (cutoff,),
            ),
            ("cost_log", "t.logged_at < %s", (cutoff,)),
            ("embedding_cost_log", "t.logged_at < %s", (cutoff,)),
            ("drift_history", "t.ts < %s", (cutoff,)),
            ("turn_chunks", f"t.created_at < %s OR t.chunk_id NOT IN ({live_chunk})", (cutoff,)),
            ("outcomes", "t.consumed = 1 AND t.created_at < %s", (cutoff,)),
            (
                "outcome_applications",
                f"t.applied_at < %s AND t.outcome_id NOT IN"
                f" (SELECT outcome_id FROM {self._table_name('outcomes')} WHERE consumed = 0)",
                (cutoff,),
            ),
            ("dissent_log", f"t.created_at < %s AND t.chunk_id NOT IN ({live_chunk})", (cutoff,)),
            (
                "tasks",
                f"t.status IN ({terminal}) AND t.updated_at < %s AND t.task_id NOT IN ("
                f"SELECT parent_task_id FROM {tasks}"
                f" WHERE parent_task_id IS NOT NULL AND status NOT IN ({terminal}))",
                (cutoff,),
            ),
            (
                "chunk_edges",
                f"t.src_chunk_id NOT IN ({live_chunk}) OR t.dst_chunk_id NOT IN ({live_chunk})",
                (),
            ),
        ]

    def _soft_gc(self, connection: Any) -> None:
        now = time.time()
        for table in ("tombstones", "whispers", "turn_records"):
            cursor = connection.cursor()
            try:
                cursor.execute(
                    self._sql(f"DELETE FROM {{schema}}.{{prefix}}{table} WHERE expires_at <= %s"),
                    (now,),
                )
            finally:
                self._close_cursor(cursor)
        # WI-006: reclaim chunks whose expiry has passed.
        chunk_cursor = connection.cursor()
        try:
            chunk_cursor.execute(
                self._sql("DELETE FROM {schema}.{prefix}chunks WHERE expiry IS NOT NULL AND expiry <= %s"),
                (now,),
            )
        finally:
            self._close_cursor(chunk_cursor)

    def _hard_gc(self, connection: Any, *, pipeline_id: str | None) -> None:
        """Cap one pipeline's working zone; see ``SQLiteStore._hard_gc``.

        Evicts lowest trust/recency score first, never ``user_verified``
        chunks, and scopes ``pipeline_id=None`` to ``pipeline_id IS NULL``.
        """
        # WI-006: drop expired chunks before evaluating overflow capacity.
        expiry_cursor = connection.cursor()
        try:
            expiry_cursor.execute(
                self._sql("DELETE FROM {schema}.{prefix}chunks WHERE expiry IS NOT NULL AND expiry <= %s"),
                (time.time(),),
            )
        finally:
            self._close_cursor(expiry_cursor)
        if pipeline_id is None:
            clause = "pipeline_id IS NULL AND zone = 'working'"
            params: tuple[object, ...] = ()
        else:
            clause = "pipeline_id = %s AND zone = 'working'"
            params = (pipeline_id,)
        count_cursor = connection.cursor()
        try:
            count_cursor.execute(
                self._sql(f"SELECT COUNT(*) AS count FROM {{schema}}.{{prefix}}chunks WHERE {clause}"),
                params,
            )
            row = self._fetchone(count_cursor)
        finally:
            self._close_cursor(count_cursor)
        count = int(row["count"]) if row is not None else 0
        if count <= self.max_working_chunks:
            return
        overflow = count - self.gc_threshold
        if overflow <= 0:
            return
        candidates_cursor = connection.cursor()
        try:
            candidates_cursor.execute(
                self._sql(
                    f"""
                    SELECT chunk_id, created_at, base_trust, generation, written_at_drift
                    FROM {{schema}}.{{prefix}}chunks
                    WHERE {clause} AND src != 'user_verified'
                    """
                ),
                params,
            )
            rows = self._fetchall(candidates_cursor)
        finally:
            self._close_cursor(candidates_cursor)
        evict_ids = [str(row["chunk_id"]) for row in self._eviction_order(rows)[:overflow]]
        if not evict_ids:
            return
        delete_cursor = connection.cursor()
        try:
            delete_cursor.executemany(
                self._sql("DELETE FROM {schema}.{prefix}chunks WHERE chunk_id = %s"),
                [(chunk_id,) for chunk_id in evict_ids],
            )
        finally:
            self._close_cursor(delete_cursor)

    def _eviction_order(self, rows: Sequence[Any]) -> list[Any]:
        """Sort eviction candidates lowest trust/recency score first."""
        now = time.time()
        return sorted(
            rows,
            key=lambda row: score_trust_recency_candidate(
                self.retrieval_policy,
                created_at=float(row["created_at"]),
                now=now,
                base_trust=float(row["base_trust"]),
                generation=int(row["generation"]),
                written_at_drift=float(row["written_at_drift"]) if row["written_at_drift"] is not None else 0.0,
            ),
        )

    def _enforce_retention(self, connection: Any, *, pipeline_id: str | None) -> None:
        cap = self.max_working_chunks_per_pipeline
        if pipeline_id is None:
            clause = "pipeline_id IS NULL AND zone = 'working'"
            params: tuple[object, ...] = ()
        else:
            clause = "pipeline_id = %s AND zone = 'working'"
            params = (pipeline_id,)
        count_cursor = connection.cursor()
        try:
            count_cursor.execute(
                self._sql(f"SELECT COUNT(*) AS count FROM {{schema}}.{{prefix}}chunks WHERE {clause}"),
                params,
            )
            row = self._fetchone(count_cursor)
        finally:
            self._close_cursor(count_cursor)
        count = int(row["count"]) if row is not None else 0
        if count <= cap:
            return
        candidates_cursor = connection.cursor()
        try:
            candidates_cursor.execute(
                self._sql(
                    f"""
                    SELECT chunk_id, created_at, base_trust, generation, written_at_drift
                    FROM {{schema}}.{{prefix}}chunks
                    WHERE {clause} AND src != 'user_verified'
                    """
                ),
                params,
            )
            rows = self._fetchall(candidates_cursor)
        finally:
            self._close_cursor(candidates_cursor)
        scored = self._eviction_order(rows)
        overflow = count - cap
        evict_ids = [str(row["chunk_id"]) for row in scored[:overflow]]
        if not evict_ids:
            return
        delete_cursor = connection.cursor()
        try:
            delete_cursor.executemany(
                self._sql("DELETE FROM {schema}.{prefix}chunks WHERE chunk_id = %s"),
                [(chunk_id,) for chunk_id in evict_ids],
            )
        finally:
            self._close_cursor(delete_cursor)
        self.retention_evictions += len(evict_ids)

    def _close_cursor(self, cursor: Any) -> None:
        close = getattr(cursor, "close", None)
        if callable(close):
            close()


def infra_hint(project_root: str | Path) -> str:
    root = Path(project_root)
    return (
        f"Start local Postgres/pgvector with {root / 'scripts' / 'infra_up.sh'} and set "
        "NCP_PGVECTOR_DSN plus NCP_STORE_TYPE=pgvector when you want to exercise the durable store path."
    )
