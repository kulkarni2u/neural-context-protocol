"""AsyncPgvectorStore — native async pgvector store using psycopg3 + psycopg_pool.

Eliminates the `anyio.to_thread.run_sync` shim for the hot async path used by
`Assembler.post_turn_async` (async_write, async_log_turn_record, async_log_conscious,
async_log_cost) and the read path (async_query, async_resolve_recent_ref).

Whisper methods (async_emit_whisper, async_drain_whispers) still delegate to the
underlying Redis coordination, which has its own async semantics.

Sync abstract methods all raise NotImplementedError — this store is async-native.
Use PgvectorStore for synchronous callers.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import sys
import time
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import replace as dataclass_replace
from typing import Any, AsyncIterator
from uuid import uuid4

import anyio
import structlog

from ncp.config import NCPConfig
from ncp.memory_policy import SourceAuthority, clamp_chunk_to_sources
from ncp.stores.base import (
    FORGET_TOMBSTONE_EXPIRES_AT,
    BaseStore,
    NCPStoreError,
    NCPStoreUnavailableError,
    _validate_turn_chunk_relation,
    complete_turn_sources,
    merge_outcome_chunk_rows,
    resolve_gc_limits,
    turn_source_rows,
)
from ncp.stores import overview_sql, task_sql
from ncp.stores.overview_facts import INBOX_MIN_CONFIDENCE, inbox_counts, live_whispers, newest_results, whisper_activity
from ncp.stores.bitemporal import collect_successor_ids, filter_bitemporal
from ncp.stores.graph import (
    backfill_edges_for_chunk,
    infer_edges_for_chunk,
    may_supersede,
    parse_supersedes_ids,
    edge_target_hidden,
    resolve_caused_by_fallback,
)
from ncp.stores.improvement_common import ATTEMPT_LIST_FIELDS, validate_attempt_fields
from ncp.stores.pgvector import (
    _DROP_TURN_SOURCES,
    DEFAULT_RETRIEVAL_POLICY,
    PGVECTOR_SCHEMA_TEMPLATE,
    PgvectorStore,
    _validate_identifier,
    calibration_lock_key,
    consolidation_lock_key,
    tombstones_statement,
)
from ncp.stores.pgvector_schema import SchemaSetup, next_step
from ncp.stores.redis_coordination import AsyncRedisCoordination
from ncp.stores.retrieval import (
    PG_CHUNK_COLUMNS,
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
from ncp.tokens import estimate_tokens
from ncp.types import (
    CalibrationReport,
    ChunkEdge,
    ConsciousBlock,
    ConsolidationReport,
    ImprovementAttempt,
    ImprovementProblem,
    OutcomeStats,
    NCPResponse,
    DecisionRecord,
    OutcomeRecord,
    SubconsciousChunk,
    TaskOpResult,
    TaskRecord,
    TaskStatus,
    TurnRecord,
    Whisper,
)

_logger = structlog.get_logger(__name__)
_IN_BATCH = 500  # ids per IN (...) query

logger = logging.getLogger("ncp")


def _eviction_order(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Sort eviction candidates lowest trust/recency score first."""
    now = time.time()
    return sorted(
        rows,
        key=lambda row: score_trust_recency_candidate(
            DEFAULT_RETRIEVAL_POLICY,
            created_at=float(row["created_at"]),
            now=now,
            base_trust=float(row["base_trust"]),
            generation=int(row["generation"]),
            written_at_drift=float(row["written_at_drift"]) if row["written_at_drift"] is not None else 0.0,
        ),
    )


class AsyncPgvectorStore(BaseStore):
    """Async-native pgvector store.

    All eight `async_*` methods use psycopg3 native async I/O instead of
    `anyio.to_thread.run_sync`. Sync abstract methods raise `NotImplementedError`.
    """

    def __init__(
        self,
        dsn: str,
        *,
        schema: str = "ncp",
        table_prefix: str = "ncp_",
        min_pool_connections: int = 2,
        max_pool_connections: int = 10,
        open_pool: bool = False,
        max_working_chunks: int | None = None,
        gc_threshold: int | None = None,
        max_working_chunks_per_pipeline: int = 0,
        redis_url: str | None = None,
        redis_stream: str = "ncp:whispers",
        coordination: AsyncRedisCoordination | None = None,
        embedding_adapter: object | None = None,
        ivfflat_probes: int = 10,
        retrieval_policy: RetrievalPolicy | None = None,
        config: NCPConfig | None = None,
    ) -> None:
        self.dsn = dsn
        self.schema = _validate_identifier(schema, field="schema")
        self.table_prefix = _validate_identifier(table_prefix, field="table_prefix")
        self._min_pool = min_pool_connections
        self._max_pool = max_pool_connections
        # Explicit arguments win; otherwise [pipeline] config, else 500/400.
        self.max_working_chunks, self.gc_threshold = resolve_gc_limits(
            max_working_chunks, gc_threshold, config
        )
        self.max_working_chunks_per_pipeline = max_working_chunks_per_pipeline
        self.retention_evictions = 0
        # CAP-C7/WI-P2: see SQLiteStore.last_write_inferred_edge_count.
        self.last_write_inferred_edge_count = 0
        self.reputation_gain = 4.0
        self.reputation_forget = 0.99
        self.reputation_confidence_k = 20
        self._embedding_adapter: object | None = embedding_adapter
        # WI: running estimate of tokens fed into `_embedding_adapter.embed()`
        # calls made by this store instance (write-time + query-time). Zero
        # when no embedding adapter is configured. In-memory only, not
        # persisted -- consumed by benchmarks/costs accounting.
        self._embedding_calls_tokens_est: int = 0
        self._retrieval_fallback_count: int = 0
        self._ivfflat_probes = ivfflat_probes
        self._apool: Any = None
        self._init_lock = anyio.Lock()
        self._acoordination: AsyncRedisCoordination | None = coordination or (
            AsyncRedisCoordination(redis_url, stream=redis_stream) if redis_url else None
        )

        if open_pool:
            raise ValueError(
                "open_pool=True cannot be used in __init__ (no async context). "
                "Call await store.open() or use it as an async context manager."
            )

        try:
            from psycopg_pool import AsyncConnectionPool as _ACP  # type: ignore[import]
            self._pool_cls = _ACP
        except ImportError as exc:  # pragma: no cover
            raise NCPStoreUnavailableError(
                "AsyncPgvectorStore requires psycopg and psycopg_pool. "
                "Install with: pip install 'neural-context-protocol[pgvector]'"
            ) from exc

        from ncp.config import load_config
        from ncp.stores.rerank import Reranker
        try:
            cfg = config or load_config()
            self.config = cfg
            self.reranker = Reranker(cfg)
            self.retrieval_policy = retrieval_policy or RetrievalPolicy(
                generation_penalty_base=cfg.retrieval_generation_penalty_base
            )
        except Exception:
            self.config = None
            self.retrieval_policy = retrieval_policy or DEFAULT_RETRIEVAL_POLICY

            class DummyConfig:
                rerank_enabled = False
                rerank_provider = "local"
                rerank_model = None
                values: dict = {}
            self.reranker = Reranker(DummyConfig())  # type: ignore[arg-type]

    # ------------------------------------------------------------------
    # Pool lifecycle
    # ------------------------------------------------------------------

    async def open(self) -> None:
        """Open the async connection pool and create schema if needed."""
        if self._apool is None:
            async with self._init_lock:
                await self._open_unlocked()

    async def _open_unlocked(self) -> None:
        """Open pool and initialize schema; caller must hold ``self._init_lock``."""
        if self._apool is not None:
            return
        pool = self._pool_cls(
            conninfo=self.dsn,
            min_size=self._min_pool,
            max_size=self._max_pool,
            open=False,
        )
        self._opening_pool = pool
        try:
            self._init_task = asyncio.current_task()
        except RuntimeError:
            self._init_task = None
        try:
            await pool.open()
            await self._ainit_db()
        except BaseException:  # being cancelled too: nobody else knows this pool
            with anyio.CancelScope(shield=True):
                try:
                    await pool.close()
                except Exception:
                    pass
            raise
        finally:
            self._opening_pool = None
            self._init_task = None
        self._apool = pool

    async def close(self) -> None:  # type: ignore[override]
        """Close and drain the async pool."""
        if self._apool is not None:
            try:
                await self._apool.close()
            except Exception:
                pass
            finally:
                self._apool = None

    @asynccontextmanager
    async def _aconnect(self) -> AsyncIterator[Any]:
        """Async context manager: borrow a connection, commit on success, rollback on error."""
        pool = self._apool
        if pool is None:
            opening_pool = getattr(self, "_opening_pool", None)
            init_task = getattr(self, "_init_task", None)
            try:
                cur_task = asyncio.current_task()
            except RuntimeError:
                cur_task = None
            if opening_pool is not None and cur_task is init_task:
                pool = opening_pool
            else:
                async with self._init_lock:
                    await self._open_unlocked()
                pool = self._apool
        async with pool.connection() as conn:
            try:
                yield conn
                await conn.commit()
            except Exception:
                await conn.rollback()
                raise

    @staticmethod
    @asynccontextmanager
    async def _ashared(conn: Any) -> AsyncIterator[Any]:
        """Yield an already-open connection; its owner commits or rolls back."""
        yield conn

    # ------------------------------------------------------------------
    # Schema init
    # ------------------------------------------------------------------

    async def _ainit_db(self) -> None:
        pool = getattr(self, "_opening_pool", None) or self._apool
        setup = SchemaSetup(PGVECTOR_SCHEMA_TEMPLATE, self.schema, self.table_prefix)
        while not setup.done:
            try:
                async with pool.connection() as conn:
                    try:
                        async with conn.cursor() as cur:
                            steps = setup.transaction()
                            step = next_step(steps)
                            while step is not None:
                                await cur.execute(*step)
                                step = next_step(steps, await cur.fetchall() if len(step) > 1 else None)
                        await conn.commit()
                    except Exception:
                        with suppress(Exception):  # a lost connection must not hide why it was lost
                            await conn.rollback()
                        raise
                setup.committed()
            except Exception as exc:
                await anyio.sleep(setup.pause(exc))

    # ------------------------------------------------------------------
    # SQL helpers (shared with sync store)
    # ------------------------------------------------------------------

    def _sql(self, statement: str) -> str:
        return statement.format(schema=self.schema, prefix=self.table_prefix)

    def _table_name(self, logical_name: str) -> str:
        return f"{self.schema}.{self.table_prefix}{logical_name}"

    async def _aload_reputation(
        self,
        connection: Any,
        identity_ids: set[str],
    ) -> dict[str, tuple[float, float]]:
        if not identity_ids:
            return {}
        placeholders = ", ".join(["%s"] * len(identity_ids))
        async with connection.cursor() as cursor:
            await cursor.execute(
                self._sql(
                    f"""
                    SELECT identity_id, alpha, beta
                    FROM {{schema}}.{{prefix}}reputation
                    WHERE identity_id IN ({placeholders})
                    """
                ),
                tuple(sorted(identity_ids)),
            )
            rows = await self._afetchall(cursor)
        return {
            str(row["identity_id"]): (float(row["alpha"]), float(row["beta"]))
            for row in rows
        }

    async def _aupsert_reputation_updates(
        self,
        connection: Any,
        updates: tuple[ReputationUpdate, ...],
        *,
        now: float,
    ) -> None:
        async with connection.cursor() as cursor:
            for update in updates:
                await cursor.execute(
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

    def _normalize_row(self, row: Any, description: Any) -> dict[str, Any]:
        if isinstance(row, dict):
            return row
        mapping = getattr(row, "_mapping", None)
        if mapping is not None:
            return dict(mapping)
        if description is None:
            raise TypeError("cursor description required to normalize rows")
        columns = [str(col[0]) for col in description]
        return {col: row[i] for i, col in enumerate(columns)}

    async def _afetchall(self, cursor: Any) -> list[dict[str, Any]]:
        rows = await cursor.fetchall()
        return [self._normalize_row(row, getattr(cursor, "description", None)) for row in rows]

    async def _afetchone(self, cursor: Any) -> dict[str, Any] | None:
        row = await cursor.fetchone()
        if row is None:
            return None
        return self._normalize_row(row, getattr(cursor, "description", None))

    def embedding_tokens_estimate(self) -> int:
        """Running estimate of tokens passed to `embedding_adapter.embed()`
        across this store instance's lifetime (write-time + query-time).
        Zero when no embedding adapter is configured."""
        return self._embedding_calls_tokens_est

    # ------------------------------------------------------------------
    # Overridden async_* methods — native psycopg3 async I/O
    # ------------------------------------------------------------------

    async def _try_embed(self, text: str, *, pipeline_id: str | None, op: str) -> list[float] | None:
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
            vector = await anyio.to_thread.run_sync(
                lambda: adapter.embed(text)  # type: ignore[union-attr]
            )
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
        await self.async_log_embedding_cost(pipeline_id=pipeline_id, op=op, text=text)
        return vector

    async def async_write(self, chunk: SubconsciousChunk, *, allow_duplicate: bool = False) -> bool:
        """Persist a chunk using native async DB I/O (no thread pool).

        Matches sync write() behavior: soft_gc → src_immutability → dedup →
        INSERT/upsert → hard_gc.
        """
        self.last_write_inferred_edge_count = 0
        chunk = self._validate_chunk_for_write(chunk)
        if self._embedding_adapter is not None and chunk.embedding is None:
            embedding_vec = await self._try_embed(
                chunk.content, pipeline_id=chunk.pipeline_id, op="write"
            )
            if embedding_vec is not None:
                chunk = chunk.model_copy(update={"embedding": embedding_vec})
        if chunk.embedding is not None and len(chunk.embedding) != 1536:
            raise ValueError(f"embedding must have 1536 dimensions, got {len(chunk.embedding)}")
        embedding_val = (
            "[" + ",".join(str(f) for f in chunk.embedding) + "]"
            if chunk.embedding is not None
            else None
        )
        async with self._aconnect() as conn:
            await self._async_soft_gc(conn)
            if await self._async_is_forgotten(conn, chunk.chunk_id) or await self._async_is_merged_away(
                conn, chunk.chunk_id
            ):
                return False
            await self._async_assert_src_immutable(conn, chunk)
            if not allow_duplicate and await self._async_is_duplicate(conn, chunk):
                return False
            backfilled_edges = backfill_edges_for_chunk(chunk)
            chunk = await self._async_assert_edge_targets_owned(conn, chunk, backfilled_edges)
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        """
                        INSERT INTO {schema}.{prefix}chunks (
                            chunk_id, pipeline_id, scope, zone, layer, chunk_type, content, src,
                            written_by, caused_by, conscious_hash, evidence_id, version, supersedes,
                            source_refs, schema_version, created_at, base_trust, generation,
                            result_confidence, result_attempts, conditions, valid_while, expiry,
                            owner, meta, embedding, verified, valid_from, valid_to, superseded_by
                        ) VALUES (
                            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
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
                        bool(chunk.verified),
                        chunk.valid_from,
                        chunk.valid_to,
                        chunk.superseded_by,
                    ),
                )
                affected_rows = getattr(cur, "rowcount", None)
            if isinstance(affected_rows, int) and affected_rows == 0:
                raise ValueError(
                    f"chunk ownership changed concurrently for chunk_id={chunk.chunk_id}"
                )
            if backfilled_edges:
                allowed = await self._async_filter_edges_by_pipeline_ownership(
                    conn, backfilled_edges
                )
                if allowed:
                    await self._async_upsert_chunk_edges_rows(conn, allowed)
            await self._async_clamp_forward_derivation_children(conn, chunk.chunk_id)
            if self.config is not None and self.config.infer_edges:
                inferred_edges = infer_edges_for_chunk(
                    chunk,
                    await self._async_edge_inference_candidates(
                        conn, chunk, limit=self.config.infer_scan_limit
                    ),
                    threshold=self.config.infer_similarity_threshold,
                    max_edges=self.config.infer_max_edges,
                    existing_dst_ids=await self._async_existing_refines_dst_ids(
                        conn, chunk.chunk_id
                    ),
                )
                if inferred_edges:
                    await self._async_upsert_chunk_edges_rows(conn, inferred_edges)
                self.last_write_inferred_edge_count = len(inferred_edges)
            await self._async_hard_gc(conn, pipeline_id=chunk.pipeline_id)
            if self.max_working_chunks_per_pipeline > 0 and chunk.zone == "working":
                await self._async_enforce_retention(conn, pipeline_id=chunk.pipeline_id)
        return True

    async def _async_is_merged_away(self, conn: Any, chunk_id: str) -> bool:
        """True when consolidation retired ``chunk_id``; see ``SQLiteStore._is_merged_away``."""
        async with conn.cursor() as cur:
            await cur.execute(
                self._sql(
                    "SELECT 1 FROM {schema}.{prefix}chunk_aliases WHERE alias_id = %s"
                    " AND NOT EXISTS (SELECT 1 FROM {schema}.{prefix}chunks WHERE chunk_id = %s)"
                ),
                (chunk_id, chunk_id),
            )
            return await cur.fetchone() is not None

    async def _async_edge_inference_candidates(
        self, conn: Any, chunk: SubconsciousChunk, *, limit: int
    ) -> list[SubconsciousChunk]:
        """Bounded, most-recent-first scan of same-pipeline chunks (CAP-C7/WI-P2).

        Exclusion (self, raw backups, empty content, existing edges) is owned
        by ``infer_edges_for_chunk`` -- this only bounds the scan so inference
        never issues an unbounded table read.
        """
        async with conn.cursor() as cur:
            await cur.execute(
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
            raw_rows = await cur.fetchall()
            description = cur.description
        rows = [self._normalize_row(r, description) for r in raw_rows]
        return [self._row_to_chunk(row) for row in rows]

    async def _async_existing_refines_dst_ids(self, conn: Any, src_chunk_id: str) -> set[str]:
        async with conn.cursor() as cur:
            await cur.execute(
                self._sql(
                    "SELECT dst_chunk_id FROM {schema}.{prefix}chunk_edges"
                    " WHERE src_chunk_id = %s AND edge_type = 'refines'"
                ),
                (src_chunk_id,),
            )
            raw_rows = await cur.fetchall()
            description = cur.description
        rows = [self._normalize_row(r, description) for r in raw_rows]
        return {str(row["dst_chunk_id"]) for row in rows}

    # ------------------------------------------------------------------
    # Async dedup/GC helpers — native async equivalents of PgvectorStore
    # ------------------------------------------------------------------

    async def _async_soft_gc(self, conn: Any) -> None:
        """Delete expired tombstones, whispers, turn_records, and chunks."""
        now = time.time()
        for table in ("tombstones", "whispers", "turn_records"):
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        f"DELETE FROM {{schema}}.{{prefix}}{table} WHERE expires_at <= %s"
                    ),
                    (now,),
                )
        # WI-006: reclaim chunks whose expiry has passed.
        async with conn.cursor() as cur:
            await cur.execute(
                self._sql(
                    "DELETE FROM {schema}.{prefix}chunks WHERE expiry IS NOT NULL AND expiry <= %s"
                ),
                (now,),
            )

    async def _async_is_forgotten(self, conn: Any, chunk_id: str) -> bool:
        """True when ``forget`` (sync stores) left its non-expiring tombstone."""
        async with conn.cursor() as cur:
            await cur.execute(
                self._sql("SELECT 1 FROM {schema}.{prefix}tombstones WHERE chunk_id = %s AND expires_at >= %s"),
                (chunk_id, FORGET_TOMBSTONE_EXPIRES_AT),
            )
            return await cur.fetchone() is not None

    async def _async_assert_src_immutable(self, conn: Any, chunk: SubconsciousChunk) -> None:
        """Raise ValueError if src, written_by, or pipeline_id changes for an existing
        chunk_id -- see the matching fix/comment in ``ncp/stores/sqlite.py``
        (docs/NCP_SILENT_DISCONNECT_AUDIT.md finding 9)."""
        async with conn.cursor() as cur:
            await cur.execute(
                self._sql(
                    "SELECT src, written_by, pipeline_id"
                    " FROM {schema}.{prefix}chunks WHERE chunk_id = %s"
                ),
                (chunk.chunk_id,),
            )
            raw = await cur.fetchone()
            description = cur.description
        if raw is None:
            return
        row = self._normalize_row(raw, description)
        existing_src = str(row["src"])
        if existing_src != chunk.src:
            raise ValueError(
                f"src is immutable for chunk_id={chunk.chunk_id}: "
                f"existing={existing_src} new={chunk.src}"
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

    async def _async_is_duplicate(self, conn: Any, chunk: SubconsciousChunk) -> bool:
        """Return True if a content-similar chunk exists in the same zone/layer/pipeline.

        Bounded, most-recent-first scan (mirrors _async_edge_inference_candidates):
        working-zone row count is already capped by max_working_chunks, but
        "proven"/"global" zones are not, so an unbounded scan here made every
        write to a long-lived non-working (zone, layer, pipeline_id) strictly
        slower forever as that combination accumulated rows.
        """
        limit = self.config.dedup_scan_limit if self.config is not None else 200
        async with conn.cursor() as cur:
            await cur.execute(
                self._sql(
                    """
                    SELECT content, chunk_id FROM {schema}.{prefix}chunks
                    WHERE zone = %s AND layer = %s
                      AND COALESCE(pipeline_id, '') = COALESCE(%s, '')
                      AND chunk_id != %s
                    ORDER BY created_at DESC
                    LIMIT %s
                    """
                ),
                (chunk.zone, chunk.layer, chunk.pipeline_id, chunk.chunk_id, max(0, int(limit))),
            )
            raw_rows = await cur.fetchall()
            description = cur.description
        rows = [self._normalize_row(r, description) for r in raw_rows]
        # A declared correction is never a duplicate of the chunk it supersedes.
        superseded = set(parse_supersedes_ids(chunk.supersedes))
        return any(
            is_near_duplicate(chunk.content, str(row["content"]))
            for row in rows
            if row.get("chunk_id") not in superseded
        )

    async def _async_hard_gc(self, conn: Any, *, pipeline_id: str | None) -> None:
        """Cap one pipeline's working zone; see ``SQLiteStore._hard_gc``.

        Evicts lowest trust/recency score first, never ``user_verified``
        chunks, and scopes ``pipeline_id=None`` to ``pipeline_id IS NULL``.
        """
        # WI-006: drop expired chunks before evaluating overflow capacity.
        async with conn.cursor() as cur:
            await cur.execute(
                self._sql(
                    "DELETE FROM {schema}.{prefix}chunks WHERE expiry IS NOT NULL AND expiry <= %s"
                ),
                (time.time(),),
            )
        if pipeline_id is None:
            clause = "pipeline_id IS NULL AND zone = 'working'"
            params: tuple[object, ...] = ()
        else:
            clause = "pipeline_id = %s AND zone = 'working'"
            params = (pipeline_id,)

        async with conn.cursor() as cur:
            await cur.execute(
                self._sql(
                    f"SELECT COUNT(*) AS count FROM {{schema}}.{{prefix}}chunks WHERE {clause}"
                ),
                params,
            )
            raw = await cur.fetchone()
            description = cur.description
        row = self._normalize_row(raw, description) if raw is not None else None
        count = int(row["count"]) if row is not None else 0
        if count <= self.max_working_chunks:
            return
        overflow = count - self.gc_threshold
        if overflow <= 0:
            return

        async with conn.cursor() as cur:
            await cur.execute(
                self._sql(
                    f"""
                    SELECT chunk_id, created_at, base_trust, generation, written_at_drift
                    FROM {{schema}}.{{prefix}}chunks
                    WHERE {clause} AND src != 'user_verified'
                    """
                ),
                params,
            )
            raw_rows = await cur.fetchall()
            description = cur.description
        rows = [self._normalize_row(r, description) for r in raw_rows]
        evict_ids = [str(r["chunk_id"]) for r in _eviction_order(rows)[:overflow]]
        if not evict_ids:
            return
        async with conn.cursor() as cur:
            await cur.executemany(
                self._sql("DELETE FROM {schema}.{prefix}chunks WHERE chunk_id = %s"),
                [(chunk_id,) for chunk_id in evict_ids],
            )

    async def _async_enforce_retention(self, conn: Any, *, pipeline_id: str | None) -> None:
        cap = self.max_working_chunks_per_pipeline
        if pipeline_id is None:
            clause = "pipeline_id IS NULL AND zone = 'working'"
            params: tuple[object, ...] = ()
        else:
            clause = "pipeline_id = %s AND zone = 'working'"
            params = (pipeline_id,)

        async with conn.cursor() as cur:
            await cur.execute(
                self._sql(f"SELECT COUNT(*) AS count FROM {{schema}}.{{prefix}}chunks WHERE {clause}"),
                params,
            )
            raw = await cur.fetchone()
            description = cur.description
        row = self._normalize_row(raw, description) if raw is not None else None
        count = int(row["count"]) if row is not None else 0
        if count <= cap:
            return

        async with conn.cursor() as cur:
            await cur.execute(
                self._sql(
                    f"""
                    SELECT chunk_id, created_at, base_trust, generation, written_at_drift
                    FROM {{schema}}.{{prefix}}chunks
                    WHERE {clause} AND src != 'user_verified'
                    """
                ),
                params,
            )
            raw_rows = await cur.fetchall()
            description = cur.description
        rows = [self._normalize_row(r, description) for r in raw_rows]

        scored = _eviction_order(rows)
        overflow = count - cap
        evict_ids = [str(row["chunk_id"]) for row in scored[:overflow]]
        if not evict_ids:
            return
        async with conn.cursor() as cur:
            await cur.executemany(
                self._sql("DELETE FROM {schema}.{prefix}chunks WHERE chunk_id = %s"),
                [(chunk_id,) for chunk_id in evict_ids],
            )
        self.retention_evictions += len(evict_ids)

    async def _async_apply_bitemporal_filter(
        self,
        conn: Any,
        rows: list[dict[str, Any]],
        *,
        as_of: float | None,
    ) -> list[dict[str, Any]]:
        """CAP-C5: apply bi-temporal visibility as a Python post-filter.

        See ``PgvectorStore._apply_bitemporal_filter`` for why this stays out
        of the SQL WHERE clause. Native async I/O for the one follow-up
        successor-timestamp lookup, reusing the caller's open connection.
        """
        now = time.time()
        if as_of is None:
            return filter_bitemporal(rows, as_of=None, now=now)
        successor_ids = collect_successor_ids(rows)
        successor_created_at: dict[str, float] = {}
        if successor_ids:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "SELECT chunk_id, created_at FROM {schema}.{prefix}chunks WHERE chunk_id = ANY(%s)"
                    ),
                    (list(successor_ids),),
                )
                succ_rows = await self._afetchall(cur)
            successor_created_at = {str(r["chunk_id"]): float(r["created_at"]) for r in succ_rows}
        return filter_bitemporal(rows, as_of=as_of, now=now, successor_created_at=successor_created_at)

    async def async_get_chunks_by_ids(
        self, ids: Sequence[str], *, as_of: float | None = None
    ) -> list[SubconsciousChunk]:
        unique_ids = [cid for cid in dict.fromkeys(ids) if cid]
        if not unique_ids:
            return []
        now = time.time()
        rows: list[dict[str, Any]] = []
        async with self._aconnect() as conn:
            for start in range(0, len(unique_ids), _IN_BATCH):
                batch = unique_ids[start:start + _IN_BATCH]
                placeholders = ",".join(["%s"] * len(batch))
                async with conn.cursor() as cur:
                    await cur.execute(
                        self._sql(
                            "SELECT * FROM {schema}.{prefix}chunks"
                            f" WHERE chunk_id IN ({placeholders})"
                            " AND chunk_id NOT IN (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                            " AND (expiry IS NULL OR expiry > %s)"
                        ),
                        (*batch, now),
                    )
                    rows.extend(await self._afetchall(cur))
            rows = await self._async_apply_bitemporal_filter(conn, rows, as_of=as_of)
        return [self._row_to_chunk(row) for row in rows]

    async def async_get_chunk_records_by_ids(self, ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        unique_ids = [cid for cid in dict.fromkeys(ids) if cid]
        if not unique_ids:
            return {}
        async with self._aconnect() as conn:
            return (await self._async_chunk_records(conn, unique_ids))[0]

    async def async_get_chunk_records_and_witness(
        self, ids: Sequence[str], project: str
    ) -> tuple[dict[str, dict[str, Any]], str | None]:
        unique_ids = [cid for cid in dict.fromkeys(ids) if cid]
        if not unique_ids:
            return {}, await self.async_get_sidecar_witness(project)
        async with self._aconnect() as conn:
            return await self._async_chunk_records(conn, unique_ids, project)

    async def _async_chunk_records(
        self, conn: Any, unique_ids: list[str], project: str | None = None
    ) -> tuple[dict[str, dict[str, Any]], str | None]:
        """The records, and the witness record of ``project`` if one is named."""
        record: str | None = None
        out: dict[str, dict[str, Any]] = {}
        tombstoned_ids: set[str] = set()
        rows: list[dict[str, Any]] = []
        for offset in range(0, len(unique_ids), 500):
            batch = unique_ids[offset : offset + 500]
            placeholders = ",".join(["%s"] * len(batch))
            async with conn.cursor() as cur:
                statement, params = tombstones_statement(batch, project if offset == 0 else None)
                await cur.execute(self._sql(statement), params)
                for r in await self._afetchall(cur):
                    if r["kind"] == "witness":
                        record = str(r["value"])
                    else:
                        tombstoned_ids.add(str(r["value"]))
                await cur.execute(
                    self._sql(
                        f"SELECT * FROM {{schema}}.{{prefix}}chunks"
                        f" WHERE chunk_id IN ({placeholders})"
                    ),
                    tuple(batch),
                )
                rows.extend(await self._afetchall(cur))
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

    async def async_get_chunk_copies(self, ids: Sequence[str]) -> list[str]:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "SELECT chunk_id FROM {schema}.{prefix}chunks WHERE meta->>'raw_ref' = ANY(%s) ORDER BY chunk_id"
                    ),
                    (list(ids),),
                )
                rows = await self._afetchall(cur)
        return [str(r["chunk_id"]) for r in rows]

    async def async_get_sidecar_witness(self, project: str) -> str | None:
        async with self._aconnect() as conn:
            return await self._async_sidecar_witness(conn, project)

    async def _async_sidecar_witness(self, conn: Any, project: str) -> str | None:
        async with conn.cursor() as cur:
            await cur.execute(
                self._sql("SELECT record FROM {schema}.{prefix}sidecar_witness WHERE project = %s"),
                (project,),
            )
            rows = await self._afetchall(cur)
        return str(rows[0]["record"]) if rows else None

    async def async_swap_sidecar_witness(self, project: str, old: str | None, new: str | None) -> bool:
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
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                # The server or role default may be off.
                await cur.execute("SET LOCAL synchronous_commit = on")
                await cur.execute(self._sql(statement), params)
                changed = cur.rowcount == 1
        return changed

    async def async_get_chunk_aliases_for(self, ids: Sequence[str]) -> dict[str, str]:
        unique_ids = [cid for cid in dict.fromkeys(ids) if cid]
        if not unique_ids:
            return {}
        from ncp.stores.calibration import MAX_ALIAS_DEPTH

        aliases: dict[str, str] = {}
        async with self._aconnect() as conn:
            frontier = list(unique_ids)
            seen: set[str] = set()
            for _ in range(MAX_ALIAS_DEPTH):
                if not frontier:
                    break
                seen.update(frontier)
                ph = ",".join(["%s"] * len(frontier))
                async with conn.cursor() as cur:
                    await cur.execute(
                        self._sql(
                            f"SELECT alias_id, target_id FROM {{schema}}.{{prefix}}chunk_aliases"
                            f" WHERE alias_id IN ({ph})"
                        ),
                        tuple(frontier),
                    )
                    rows = await self._afetchall(cur)
                next_frontier: list[str] = []
                for row in rows:
                    loser = str(row["alias_id"])
                    keeper = str(row["target_id"])
                    aliases[loser] = keeper
                    if keeper not in seen:
                        next_frontier.append(keeper)
                frontier = next_frontier
        return aliases

    async def _async_query_vector(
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
        as_of: float | None = None,
        access_filter: Any | None = None,
    ) -> list[SubconsciousChunk]:
        if embedding is None:
            if self._embedding_adapter is not None:
                _adapter = self._embedding_adapter
                _text = text
                self._embedding_calls_tokens_est += estimate_tokens(_text)
                embedding = await anyio.to_thread.run_sync(
                    lambda: _adapter.embed(_text)  # type: ignore[union-attr]
                )
                await self.async_log_embedding_cost(pipeline_id=pipeline_id, op="query", text=text)
            else:
                raise ValueError("retrieval_mode='vector' requires an embedding to be provided")
        if len(embedding) != 1536:
            raise ValueError(f"embedding must have 1536 dimensions, got {len(embedding)}")
        embedding_str = "[" + ",".join(str(f) for f in embedding) + "]"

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

        result_limit = normalize_result_limit(k)
        limit = result_limit * 4
        all_params = tuple([embedding_str] + where_params + [embedding_str, limit])

        blended_trust: dict[str, float] | None = None
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT set_config('ivfflat.probes', %s, true)",
                    (str(int(self._ivfflat_probes)),),
                )
                await cur.execute(
                    self._sql(
                        f"SELECT {PG_CHUNK_COLUMNS}, (embedding <=> %s::vector) AS vec_distance"
                        f" FROM {{schema}}.{{prefix}}chunks"
                        f" WHERE {' AND '.join(where_clauses)}"
                        " ORDER BY embedding <=> %s::vector LIMIT %s"
                    ),
                    all_params,
                )
                raw_rows = await cur.fetchall()
                description = cur.description

            rows = [self._normalize_row(r, description) for r in raw_rows]
            rows = await self._async_apply_bitemporal_filter(conn, rows, as_of=as_of)
            if rows and self.config is not None and self.config.reputation_weight > 0.0:
                authors = {str(r["written_by"]) for r in rows}
                rep_data = await self._aload_reputation(conn, authors)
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
            async with self._aconnect() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}chunks"
                            " SET retrieval_count = retrieval_count + 1, last_retrieved_at = %s"
                            " WHERE chunk_id = ANY(%s) RETURNING chunk_id, embedding"
                        ),
                        (now, chunk_ids),
                    )
                    self._attach_embeddings(results, await self._afetchall(cur))
            for chunk in results:
                chunk.retrieval_count += 1
                chunk.last_retrieved_at = now

        return results

    async def async_query(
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
        """Query chunks using native async DB I/O; score computation stays synchronous."""
        _VALID_RETRIEVAL_MODES = ("hybrid", "trust_recency", "vector")
        if retrieval_mode not in _VALID_RETRIEVAL_MODES:
            raise ValueError(
                f"Unknown retrieval_mode {retrieval_mode!r}; expected one of {_VALID_RETRIEVAL_MODES}"
            )
        if retrieval_mode == "vector" and embedding is None and not allow_embedding:
            raise ValueError("vector retrieval requires an embedding when allow_embedding=False")
        if retrieval_mode == "vector":
            return await self._async_query_vector(
                text=text,
                embedding=embedding,
                k=k,
                min_score=min_score,
                layer=layer,
                pipeline_id=pipeline_id,
                scope=scope,
                zone=zone,
                diversity_limit=diversity_limit,
                as_of=as_of,
                access_filter=access_filter,
            )
        if allow_embedding and embedding is None and self._embedding_adapter is not None:
            embedding = await self._try_embed(text, pipeline_id=pipeline_id, op="query")
        if embedding is not None and len(embedding) != 1536:
            raise ValueError(f"embedding must have 1536 dimensions, got {len(embedding)}")
        clauses = ["zone = %s"]
        params: list[Any] = [zone]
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
        columns = PG_CHUNK_COLUMNS
        if retrieval_mode == "hybrid" and embedding is not None:
            columns += ", (embedding <=> %s::vector) AS vec_distance"
            params.insert(0, "[" + ",".join(str(f) for f in embedding) + "]")

        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        f"SELECT {columns} FROM {{schema}}.{{prefix}}chunks"
                        f" WHERE {' AND '.join(clauses)}"
                        " ORDER BY created_at DESC"
                    ),
                    params,
                )
                raw_rows = await cur.fetchall()
                description = cur.description

            rows = [self._normalize_row(r, description) for r in raw_rows]
            rows = await self._async_apply_bitemporal_filter(conn, rows, as_of=as_of)
        if not rows:
            return []

        policy = self.retrieval_policy
        now = time.time()
        candidates: list[SubconsciousChunk] = []
        result_limit = normalize_result_limit(k)

        # CAP-T4: reputation-weighted retrieval blending (parity with sync stores)
        blended_trust: dict[str, float] | None = None
        if self.config is not None and self.config.reputation_weight > 0.0:
            authors = {str(r["written_by"]) for r in rows}
            async with self._aconnect() as conn:
                rep_data = await self._aload_reputation(conn, authors)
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
                age_s = max(0.0, now - float(row["created_at"]))
                h = policy.score_with_vector(
                    bm25_normalized=lexical_candidate.lexical_signal or 0.0,
                    vector_normalized=vector_score,
                    age_seconds=age_s,
                    base_trust=_bt(row),
                    generation=int(row["generation"]),
                    written_at_drift=float(row["written_at_drift"]) if row.get("written_at_drift") is not None else 0.0,
                )
                if h < min_score:
                    continue
                chunk = self._row_to_chunk(row)
                chunk.relevance = max(0.0, min(1.0, h))
                candidates.append(chunk)

        ranked = sorted(candidates, key=lambda c: c.relevance, reverse=True)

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
            async with self._aconnect() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}chunks"
                            " SET retrieval_count = retrieval_count + 1, last_retrieved_at = %s"
                            " WHERE chunk_id = ANY(%s) RETURNING chunk_id, embedding"
                        ),
                        (now, chunk_ids),
                    )
                    self._attach_embeddings(results, await self._afetchall(cur))
            for chunk in results:
                chunk.retrieval_count += 1
                chunk.last_retrieved_at = now

        return results

    async def async_log_turn_record(self, record: TurnRecord) -> None:
        """Persist a turn record using native async DB I/O."""
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                # They belong to the text this replaces.
                await cur.execute(self._sql(_DROP_TURN_SOURCES), (record.turn_id,))
                await cur.execute(
                    self._sql(
                        """
                        INSERT INTO {schema}.{prefix}turn_records (
                            turn_id, agent_id, pipeline_id, task, slot, result, result_full,
                            created_at, expires_at
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (turn_id) DO UPDATE SET
                            agent_id = EXCLUDED.agent_id,
                            result = EXCLUDED.result,
                            result_full = EXCLUDED.result_full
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

    async def async_resolve_recent_ref(self, ref: str) -> TurnRecord | None:
        """Resolve a recent ref using native async DB I/O."""
        if not ref.startswith("r:sub/"):
            return None
        turn_id = ref.split("/", 1)[1]
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql("SELECT * FROM {schema}.{prefix}turn_records WHERE turn_id = %s"),
                    (turn_id,),
                )
                raw = await cur.fetchone()
                description = cur.description
        if raw is None:
            return None
        row = self._normalize_row(raw, description)
        return TurnRecord(**row)

    async def async_recent_turns(self, *, pipeline_id: str | None, limit: int = 20) -> list[TurnRecord]:
        """CAP-T5/Sprint 5d parity: most recent turn records, oldest-first.

        Native async DB I/O (no thread pool) -- mirrors ``SQLiteStore.recent_turns``
        and ``PgvectorStore.recent_turns`` exactly so computed drift
        (``ncp/drift.py``) works identically across all three backends.
        """
        capped_limit = max(0, int(limit))
        if capped_limit == 0:
            return []
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                if pipeline_id is None:
                    await cur.execute(
                        self._sql(
                            "SELECT * FROM {schema}.{prefix}turn_records"
                            " WHERE pipeline_id IS NULL ORDER BY created_at DESC LIMIT %s"
                        ),
                        (capped_limit,),
                    )
                else:
                    await cur.execute(
                        self._sql(
                            "SELECT * FROM {schema}.{prefix}turn_records"
                            " WHERE pipeline_id = %s ORDER BY created_at DESC LIMIT %s"
                        ),
                        (pipeline_id, capped_limit),
                    )
                rows = await self._afetchall(cur)
        records = [TurnRecord(**row) for row in rows]
        records.reverse()
        return records

    async def async_log_conscious(self, conscious: ConsciousBlock, *, snapshot_hash: str) -> None:
        """Persist a conscious-block snapshot using native async DB I/O."""
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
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

    async def async_load_latest_conscious(self, *, pipeline_id: str | None, agent_id: str) -> ConsciousBlock | None:
        """Load the latest conscious-block snapshot using native async DB I/O."""
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                if pipeline_id is None:
                    await cur.execute(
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
                    await cur.execute(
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
                raw = await cur.fetchone()
                description = cur.description
        if raw is None:
            return None
        row = self._normalize_row(raw, description)
        payload = row["snapshot_json"]
        try:
            if isinstance(payload, str):
                return ConsciousBlock.model_validate_json(payload)
            return ConsciousBlock.model_validate(payload)
        except ValueError:
            return None

    async def async_log_drift_history(self, *, session_id: str, turn: int, drift_score: float) -> None:
        """Persist a drift sensor reading using native async DB I/O."""
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        """
                        INSERT INTO {schema}.{prefix}drift_history (session_id, turn, drift_score, ts)
                        VALUES (%s, %s, %s, %s)
                        """
                    ),
                    (session_id, turn, drift_score, time.time()),
                )

    async def async_log_cost(self, *, agent_id: str, response: NCPResponse) -> None:
        """Persist cost telemetry using native async DB I/O."""
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        """
                        INSERT INTO {schema}.{prefix}cost_log (
                            turn_id, pipeline_id, agent_id, model, input_tokens, output_tokens,
                            cache_read_tokens, cost_usd, latency_ms, logged_at
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (turn_id) DO UPDATE SET
                            cost_usd = EXCLUDED.cost_usd,
                            latency_ms = EXCLUDED.latency_ms
                        """
                    ),
                    (
                        response.turn_id,
                        response.pipeline_id,
                        agent_id,
                        response.model,
                        response.input_tokens,
                        response.output_tokens,
                        0,
                        response.cost_usd,
                        response.latency_ms,
                        time.time(),
                    ),
                )

    async def async_log_embedding_cost(
        self,
        *,
        pipeline_id: str | None,
        op: str,
        text: str,
    ) -> None:
        """Record one embedding-adapter call for cost visibility (Finding 3).

        Best-effort only: this sits directly on the async_write()/
        async_query() hot path next to the real ``embed()`` call, so a
        logging failure here must never be able to break the actual write
        or query.
        """
        try:
            char_count = len(text)
            estimated_tokens = estimate_tokens(text)
            async with self._aconnect() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        self._sql(
                            """
                            INSERT INTO {schema}.{prefix}embedding_cost_log (
                                pipeline_id, op, char_count, estimated_tokens, logged_at
                            ) VALUES (%s, %s, %s, %s, %s)
                            """
                        ),
                        (pipeline_id, op, char_count, estimated_tokens, time.time()),
                    )
        except Exception:
            pass

    async def async_embedding_cost_summary(
        self,
        *,
        pipeline_id: str | None = None,
    ) -> dict[str, object]:
        """Return aggregate embedding-adapter call stats, analogous to async_cost_summary()."""
        try:
            async with self._aconnect() as conn:
                async with conn.cursor() as cursor:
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
                    await cursor.execute(statement, params)
                    total_row = await self._afetchone(cursor)

                async with conn.cursor() as cursor:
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
                    await cursor.execute(statement, params)
                    by_op_rows = await self._afetchall(cursor)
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

    async def async_status_detail(self, *, pipeline_id: str | None = None) -> dict[str, object]:
        """Return store status using native async DB I/O."""
        async with self._aconnect() as conn:
            overview = {
                "chunk_count": await self._acount_rows(conn, "chunks", pipeline_id=pipeline_id),
                "tombstone_count": await self._acount_rows(conn, "tombstones"),
                "turn_record_count": await self._acount_rows(conn, "turn_records", pipeline_id=pipeline_id),
                "conscious_snapshot_count": await self._acount_rows(conn, "conscious_log", pipeline_id=pipeline_id),
                "cost_entry_count": await self._acount_rows(conn, "cost_log", pipeline_id=pipeline_id),
            }
            overview["pipeline_count"] = await self._acount_distinct_pipelines(conn)
            overview["cost_usd_total"] = await self._asum_cost(conn, pipeline_id=pipeline_id)
            latest_chunk = await self._amax_column(conn, "chunks", "created_at", pipeline_id=pipeline_id)
            latest_turn = await self._amax_column(conn, "turn_records", "created_at", pipeline_id=pipeline_id)
            latest_cost = await self._amax_column(conn, "cost_log", "logged_at", pipeline_id=pipeline_id)
            layer_counts = await self._alayer_counts(conn, pipeline_id=pipeline_id)
            recent_pipelines = await self._arecent_pipelines(conn, pipeline_id=pipeline_id)

        whisper_stats = (
            await self._acoordination.async_whisper_stats(pipeline_id=pipeline_id)
            if self._acoordination is not None
            else {"count": 0, "last_activity_at": None, "by_type": {}}
        )
        overview["whisper_count"] = int(whisper_stats.get("count", 0) or 0)
        activity_candidates = [
            value
            for value in (latest_chunk, latest_turn, latest_cost, whisper_stats.get("last_activity_at"))
            if value is not None
        ]
        overview["last_activity_at"] = max(activity_candidates) if activity_candidates else None
        return {
            "overview": overview,
            "layer_counts": layer_counts,
            "recent_pipelines": recent_pipelines,
        }

    async def async_cost_summary(
        self,
        *,
        pipeline_id: str | None = None,
        limit: int = 10,
    ) -> dict[str, object]:
        """Return cost summary using native async DB I/O."""
        async with self._aconnect() as conn:
            summary = await self._acost_summary_row(conn, pipeline_id=pipeline_id)
            by_agent = await self._acost_group_rows(conn, group_by="agent_id", pipeline_id=pipeline_id)
            by_model = await self._acost_group_rows(conn, group_by="model", pipeline_id=pipeline_id)
            recent_entries = await self._arecent_cost_rows(conn, pipeline_id=pipeline_id, limit=limit)
        return {
            "summary": summary,
            "by_agent": by_agent,
            "by_model": by_model,
            "recent_entries": recent_entries,
        }

    async def async_viz_data(self, *, pipeline_id: str | None = None) -> dict[str, object]:
        """Return operator viz data using native async DB I/O."""
        now = time.time()
        live_filter = f"chunk_id NOT IN (SELECT chunk_id FROM {self._table_name('tombstones')})"
        async with self._aconnect() as conn:
            chunk_distribution = await self._achunk_distribution(
                conn,
                pipeline_id=pipeline_id,
                live_filter=live_filter,
            )
            age_brackets = await self._aage_brackets(
                conn,
                pipeline_id=pipeline_id,
                live_filter=live_filter,
                now=now,
            )
            top_chunks = await self._atop_chunks(
                conn,
                pipeline_id=pipeline_id,
                live_filter=live_filter,
                now=now,
            )
            pipeline_summary = await self._apipeline_summary(
                conn,
                pipeline_id=pipeline_id,
                live_filter=live_filter,
            )

        whisper_queue: dict[str, object]
        if self._acoordination is not None:
            try:
                stats = await self._acoordination.async_whisper_stats(pipeline_id=pipeline_id)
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

    async def async_overview_rows(  # type: ignore[override]
        self,
        *,
        pipelines: Any = None,
        pipeline_prefix: str | None = None,
        since: float | None = None,
        viewer: str | None = None,
        now: float | None = None,
        include_tasks: bool = True,
        stale_open_seconds: float = 1800.0,
    ) -> list[dict[str, Any]]:
        """Grouped-SQL cross-pipeline overview facts via native async I/O.

        Same semantics as ``PgvectorStore.overview_rows`` (shared statements in
        ``ncp/stores/overview_sql.py``): the viewer's inbox and the newest
        queued ``result`` whisper come from ``AsyncRedisCoordination`` by
        peeking only, and are empty without Redis.
        """
        now = time.time() if now is None else float(now)
        cutoff = None if since is None else now - float(since)
        wanted = None if pipelines is None else set(pipelines)
        if include_tasks:
            try:
                await self.async_expire_task_leases(None, now)
            except NCPStoreError:
                include_tasks = False

        queued: list[Whisper] = []
        if self._acoordination is not None:
            try:
                queued = live_whispers(await self._acoordination.scan_whispers(), now)
            except Exception:
                queued = []

        stmts = overview_sql.statements(
            now=now, cutoff=cutoff, include_tasks=include_tasks, stale_open_seconds=stale_open_seconds
        )
        facts: dict[str, list[dict[str, Any]]] = {}
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                for name, (sql, params) in stmts.items():
                    await cur.execute(self._sql(sql), params)
                    facts[name] = await self._afetchall(cur)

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
        if viewer and self._acoordination is not None:
            for pid in activity:
                try:
                    peeked = await self._acoordination.peek_whispers(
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

    async def async_get_whisper(self, whisper_id: str) -> Whisper | None:
        """Look up a queued whisper via native async Redis coordination."""
        if self._acoordination is None:
            return None
        return await self._acoordination.get_whisper(whisper_id)

    async def async_emit_whisper(self, whisper: Whisper) -> None:
        """Emit whisper via native async Redis coordination (no thread shim)."""
        if self._acoordination is None:
            raise NCPStoreUnavailableError(
                "AsyncPgvectorStore whisper coordination requires Redis. "
                "Pass redis_url= or coordination= to enable whispers."
            )
        await self._acoordination.emit_whisper(whisper)

    async def async_supersede(
        self,
        old_chunk_id: str,
        new_chunk_id: str,
        *,
        valid_to: float | None = None,
        override_verified: bool = False,
    ) -> bool:
        """CAP-C5: mark ``old_chunk_id`` as honestly replaced, via native async I/O.

        The old row is never deleted -- only ``superseded_by`` and
        ``valid_to`` are updated in place, so a later ``as_of`` query can
        still recover it. Both chunks must share a pipeline scope.
        """
        resolved_valid_to = time.time() if valid_to is None else valid_to
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "SELECT pipeline_id, src FROM {schema}.{prefix}chunks WHERE chunk_id = %s"
                    ),
                    (old_chunk_id,),
                )
                old_row = await self._afetchone(cur)
                await cur.execute(
                    self._sql(
                        "SELECT pipeline_id, src FROM {schema}.{prefix}chunks WHERE chunk_id = %s"
                    ),
                    (new_chunk_id,),
                )
                new_row = await self._afetchone(cur)
                if (
                    old_row is None
                    or new_row is None
                    or old_row["pipeline_id"] != new_row["pipeline_id"]
                ):
                    return False
                if not override_verified and not may_supersede(new_row["src"], old_row["src"]):
                    return False
                await cur.execute(
                    self._sql(
                        "UPDATE {schema}.{prefix}chunks"
                        " SET superseded_by = %s, valid_to = %s WHERE chunk_id = %s"
                    ),
                    (new_chunk_id, resolved_valid_to, old_chunk_id),
                )
                return cur.rowcount > 0

    async def _async_upsert_chunk_edges_rows(self, connection: Any, edges: Sequence[ChunkEdge]) -> int:
        async with connection.cursor() as cur:
            for edge in edges:
                await cur.execute(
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
        return len(edges)

    async def async_add_chunk_edges(self, edges: Sequence[ChunkEdge]) -> int:  # type: ignore[override]
        """Upsert typed chunk edges using native async DB I/O."""
        if not edges:
            return 0
        async with self._aconnect() as conn:
            allowed = await self._async_filter_edges_by_pipeline_ownership(conn, edges)
            if not allowed:
                return 0
            count = await self._async_upsert_chunk_edges_rows(conn, allowed)
            deriv_src_ids = [
                edge.src_chunk_id
                for edge in allowed
                if edge.edge_type in {"caused_by", "derived_from"}
            ]
            if deriv_src_ids:
                await self._async_reclamp_derivation_for_chunks(conn, deriv_src_ids)
            return count

    async def _async_reclamp_derivation_for_chunks(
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
            changed = await self._async_reclamp_derivation_once(connection, pending)
            pending = [
                child
                for parent in changed
                for child in await self._async_derivation_children(connection, parent)
            ]

    async def _async_reclamp_derivation_once(
        self,
        connection: Any,
        chunk_ids: Sequence[str],
    ) -> list[str]:
        from ncp.memory_policy import enforce_derivation_invariants

        unique_ids = list(dict.fromkeys(cid for cid in chunk_ids if cid))
        if not unique_ids:
            return []
        async with connection.cursor() as cur:
            await cur.execute(
                self._sql(
                    "SELECT chunk_id, pipeline_id, base_trust, scope, caused_by, src"
                    " FROM {schema}.{prefix}chunks WHERE chunk_id = ANY(%s)"
                ),
                (unique_ids,),
            )
            child_rows = await self._afetchall(cur)
            if not child_rows:
                return []
            await cur.execute(
                self._sql(
                    "SELECT src_chunk_id, dst_chunk_id FROM {schema}.{prefix}chunk_edges"
                    " WHERE src_chunk_id = ANY(%s) AND edge_type IN ('caused_by', 'derived_from')"
                ),
                (unique_ids,),
            )
            edge_rows = await self._afetchall(cur)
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
            await cur.execute(
                self._sql(
                    "SELECT chunk_id, pipeline_id, base_trust, scope"
                    " FROM {schema}.{prefix}chunks WHERE chunk_id = ANY(%s)"
                ),
                (list(all_targets),),
            )
            target_map = {str(r["chunk_id"]): r for r in await self._afetchall(cur)}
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
                    await cur.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}chunks SET base_trust = %s, scope = %s"
                            " WHERE chunk_id = %s"
                        ),
                        (outcome.base_trust, outcome.scope, cid),
                    )
                    changed.append(cid)
        return changed

    async def _async_derivation_children(
        self,
        connection: Any,
        target_chunk_id: str,
    ) -> list[str]:
        async with connection.cursor() as cur:
            await cur.execute(
                self._sql(
                    "SELECT chunk_id FROM {schema}.{prefix}chunks"
                    " WHERE caused_by = %s AND chunk_id != %s"
                ),
                (target_chunk_id, target_chunk_id),
            )
            scalar_children = await self._afetchall(cur)
            await cur.execute(
                self._sql(
                    "SELECT src_chunk_id AS chunk_id FROM {schema}.{prefix}chunk_edges"
                    " WHERE dst_chunk_id = %s AND src_chunk_id != %s"
                    " AND edge_type IN ('caused_by', 'derived_from')"
                ),
                (target_chunk_id, target_chunk_id),
            )
            edge_children = await self._afetchall(cur)
        child_ids = [str(r["chunk_id"]) for r in (*scalar_children, *edge_children)]
        return child_ids

    async def _async_clamp_forward_derivation_children(
        self,
        connection: Any,
        target_chunk_id: str,
    ) -> None:
        """Clamp pre-existing children that forward-referenced ``target_chunk_id``."""
        child_ids = await self._async_derivation_children(connection, target_chunk_id)
        if child_ids:
            await self._async_reclamp_derivation_for_chunks(connection, child_ids)

    async def _async_filter_edges_by_pipeline_ownership(
        self, connection: Any, edges: Sequence[ChunkEdge]
    ) -> list[ChunkEdge]:
        chunk_ids = list(
            {edge.src_chunk_id for edge in edges}
            | {edge.dst_chunk_id for edge in edges}
        )
        async with connection.cursor() as cur:
            await cur.execute(
                self._sql(
                    "SELECT chunk_id, pipeline_id FROM {schema}.{prefix}chunks"
                    " WHERE chunk_id = ANY(%s)"
                ),
                (chunk_ids,),
            )
            rows = await self._afetchall(cur)
        pipeline_by_id = {str(row["chunk_id"]): row["pipeline_id"] for row in rows}
        return [
            edge
            for edge in edges
            if edge.src_chunk_id in pipeline_by_id
            and edge.dst_chunk_id in pipeline_by_id
            and pipeline_by_id[edge.src_chunk_id] == pipeline_by_id[edge.dst_chunk_id]
        ]

    async def _async_assert_edge_targets_owned(
        self,
        connection: Any,
        chunk: SubconsciousChunk,
        edges: Sequence[ChunkEdge],
    ) -> SubconsciousChunk:
        async with connection.cursor() as cur:
            await cur.execute(
                self._sql(
                    "SELECT dst_chunk_id FROM {schema}.{prefix}chunk_edges"
                    " WHERE src_chunk_id = %s AND edge_type IN ('caused_by', 'derived_from')"
                ),
                (chunk.chunk_id,),
            )
            existing_deriv_rows = await self._afetchall(cur)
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
            await cur.execute(
                self._sql(
                    "SELECT chunk_id, pipeline_id, base_trust, scope FROM {schema}.{prefix}chunks"
                    " WHERE chunk_id = ANY(%s)"
                ),
                (target_ids,),
            )
            rows = await self._afetchall(cur)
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

    async def async_get_chunk_edges(  # type: ignore[override]
        self,
        chunk_ids: Sequence[str],
        *,
        edge_types: Sequence[str] | None = None,
        direction: str = "out",
        limit: int | None = 200,
    ) -> list[ChunkEdge]:
        """Fetch typed chunk edges using native async DB I/O.

        ``limit=None`` returns every matching edge (ids are queried in batches).
        """
        if direction not in ("out", "in", "both"):
            raise ValueError(f"Unknown direction {direction!r}; expected 'out', 'in', or 'both'")
        unique_ids = [cid for cid in dict.fromkeys(chunk_ids) if cid]
        if not unique_ids:
            return []
        async with self._aconnect() as conn:
            return await self._aquery_chunk_edges(
                conn, unique_ids, edge_types=edge_types, direction=direction, limit=limit
            )

    async def _aquery_chunk_edges(
        self,
        conn: Any,
        unique_ids: Sequence[str],
        *,
        edge_types: Sequence[str] | None,
        direction: str,
        limit: int | None,
    ) -> list[ChunkEdge]:
        """``async_get_chunk_edges`` on an open connection (inside its transaction)."""
        capped_limit = None if limit is None else max(0, int(limit))
        edge_type_list = list(edge_types) if edge_types else []
        collected: dict[str, dict[str, Any]] = {}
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
            async with conn.cursor() as cur:
                await cur.execute(self._sql(sql), tuple(params))
                rows = await self._afetchall(cur)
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

    async def async_graph_data(  # type: ignore[override]
        self,
        *,
        pipeline_id: str | None = None,
        limit: int = 500,
        as_of: float | None = None,
    ) -> dict[str, object]:
        """Build graph export data (nodes + edges) using native async DB I/O.

        ``as_of`` (CAP-C5, epoch seconds): ``None`` (default) is exactly the
        pre-WI-P4 behavior -- no bi-temporal filtering. When given, nodes are
        filtered via ``_async_apply_bitemporal_filter`` (same point-in-time
        rule as the other as_of query paths on this backend), and edges
        recorded after ``as_of`` are excluded.
        """
        capped_limit = max(0, int(limit))
        live_filter = f"chunk_id NOT IN (SELECT chunk_id FROM {self._table_name('tombstones')})"
        async with self._aconnect() as conn:
            select_cols = "chunk_id, layer, base_trust, src, written_by, content, caused_by, supersedes"
            if as_of is not None:
                select_cols += ", created_at, valid_from, valid_to, superseded_by"
            async with conn.cursor() as cur:
                if pipeline_id is not None:
                    await cur.execute(
                        f"SELECT {select_cols} FROM {self._table_name('chunks')}"
                        f" WHERE {live_filter} AND pipeline_id = %s"
                        " ORDER BY created_at DESC LIMIT %s",
                        (pipeline_id, capped_limit),
                    )
                else:
                    await cur.execute(
                        f"SELECT {select_cols} FROM {self._table_name('chunks')}"
                        f" WHERE {live_filter}"
                        " ORDER BY created_at DESC LIMIT %s",
                        (capped_limit,),
                    )
                chunk_rows = await self._afetchall(cur)

            if as_of is not None:
                chunk_rows = await self._async_apply_bitemporal_filter(conn, chunk_rows, as_of=as_of)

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
                async with conn.cursor() as cur:
                    await cur.execute(
                        f"SELECT {select_edge_cols}"
                        f" FROM {self._table_name('chunk_edges')}"
                        f" WHERE {edge_where}",
                        tuple(edge_params),
                    )
                    edge_rows = await self._afetchall(cur)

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

    async def async_record_dissent(self, chunk_id: str, *, identity_id: str | None = None) -> bool:
        """Increment a chunk's dissent counter via native async DB I/O.

        See ``BaseStore.record_dissent`` for the identity_id/dedup/
        reputation-gating contract (mirrors ``PgvectorStore.record_dissent``).
        """
        normalized = chunk_id.removeprefix("ctx://sub/")
        async with self._aconnect() as conn:
            if identity_id is None:
                async with conn.cursor() as cur:
                    await cur.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}chunks"
                            " SET dissent_count = dissent_count + 1 WHERE chunk_id = %s"
                        ),
                        (normalized,),
                    )
                    return cur.rowcount > 0

            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql("SELECT 1 FROM {schema}.{prefix}chunks WHERE chunk_id = %s"),
                    (normalized,),
                )
                exists = await self._afetchall(cur)
            if not exists:
                return False

            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "INSERT INTO {schema}.{prefix}dissent_log (chunk_id, identity_id, created_at)"
                        " VALUES (%s, %s, %s) ON CONFLICT DO NOTHING"
                    ),
                    (normalized, identity_id, time.time()),
                )
                inserted = cur.rowcount > 0
            if not inserted:
                # Already dissented against this chunk -- no-op, not a fresh penalty.
                return True

            threshold = self.config.dissent_min_author_reputation if self.config is not None else 0.0
            if threshold > 0.0:
                rep_data = await self._aload_reputation(conn, {identity_id})
                result = rep_data.get(identity_id)
                score = (result[0] / (result[0] + result[1])) if result is not None else 0.5
                if score < threshold:
                    # Below the reputation floor: dedup-recorded above, but no
                    # trust penalty from this dissenter.
                    return True

            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "UPDATE {schema}.{prefix}chunks"
                        " SET dissent_count = dissent_count + 1 WHERE chunk_id = %s"
                    ),
                    (normalized,),
                )
            return True

    async def async_link_turn_chunks(  # type: ignore[override]
        self, turn_id: str, chunk_ids: Sequence[str], *, relation: str
    ) -> int:
        _validate_turn_chunk_relation(relation)
        unique = list(dict.fromkeys(str(c) for c in chunk_ids if c))
        if not turn_id or not unique:
            return 0
        now = time.time()
        created = 0
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                for chunk_id in unique:
                    await cur.execute(
                        self._sql(
                            "INSERT INTO {schema}.{prefix}turn_chunks (turn_id, chunk_id, relation, created_at)"
                            " VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING"
                        ),
                        (turn_id, chunk_id, relation, now),
                    )
                    created += max(0, cur.rowcount)
        return created

    async def async_link_turn_sources(self, turn_id: str, revisions: Mapping[str, str]) -> None:
        now = time.time()
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(self._sql(_DROP_TURN_SOURCES), (turn_id,))
                for chunk_id, relation in turn_source_rows(revisions):
                    await cur.execute(
                        self._sql(
                            "INSERT INTO {schema}.{prefix}turn_chunks (turn_id, chunk_id, relation, created_at)"
                            " VALUES (%s, %s, %s, %s)"
                        ),
                        (turn_id, chunk_id, relation, now),
                    )

    async def async_get_turn_sources(self, turn_ids: Sequence[str]) -> dict[str, dict[str, str]]:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "SELECT turn_id, chunk_id, relation FROM {schema}.{prefix}turn_chunks"
                        " WHERE turn_id = ANY(%s) AND relation LIKE %s ORDER BY turn_id, chunk_id"
                    ),
                    (list(turn_ids), "source:%"),
                )
                rows = await self._afetchall(cur)
        return complete_turn_sources((row["turn_id"], row["chunk_id"], row["relation"]) for row in rows)

    async def async_record_outcome(self, outcome: OutcomeRecord) -> bool:
        """Persist a task outcome via native async DB I/O."""
        chunk_ids = outcome.chunk_ids
        async with self._aconnect() as conn:
            if outcome.turn_id and not chunk_ids:
                async with conn.cursor() as cur:
                    await cur.execute(
                        self._sql(
                            "SELECT chunk_id FROM {schema}.{prefix}turn_chunks"
                            " WHERE turn_id = %s AND relation IN ('wrote', 'retrieved')"
                            " ORDER BY CASE relation WHEN 'wrote' THEN 0 ELSE 1 END, created_at, chunk_id"
                        ),
                        (outcome.turn_id,),
                    )
                    linked_rows = await self._afetchall(cur)
                    await cur.execute(
                        self._sql(
                            "SELECT chunk_id FROM {schema}.{prefix}chunks"
                            " WHERE caused_by = %s OR conscious_hash = %s"
                        ),
                        (outcome.turn_id, outcome.turn_id),
                    )
                    legacy_rows = await self._afetchall(cur)
                    # Explicit links first, then legacy match; de-duplicated.
                    chunk_ids = merge_outcome_chunk_rows(linked_rows, legacy_rows)
            async with conn.cursor() as cur:
                await cur.execute(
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
                return cur.rowcount > 0

    async def async_get_outcome(self, outcome_id: str) -> OutcomeRecord | None:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql("SELECT * FROM {schema}.{prefix}outcomes WHERE outcome_id = %s"),
                    (outcome_id,),
                )
                rows = await self._afetchall(cur)
        return PgvectorStore._row_to_outcome(rows[0]) if rows else None

    def list_outcomes(
        self,
        *,
        chunk_ids: Sequence[str] | None = None,
        consumed: bool | None = None,
        limit: int = 200,
    ) -> list[OutcomeRecord]:
        self._not_implemented("list_outcomes")
        return []  # unreachable

    async def async_list_outcomes(
        self,
        *,
        chunk_ids: Sequence[str] | None = None,
        consumed: bool | None = None,
        limit: int = 200,
    ) -> list[OutcomeRecord]:
        """Newest-first outcomes, read-only; mirrors ``PgvectorStore.list_outcomes``."""
        from ncp.stores.pgvector import PgvectorStore

        where = "" if consumed is None else "WHERE consumed = %s"
        params: list[object] = [] if consumed is None else [1 if consumed else 0]
        scan_limit = max(1, min(2000, int(limit) * 10 if chunk_ids is not None else int(limit)))
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        f"SELECT * FROM {{schema}}.{{prefix}}outcomes {where}"
                        " ORDER BY created_at DESC LIMIT %s"
                    ),
                    (*params, scan_limit),
                )
                rows = await self._afetchall(cur)
        wanted = set(chunk_ids) if chunk_ids is not None else None
        results: list[OutcomeRecord] = []
        for row in rows:
            record = PgvectorStore._row_to_outcome(row)
            if wanted is not None and wanted.isdisjoint(record.chunk_ids):
                continue
            results.append(record)
            if len(results) >= limit:
                break
        return results

    # ── improvement records (v1.9.7) ──────────────────────────────────────

    async def _aresolve_problem_row(self, cur: Any, problem_id: str) -> dict[str, Any] | None:
        """Follow ``alias_of`` (cycle-guarded) to the surviving problem row."""
        seen: set[str] = set()
        current = problem_id
        row: dict[str, Any] | None = None
        while current not in seen:
            seen.add(current)
            await cur.execute(
                self._sql("SELECT * FROM {schema}.{prefix}improvement_problems WHERE problem_id = %s"),
                (current,),
            )
            rows = await self._afetchall(cur)
            row = rows[0] if rows else None
            if row is None or not row["alias_of"]:
                return row
            current = str(row["alias_of"])
        return row

    async def async_upsert_improvement_problem(self, problem: ImprovementProblem) -> ImprovementProblem:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "INSERT INTO {schema}.{prefix}improvement_problems"
                        " (problem_id, pipeline_id, scope, name, opened_at, alias_of)"
                        " VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (problem_id) DO NOTHING"
                    ),
                    (problem.problem_id, problem.pipeline_id, problem.scope, problem.name,
                     problem.opened_at, problem.alias_of),
                )
                row = await self._aresolve_problem_row(cur, problem.problem_id)
        assert row is not None
        return PgvectorStore._row_to_problem(row)

    async def async_get_improvement_problem(self, problem_id: str) -> ImprovementProblem | None:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                row = await self._aresolve_problem_row(cur, problem_id)
        return PgvectorStore._row_to_problem(row) if row is not None else None

    async def async_list_improvement_problems(
        self, *, pipeline_id: str | None = None, scope: str | None = None, limit: int = 100
    ) -> list[ImprovementProblem]:
        clauses = ["alias_of IS NULL"]
        params: list[Any] = []
        if pipeline_id is not None:
            clauses.append("pipeline_id = %s")
            params.append(pipeline_id)
        if scope is not None:
            clauses.append("scope = %s")
            params.append(scope)
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "SELECT * FROM {schema}.{prefix}improvement_problems"
                        f" WHERE {' AND '.join(clauses)} ORDER BY opened_at, problem_id LIMIT %s"
                    ),
                    (*params, max(1, int(limit))),
                )
                rows = await self._afetchall(cur)
        return [PgvectorStore._row_to_problem(r) for r in rows]

    async def async_merge_improvement_problems(
        self, *, src_problem_id: str, dst_problem_id: str
    ) -> None:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                src = await self._aresolve_problem_row(cur, src_problem_id)
                dst = await self._aresolve_problem_row(cur, dst_problem_id)
                if src is None:
                    raise ValueError(f"unknown improvement problem {src_problem_id!r}")
                if dst is None:
                    raise ValueError(f"unknown improvement problem {dst_problem_id!r}")
                src_id, dst_id = str(src["problem_id"]), str(dst["problem_id"])
                if src_id != dst_id:
                    if src["pipeline_id"] != dst["pipeline_id"]:
                        raise ValueError("cannot merge improvement problems across pipelines")
                    await cur.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}improvement_problems SET alias_of = %s WHERE problem_id = %s"
                        ),
                        (dst_id, src_id),
                    )
                    await cur.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}improvement_attempts SET problem_id = %s WHERE problem_id = %s"
                        ),
                        (dst_id, src_id),
                    )

    async def async_record_improvement_attempt(self, attempt: ImprovementAttempt) -> ImprovementAttempt:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                row = await self._aresolve_problem_row(cur, attempt.problem_id)
                if row is None:
                    raise ValueError(f"unknown improvement problem {attempt.problem_id!r}")
                stored = attempt.model_copy(update={"problem_id": str(row["problem_id"])})
                await cur.execute(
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
        return stored

    async def async_update_improvement_attempt(
        self, attempt_id: str, **fields: Any
    ) -> ImprovementAttempt:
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
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                if sets:
                    await cur.execute(
                        self._sql(
                            "UPDATE {schema}.{prefix}improvement_attempts"
                            f" SET {', '.join(sets)} WHERE attempt_id = %s"
                        ),
                        (*params, attempt_id),
                    )
                await cur.execute(
                    self._sql("SELECT * FROM {schema}.{prefix}improvement_attempts WHERE attempt_id = %s"),
                    (attempt_id,),
                )
                rows = await self._afetchall(cur)
                row = rows[0] if rows else None
        if row is None:
            raise ValueError(f"unknown improvement attempt {attempt_id!r}")
        return PgvectorStore._row_to_attempt(row)

    async def async_get_improvement_attempt(self, attempt_id: str) -> ImprovementAttempt | None:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql("SELECT * FROM {schema}.{prefix}improvement_attempts WHERE attempt_id = %s"),
                    (attempt_id,),
                )
                rows = await self._afetchall(cur)
                row = rows[0] if rows else None
        return PgvectorStore._row_to_attempt(row) if row is not None else None

    async def async_list_improvement_attempts(
        self,
        *,
        problem_id: str | None = None,
        candidate_chunk_id: str | None = None,
        limit: int = 200,
    ) -> list[ImprovementAttempt]:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                clauses: list[str] = []
                params: list[Any] = []
                if problem_id is not None:
                    resolved = await self._aresolve_problem_row(cur, problem_id)
                    clauses.append("problem_id = %s")
                    params.append(str(resolved["problem_id"]) if resolved is not None else problem_id)
                if candidate_chunk_id is not None:
                    clauses.append("candidate_chunk_id = %s")
                    params.append(candidate_chunk_id)
                where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
                await cur.execute(
                    self._sql(
                        f"SELECT * FROM {{schema}}.{{prefix}}improvement_attempts {where}"
                        " ORDER BY created_at, attempt_id LIMIT %s"
                    ),
                    (*params, max(1, int(limit))),
                )
                rows = await self._afetchall(cur)
        return [PgvectorStore._row_to_attempt(r) for r in rows]

    async def async_outcome_stats(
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
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "SELECT COUNT(*) AS n, COALESCE(SUM(o.weight), 0.0) AS tw,"
                        " COALESCE(SUM(CASE WHEN o.success = 1 THEN o.weight ELSE 0 END), 0.0) AS sw,"
                        " AVG(o.output_tokens) AS mot, AVG(o.turns) AS mt"
                        f" FROM {{schema}}.{{prefix}}outcomes o WHERE {scope}"
                    ),
                    tuple(params),
                )
                agg = await self._afetchone(cur)
                await cur.execute(
                    self._sql(
                        "SELECT DISTINCT o.task AS task, o.success AS success"
                        f" FROM {{schema}}.{{prefix}}outcomes o WHERE o.task IS NOT NULL AND {scope}"
                    ),
                    tuple(params),
                )
                task_rows = await self._afetchall(cur)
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

    async def async_has_success_outcome(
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
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "SELECT 1 FROM {schema}.{prefix}outcomes"
                        f" WHERE {' AND '.join(clauses)} LIMIT 1"
                    ),
                    tuple(params),
                )
                row = await cur.fetchone()
        return row is not None

    async def async_has_any_outcome(self, *, pipeline_id: str | None = None) -> bool:
        where = ""
        params: tuple[Any, ...] = ()
        if pipeline_id is not None:
            where = " WHERE pipeline_id = %s"
            params = (pipeline_id,)
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(f"SELECT 1 FROM {{schema}}.{{prefix}}outcomes{where} LIMIT 1"),
                    params,
                )
                row = await cur.fetchone()
        return row is not None

    # ── typed decisions (spec 4h) ─────────────────────────────────────────

    async def async_record_decision_record(self, decision: DecisionRecord) -> bool:
        """Persist a typed decision via native async DB I/O."""
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        f"INSERT INTO {{schema}}.{{prefix}}decisions ({PgvectorStore._DECISION_COLUMNS})"
                        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
                        " ON CONFLICT (decision_id) DO UPDATE SET"
                        " outcome_id = EXCLUDED.outcome_id, confidence = EXCLUDED.confidence,"
                        " confidence_source = EXCLUDED.confidence_source"
                    ),
                    PgvectorStore._decision_params(decision),
                )
                return cur.rowcount > 0

    async def async_get_decision(self, decision_id: str) -> DecisionRecord | None:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        f"SELECT {PgvectorStore._DECISION_COLUMNS}"
                        " FROM {schema}.{prefix}decisions WHERE decision_id = %s"
                    ),
                    (decision_id,),
                )
                rows = await self._afetchall(cur)
        return None if not rows else PgvectorStore._row_to_decision(list(rows[0].values()))

    async def async_query_decisions(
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
        where, params = PgvectorStore._decision_filters(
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
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        f"SELECT {PgvectorStore._DECISION_COLUMNS}"
                        f" FROM {{schema}}.{{prefix}}decisions WHERE {where} {order} LIMIT %s"
                    ),
                    (*params, *order_params, max(1, int(k))),
                )
                rows = await self._afetchall(cur)
        return [PgvectorStore._row_to_decision(list(row.values())) for row in rows]

    async def async_link_decision_outcome(self, decision_id: str, outcome_id: str) -> bool:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "UPDATE {schema}.{prefix}decisions SET outcome_id = %s"
                        " WHERE decision_id = %s"
                    ),
                    (outcome_id, decision_id),
                )
                return cur.rowcount > 0

    # ── task ledger (coordination primitives C, spec section 5) ───────────

    async def _atask_rows(self, cur: Any, statement: task_sql.Statement) -> list[dict[str, Any]]:
        sql, params = statement
        await cur.execute(self._sql(sql), params)
        return await self._afetchall(cur)

    async def async_expire_task_leases(
        self, pipeline_id: str | None = None, now: float | None = None
    ) -> list[TaskRecord]:
        now = time.time() if now is None else float(now)
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                rows = await self._atask_rows(cur, task_sql.expire_stmt(now, pipeline_id, None))
        return [task_sql.row_to_task(row) for row in rows]

    async def async_create_task(self, task: TaskRecord) -> tuple[TaskRecord, bool]:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                rows = await self._atask_rows(cur, task_sql.insert_stmt(task))
                if rows:
                    return task_sql.row_to_task(rows[0]), True
                assert task.dedupe_key is not None
                rows = await self._atask_rows(
                    cur, task_sql.select_by_dedupe_stmt(task.pipeline_id, task.dedupe_key)
                )
        return task_sql.row_to_task(rows[0]), False

    async def async_claim_task(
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
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await self._atask_rows(cur, task_sql.expire_stmt(now, pipeline_id, task_id))
                rows = await self._atask_rows(
                    cur,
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
        return task_sql.row_to_task(rows[0]) if rows else None

    async def _atask_owner_mutation(
        self,
        task_id: str,
        lease_token: str,
        now: float,
        mutation: tuple[str, tuple[Any, ...]],
    ) -> TaskOpResult:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await self._atask_rows(cur, task_sql.expire_stmt(now, None, task_id))
                rows = await self._atask_rows(
                    cur,
                    task_sql.owner_update_stmt(
                        mutation[0], mutation[1], task_id=task_id, lease_token=lease_token, now=now
                    ),
                )
                if rows:
                    return TaskOpResult(
                        ok=True, task=task_sql.row_to_task(rows[0]), previous_status="claimed"
                    )
                current = await self._atask_rows(cur, task_sql.select_stmt(task_id))
        if not current:
            return TaskOpResult(ok=False, reason="not_found")
        task = task_sql.row_to_task(current[0])
        return TaskOpResult(ok=False, reason="lease_lost", task=task, previous_status=task.status)

    async def async_heartbeat_task(
        self,
        task_id: str,
        lease_token: str,
        *,
        lease_seconds: float = 300.0,
        checkpoint_chunk_id: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        now = time.time() if now is None else float(now)
        return await self._atask_owner_mutation(
            task_id, lease_token, now, task_sql.heartbeat_set(now, lease_seconds, checkpoint_chunk_id)
        )

    async def async_release_task(
        self,
        task_id: str,
        lease_token: str,
        *,
        error: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        now = time.time() if now is None else float(now)
        return await self._atask_owner_mutation(task_id, lease_token, now, task_sql.release_set(error))

    async def async_complete_task(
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
        return await self._atask_owner_mutation(
            task_id,
            lease_token,
            now,
            task_sql.complete_set(status, summary, list(result_chunk_ids or []), turn_id),
        )

    async def async_cancel_task(
        self,
        task_id: str,
        agent_id: str,
        *,
        reason: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        now = time.time() if now is None else float(now)
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await self._atask_rows(cur, task_sql.expire_stmt(now, None, task_id))
                current = await self._atask_rows(cur, task_sql.select_stmt(task_id, for_update=True))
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
                rows = await self._atask_rows(cur, task_sql.cancel_stmt(task_id, reason, now))
        return TaskOpResult(
            ok=True,
            task=task_sql.row_to_task(rows[0]),
            previous_status=before.status,
            previous_owner=before.owner,
        )

    async def async_get_task(self, task_id: str, *, now: float | None = None) -> TaskRecord | None:
        now = time.time() if now is None else float(now)
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await self._atask_rows(cur, task_sql.expire_stmt(now, None, task_id))
                rows = await self._atask_rows(cur, task_sql.select_stmt(task_id))
        return task_sql.row_to_task(rows[0]) if rows else None

    async def async_list_tasks(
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
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await self._atask_rows(cur, task_sql.expire_stmt(now, pipeline_id, None))
                rows = await self._atask_rows(
                    cur,
                    task_sql.list_stmt(
                        pipeline_id=pipeline_id, status=status, slot=slot, owner=owner, limit=limit
                    ),
                )
        return [task_sql.row_to_task(row) for row in rows]

    async def async_record_memo(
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
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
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
                return cur.rowcount > 0

    async def _abump_memo_miss(self) -> None:
        """Increment the S4.1 memoization miss counter."""
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "INSERT INTO {schema}.{prefix}memo_stats AS ms (stat_key, stat_value)"
                        " VALUES ('misses', 1)"
                        " ON CONFLICT (stat_key) DO UPDATE SET stat_value = ms.stat_value + 1"
                    )
                )

    async def async_record_memo_miss(self) -> None:
        """Public entry point for bumping the miss counter (S4.1)."""
        await self._abump_memo_miss()

    async def async_memo_stats(self) -> dict[str, int]:
        """Aggregate memoization telemetry: hits, misses, entries, tokens saved.

        ``estimated_tokens_saved`` is an estimate: SUM(hit_count * output_tokens_est).

        If the query fails (e.g. the memo tables are missing because
        migrations haven't run, or the connection drops), this logs a
        warning and re-raises rather than masking the failure as an
        all-zero result — a genuine error must not look identical to "no
        memo activity yet".
        """
        try:
            async with self._aconnect() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        self._sql(
                            "SELECT COUNT(*) AS entry_count,"
                            " COALESCE(SUM(hit_count), 0) AS hits,"
                            " COALESCE(SUM(hit_count * output_tokens_est), 0) AS tokens_saved"
                            " FROM {schema}.{prefix}memo_entries"
                        )
                    )
                    row = await self._afetchone(cur)
                async with conn.cursor() as cur:
                    await cur.execute(
                        self._sql(
                            "SELECT stat_value FROM {schema}.{prefix}memo_stats"
                            " WHERE stat_key = 'misses'"
                        )
                    )
                    miss_row = await self._afetchone(cur)
        except Exception:
            _logger.warning(
                "ncp.memo_stats.query_failed",
                exc_info=True,
                hint="memo_entries/memo_stats tables may be missing or unreachable",
            )
            raise
        return {
            "hits": int(row["hits"]) if row is not None else 0,
            "misses": int(miss_row["stat_value"]) if miss_row is not None else 0,
            "entry_count": int(row["entry_count"]) if row is not None else 0,
            "estimated_tokens_saved": int(row["tokens_saved"]) if row is not None else 0,
        }

    async def async_lookup_memo(self, signature: str) -> dict | None:
        """Look up a memo, unconditionally counting a hit if found and fresh.

        See ``BaseStore.lookup_memo`` for why callers that apply further
        usability gating should prefer ``async_peek_memo`` + ``async_record_memo_hit``/
        ``async_record_memo_miss`` instead.
        """
        memo = await self.async_peek_memo(signature)
        if memo is None:
            await self._abump_memo_miss()
            return None
        await self.async_record_memo_hit(signature)
        return memo

    async def async_peek_memo(self, signature: str) -> dict | None:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "SELECT * FROM {schema}.{prefix}memo_entries WHERE signature = %s"
                    ),
                    (signature,),
                )
                raw = await cur.fetchone()
                description = cur.description
        if raw is None:
            return None
        row = self._normalize_row(raw, description)
        max_age = self.config.memoization_max_age_hours if self.config is not None else 24
        age_seconds = time.time() - float(row["created_at"])
        if age_seconds > max_age * 3600:
            return None
        return dict(row)

    async def async_record_memo_hit(self, signature: str) -> None:
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "UPDATE {schema}.{prefix}memo_entries"
                        " SET hit_count = hit_count + 1, last_hit_at = %s"
                        " WHERE signature = %s"
                    ),
                    (time.time(), signature),
                )

    async def async_update_memo_outcome(
        self, signature: str, outcome: float, verified: bool = False, *,
        only_if: tuple[str | None, list[str]] | None = None,
    ) -> bool:
        matches, expected = "", ()  # type: tuple[str, tuple[str | None, ...]]
        if only_if is not None:
            matches = " AND result_summary IS NOT DISTINCT FROM %s AND chunk_ids = %s"
            expected = (only_if[0], json.dumps(only_if[1]))
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "UPDATE {schema}.{prefix}memo_entries"
                        " SET outcome = %s, verified = %s WHERE signature = %s" + matches
                    ),
                    (outcome, 1 if verified else 0, signature, *expected),
                )
                return cur.rowcount > 0

    async def _aload_unconsumed_outcomes(
        self,
        conn: Any,
        *,
        pipeline_id: str | None = None,
    ) -> list[OutcomeRecord]:
        async with conn.cursor() as cursor:
            if pipeline_id is not None:
                await cursor.execute(
                    self._sql(
                        "SELECT * FROM {schema}.{prefix}outcomes WHERE consumed = 0"
                        " AND (pipeline_id = %s OR pipeline_id IS NULL)"
                        " ORDER BY created_at ASC"
                    ),
                    (pipeline_id,),
                )
            else:
                await cursor.execute(
                    self._sql(
                        "SELECT * FROM {schema}.{prefix}outcomes WHERE consumed = 0 ORDER BY created_at ASC"
                    )
                )
            rows = await self._afetchall(cursor)
        results: list[OutcomeRecord] = []
        for row in rows:
            results.append(PgvectorStore._row_to_outcome(row))
        return results

    async def _aload_outcome_applications(
        self, conn: Any, outcome_ids: Sequence[str]
    ) -> set[tuple[str, str]]:
        return set((await self._aload_outcome_application_steps(conn, outcome_ids)).keys())

    async def _aload_outcome_application_steps(
        self, conn: Any, outcome_ids: Sequence[str]
    ) -> dict[tuple[str, str], float]:
        steps: dict[tuple[str, str], float] = {}
        ids = list(dict.fromkeys(outcome_ids))
        for start in range(0, len(ids), _IN_BATCH):
            batch = ids[start:start + _IN_BATCH]
            placeholders = ",".join(["%s"] * len(batch))
            async with conn.cursor() as cursor:
                await cursor.execute(
                    self._sql(
                        "SELECT outcome_id, chunk_id, applied_step"
                        " FROM {schema}.{prefix}outcome_applications"
                        f" WHERE outcome_id IN ({placeholders})"
                    ),
                    tuple(batch),
                )
                rows = await self._afetchall(cursor)
            for row in rows:
                key = (str(row["outcome_id"]), str(row["chunk_id"]))
                raw_step = row.get("applied_step")
                step = 1.0 if raw_step is None else float(raw_step)
                steps[key] = max(steps.get(key, 0.0), step)
        return steps

    async def _aload_chunk_aliases(self, conn: Any, chunk_ids: Sequence[str]) -> dict[str, str]:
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
                async with conn.cursor() as cursor:
                    await cursor.execute(
                        self._sql(
                            "SELECT alias_id, target_id FROM {schema}.{prefix}chunk_aliases"
                            f" WHERE alias_id IN ({placeholders}) AND reason = %s"
                        ),
                        (*batch, EQUIVALENT_CONSOLIDATION),
                    )
                    rows = await self._afetchall(cursor)
                for row in rows:
                    alias_id, target_id = str(row["alias_id"]), str(row["target_id"])
                    if alias_id not in aliases:
                        aliases[alias_id] = target_id
                        found.append(target_id)
            frontier = [cid for cid in dict.fromkeys(found) if cid not in aliases]
        return aliases

    async def _acalibratable_chunk_ids(
        self,
        conn: Any,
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
            async with conn.cursor() as cursor:
                await cursor.execute(
                    self._sql(
                        "SELECT chunk_id FROM {schema}.{prefix}chunks"
                        f" WHERE chunk_id IN ({placeholders})"
                        " AND src != 'user_verified'"
                        f"{pipeline_clause}"
                        " AND chunk_id NOT IN (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                    ),
                    tuple(params),
                )
                rows = await self._afetchall(cursor)
            found.update(str(row["chunk_id"]) for row in rows)
        return found

    async def _arecord_outcome_applications(
        self,
        conn: Any,
        pairs: Sequence[tuple[str, str]] | Sequence[tuple[str, str, float]],
        *,
        now: float,
    ) -> None:
        if not pairs:
            return
        async with conn.cursor() as cursor:
            for entry in pairs:
                oid, cid = entry[0], entry[1]
                step = float(entry[2]) if len(entry) == 3 else 1.0
                await cursor.execute(
                    self._sql(
                        "INSERT INTO {schema}.{prefix}outcome_applications"
                        " (outcome_id, chunk_id, applied_at, applied_step) VALUES (%s, %s, %s, %s)"
                        " ON CONFLICT (outcome_id, chunk_id) DO UPDATE SET"
                        " applied_at = EXCLUDED.applied_at,"
                        " applied_step = GREATEST({schema}.{prefix}outcome_applications.applied_step, EXCLUDED.applied_step)"
                    ),
                    (oid, cid, now, step),
                )

    async def _amark_outcomes_consumed(
        self, conn: Any, outcome_ids: list[str]
    ) -> None:
        if not outcome_ids:
            return
        placeholders = ",".join(["%s"] * len(outcome_ids))
        async with conn.cursor() as cursor:
            await cursor.execute(
                self._sql(
                    f"UPDATE {{schema}}.{{prefix}}outcomes SET consumed = 1"
                    f" WHERE outcome_id IN ({placeholders})"
                ),
                tuple(outcome_ids),
            )

    async def async_drain_whispers(
        self,
        *,
        agent_id: str,
        pipeline_id: str | None = None,
        max_items: int = 3,
        min_confidence: float = 0.60,
    ) -> list[Whisper]:
        """Drain whispers via native async Redis coordination (no thread shim)."""
        if self._acoordination is None:
            raise NCPStoreUnavailableError(
                "AsyncPgvectorStore whisper coordination requires Redis. "
                "Pass redis_url= or coordination= to enable whispers."
            )
        threshold = self.config.whisper_min_author_reputation if self.config is not None else 0.0
        # CAP-T4: when reputation gating is enabled, peek first and acknowledge
        # only accepted whispers so low-reputation whispers are not dropped.
        if threshold > 0.0:
            peeked = await self._acoordination.peek_whispers(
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
            async with self._aconnect() as conn:
                rep_data = await self._aload_reputation(conn, authors)
            accepted: list[Whisper] = []
            for w in peeked:
                result = rep_data.get(w.from_agent)
                score = (result[0] / (result[0] + result[1])) if result is not None else 0.5
                if score >= threshold:
                    accepted.append(w)
                    if len(accepted) >= max_items:
                        break
            if accepted:
                await self._acoordination.acknowledge_whispers(
                    [w.whisper_id for w in accepted], agent_id=agent_id
                )
            return accepted
        return await self._acoordination.drain_whispers(
            agent_id=agent_id,
            pipeline_id=pipeline_id,
            max_items=max_items,
            min_confidence=min_confidence,
        )

    async def async_peek_whispers(
        self,
        *,
        agent_id: str,
        pipeline_id: str | None = None,
        max_items: int = 3,
        min_confidence: float = 0.60,
        task_ids: Sequence[str] | None = None,
        whisper_types: Sequence[str] | None = None,
    ) -> list[Whisper]:
        """Return eligible whispers without consuming them, via native async Redis coordination."""
        if self._acoordination is None:
            raise NCPStoreUnavailableError(
                "AsyncPgvectorStore whisper coordination requires Redis. "
                "Pass redis_url= or coordination= to enable whispers."
            )
        return await self._acoordination.peek_whispers(
            agent_id=agent_id,
            pipeline_id=pipeline_id,
            max_items=max_items,
            min_confidence=min_confidence,
            task_ids=task_ids,
            whisper_types=whisper_types,
        )

    async def async_get_pipeline_goal_versions(
        self, *, pipeline_id: str, current_agent: str | None = None
    ) -> dict[str, int]:
        """Latest goal_version of each agent in a pipeline, without ``current_agent``."""
        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    self._sql(
                        "SELECT DISTINCT ON (agent_id) agent_id, snapshot_json FROM {schema}.{prefix}conscious_log"
                        " WHERE pipeline_id = %s ORDER BY agent_id, logged_at DESC"
                    ),
                    (pipeline_id,),
                )
                rows = await self._afetchall(cur)
        versions: dict[str, int] = {}
        for row in rows:
            snapshot = row["snapshot_json"]
            try:
                if isinstance(snapshot, str):
                    snapshot = json.loads(snapshot)
                if isinstance(snapshot, dict) and row["agent_id"] != current_agent:
                    versions[str(row["agent_id"])] = int(snapshot.get("goal_version", 1))
            except (TypeError, ValueError):
                continue
        return versions

    async def async_acknowledge_whispers(
        self,
        whisper_ids: Sequence[str],
        *,
        agent_id: str | None = None,
    ) -> int:
        """Acknowledge whispers via native async Redis coordination."""
        if self._acoordination is None:
            raise NCPStoreUnavailableError(
                "AsyncPgvectorStore whisper coordination requires Redis. "
                "Pass redis_url= or coordination= to enable whispers."
            )
        return await self._acoordination.acknowledge_whispers(list(whisper_ids), agent_id=agent_id)

    # ------------------------------------------------------------------
    # Chunk validation helper
    # ------------------------------------------------------------------

    def _validate_chunk_for_write(self, chunk: SubconsciousChunk) -> SubconsciousChunk:
        validated = SubconsciousChunk.model_validate(chunk.model_dump())
        return validated.model_copy(update={"age_seconds": max(0.0, validated.age_seconds)})

    # ------------------------------------------------------------------
    # Row helper (shared logic from PgvectorStore)
    # ------------------------------------------------------------------

    def _row_to_chunk(self, row: dict[str, Any]) -> SubconsciousChunk:
        created_at = float(row["created_at"])
        raw_meta = row.get("meta")
        meta = json.loads(raw_meta) if isinstance(raw_meta, str) and raw_meta else (raw_meta if isinstance(raw_meta, dict) else {})
        raw_source_refs = row.get("source_refs")
        source_refs = (
            json.loads(raw_source_refs)
            if isinstance(raw_source_refs, str) and raw_source_refs
            else (list(raw_source_refs) if isinstance(raw_source_refs, list) else [])
        )
        raw_conditions = row.get("conditions")
        conditions = (
            [str(item) for item in json.loads(raw_conditions)]
            if isinstance(raw_conditions, str) and raw_conditions
            else ([str(item) for item in raw_conditions] if isinstance(raw_conditions, list) else [])
        )
        return SubconsciousChunk(
            chunk_id=str(row["chunk_id"]),
            layer=str(row["layer"]),
            content=str(row["content"]),
            src=str(row["src"]),
            written_by=str(row["written_by"]),
            caused_by=row.get("caused_by"),
            conscious_hash=row.get("conscious_hash"),
            evidence_id=row.get("evidence_id"),
            generation=int(row.get("generation", 0)),
            base_trust=float(row.get("base_trust", 0.7)),
            written_at_drift=float(row["written_at_drift"]) if row.get("written_at_drift") is not None else 0.0,
            result_confidence=row.get("result_confidence"),
            result_attempts=row.get("result_attempts"),
            conditions=conditions,
            valid_while=row.get("valid_while"),
            expiry=row.get("expiry"),
            owner=row.get("owner"),
            chunk_type=str(row.get("chunk_type", "prose")),
            pipeline_id=row.get("pipeline_id"),
            scope=str(row.get("scope", "pipeline")),
            zone=str(row.get("zone", "working")),
            schema_version=int(row.get("schema_version", 1)),
            supersedes=row.get("supersedes"),
            source_refs=source_refs,
            raw_ref=meta.get("raw_ref") if isinstance(meta, dict) else None,
            age_seconds=max(0.0, time.time() - created_at),
            retrieval_count=int(row["retrieval_count"]) if row.get("retrieval_count") is not None else 0,
            last_retrieved_at=float(row["last_retrieved_at"]) if row.get("last_retrieved_at") is not None else None,
            dissent_count=int(row.get("dissent_count") or 0),
            verified=bool(row.get("verified")) if row.get("verified") is not None else False,
            embedding=self._decode_embedding(row.get("embedding")),
            valid_from=float(row["valid_from"]) if row.get("valid_from") is not None else None,
            valid_to=float(row["valid_to"]) if row.get("valid_to") is not None else None,
            superseded_by=row.get("superseded_by"),
        )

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

    async def _acount_rows(self, connection: Any, table: str, *, pipeline_id: str | None = None) -> int:
        async with connection.cursor() as cursor:
            statement = f"SELECT COUNT(*) AS count FROM {self._table_name(table)}"
            params: tuple[object, ...] = ()
            if pipeline_id is not None and table in {"chunks", "turn_records", "conscious_log", "cost_log"}:
                statement += " WHERE pipeline_id = %s"
                params = (pipeline_id,)
            await cursor.execute(statement, params)
            row = await self._afetchone(cursor)
        return int(row["count"] if row is not None else 0)

    async def _acount_distinct_pipelines(self, connection: Any) -> int:
        async with connection.cursor() as cursor:
            await cursor.execute(f"SELECT COUNT(DISTINCT pipeline_id) AS count FROM {self._table_name('chunks')}")
            row = await self._afetchone(cursor)
        return int(row["count"] if row is not None else 0)

    async def _asum_cost(self, connection: Any, *, pipeline_id: str | None = None) -> float:
        async with connection.cursor() as cursor:
            statement = f"SELECT COALESCE(SUM(cost_usd), 0.0) AS total FROM {self._table_name('cost_log')}"
            params: tuple[object, ...] = ()
            if pipeline_id is not None:
                statement += " WHERE pipeline_id = %s"
                params = (pipeline_id,)
            await cursor.execute(statement, params)
            row = await self._afetchone(cursor)
        return float(row["total"] if row is not None else 0.0)

    async def _amax_column(
        self,
        connection: Any,
        table: str,
        column: str,
        *,
        pipeline_id: str | None = None,
    ) -> float | None:
        async with connection.cursor() as cursor:
            statement = f"SELECT MAX({column}) AS latest FROM {self._table_name(table)}"
            params: tuple[object, ...] = ()
            if pipeline_id is not None and table in {"chunks", "turn_records", "conscious_log", "cost_log"}:
                statement += " WHERE pipeline_id = %s"
                params = (pipeline_id,)
            await cursor.execute(statement, params)
            row = await self._afetchone(cursor)
        if row is None or row["latest"] is None:
            return None
        return float(row["latest"])

    async def _alayer_counts(self, connection: Any, *, pipeline_id: str | None = None) -> dict[str, int]:
        async with connection.cursor() as cursor:
            statement = (
                f"SELECT layer, COUNT(*) AS count FROM {self._table_name('chunks')}"
                + (" WHERE pipeline_id = %s" if pipeline_id is not None else "")
                + " GROUP BY layer ORDER BY count DESC, layer ASC"
            )
            await cursor.execute(statement, () if pipeline_id is None else (pipeline_id,))
            rows = await self._afetchall(cursor)
        return {str(row["layer"]): int(row["count"]) for row in rows}

    async def _arecent_pipelines(self, connection: Any, *, pipeline_id: str | None = None) -> list[dict[str, object]]:
        async with connection.cursor() as cursor:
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
            await cursor.execute(statement, params)
            rows = await self._afetchall(cursor)
        return [
            {
                "pipeline_id": str(row["pipeline_id"]),
                "chunk_count": int(row["chunk_count"]),
                "last_chunk_at": float(row["last_chunk_at"]),
            }
            for row in rows
            if row["pipeline_id"] is not None
        ]

    async def _acost_summary_row(self, connection: Any, *, pipeline_id: str | None = None) -> dict[str, object]:
        async with connection.cursor() as cursor:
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
            await cursor.execute(statement, params)
            row = await self._afetchone(cursor)
        return {
            "cost_usd_total": float(row["cost_usd_total"]),
            "input_tokens_total": int(row["input_tokens_total"]),
            "output_tokens_total": int(row["output_tokens_total"]),
            "cache_read_tokens_total": int(row["cache_read_tokens_total"]),
            "entry_count": int(row["entry_count"]),
            "avg_latency_ms": float(row["avg_latency_ms"]),
        }

    async def _acost_group_rows(
        self,
        connection: Any,
        *,
        group_by: str,
        pipeline_id: str | None = None,
    ) -> list[dict[str, object]]:
        async with connection.cursor() as cursor:
            statement = (
                f"SELECT {group_by}, COUNT(*) AS turns, COALESCE(SUM(cost_usd), 0.0) AS cost_usd_total "
                f"FROM {self._table_name('cost_log')}"
            )
            params: tuple[object, ...] = ()
            if pipeline_id is not None:
                statement += " WHERE pipeline_id = %s"
                params = (pipeline_id,)
            statement += f" GROUP BY {group_by} ORDER BY cost_usd_total DESC, {group_by} ASC"
            await cursor.execute(statement, params)
            rows = await self._afetchall(cursor)
        return [
            {
                group_by: str(row[group_by]),
                "turns": int(row["turns"]),
                "cost_usd_total": float(row["cost_usd_total"]),
            }
            for row in rows
        ]

    async def _arecent_cost_rows(
        self,
        connection: Any,
        *,
        pipeline_id: str | None = None,
        limit: int,
    ) -> list[dict[str, object]]:
        async with connection.cursor() as cursor:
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
            await cursor.execute(statement, tuple(params))
            rows = await self._afetchall(cursor)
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

    async def _achunk_distribution(
        self,
        connection: Any,
        *,
        pipeline_id: str | None,
        live_filter: str,
    ) -> list[dict[str, object]]:
        async with connection.cursor() as cursor:
            if pipeline_id is not None:
                await cursor.execute(
                    f"SELECT layer, zone, COUNT(*) AS count FROM {self._table_name('chunks')}"
                    f" WHERE {live_filter} AND pipeline_id = %s"
                    " GROUP BY layer, zone ORDER BY layer, zone",
                    (pipeline_id,),
                )
            else:
                await cursor.execute(
                    f"SELECT layer, zone, COUNT(*) AS count FROM {self._table_name('chunks')}"
                    f" WHERE {live_filter}"
                    " GROUP BY layer, zone ORDER BY layer, zone"
                )
            rows = await self._afetchall(cursor)
        return [
            {"layer": str(row["layer"]), "zone": str(row["zone"]), "count": int(row["count"])}
            for row in rows
        ]

    async def _aage_brackets(
        self,
        connection: Any,
        *,
        pipeline_id: str | None,
        live_filter: str,
        now: float,
    ) -> list[dict[str, object]]:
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
        async with connection.cursor() as cursor:
            await cursor.execute(bracket_sql, tuple(bracket_params))
            bracket_rows = await self._afetchall(cursor)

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
            async with connection.cursor() as cursor:
                await cursor.execute(tl_sql, tuple(tl_params))
                tl_row = await self._afetchone(cursor)
            if tl_row is not None:
                bracket_top_layer[bracket_label] = str(tl_row["layer"])

        return [
            {
                "bracket": str(row["bracket"]),
                "count": int(row["count"]),
                "avg_trust": round(float(row["avg_trust"]), 4) if row["avg_trust"] is not None else 0.0,
                "top_layer": bracket_top_layer.get(str(row["bracket"]), "-"),
            }
            for row in bracket_rows
        ]

    async def _atop_chunks(
        self,
        connection: Any,
        *,
        pipeline_id: str | None,
        live_filter: str,
        now: float,
    ) -> list[dict[str, object]]:
        async with connection.cursor() as cursor:
            if pipeline_id is not None:
                await cursor.execute(
                    f"SELECT chunk_id, layer, zone, pipeline_id, base_trust, created_at"
                    f" FROM {self._table_name('chunks')}"
                    f" WHERE {live_filter} AND pipeline_id = %s"
                    " ORDER BY base_trust DESC, created_at DESC LIMIT 5",
                    (pipeline_id,),
                )
            else:
                await cursor.execute(
                    f"SELECT chunk_id, layer, zone, pipeline_id, base_trust, created_at"
                    f" FROM {self._table_name('chunks')}"
                    f" WHERE {live_filter}"
                    " ORDER BY base_trust DESC, created_at DESC LIMIT 5"
                )
            rows = await self._afetchall(cursor)
        return [
            {
                "chunk_id": str(row["chunk_id"])[:16],
                "layer": str(row["layer"]),
                "zone": str(row["zone"]),
                "pipeline_id": row["pipeline_id"],
                "base_trust": float(row["base_trust"]),
                "age_seconds": round(now - float(row["created_at"]), 1),
            }
            for row in rows
        ]

    async def _apipeline_summary(
        self,
        connection: Any,
        *,
        pipeline_id: str | None,
        live_filter: str,
    ) -> list[dict[str, object]]:
        async with connection.cursor() as cursor:
            if pipeline_id is not None:
                await cursor.execute(
                    f"SELECT pipeline_id, COUNT(*) AS chunk_count, MAX(created_at) AS last_activity"
                    f" FROM {self._table_name('chunks')}"
                    f" WHERE {live_filter} AND pipeline_id = %s"
                    " GROUP BY pipeline_id ORDER BY last_activity DESC",
                    (pipeline_id,),
                )
            else:
                await cursor.execute(
                    f"SELECT pipeline_id, COUNT(*) AS chunk_count, MAX(created_at) AS last_activity"
                    f" FROM {self._table_name('chunks')}"
                    f" WHERE {live_filter} AND pipeline_id IS NOT NULL"
                    " GROUP BY pipeline_id ORDER BY last_activity DESC LIMIT 20"
                )
            rows = await self._afetchall(cursor)
        return [
            {
                "pipeline_id": str(row["pipeline_id"]),
                "chunk_count": int(row["chunk_count"]),
                "last_activity": float(row["last_activity"]),
            }
            for row in rows
            if row["pipeline_id"] is not None
        ]

    # ------------------------------------------------------------------
    # Async consolidation — full parity with sync consolidate()
    # ------------------------------------------------------------------

    async def async_consolidate(
        self,
        *,
        pipeline_id: str | None = None,
        dry_run: bool = False,
        similarity_threshold: float = 0.65,
        trust_floor: float = 0.10,
    ) -> ConsolidationReport:
        """Merge redundant chunks using async DB I/O. Full parity with consolidate()."""
        started = time.monotonic()
        report = ConsolidationReport(dry_run=dry_run, pipeline_id=pipeline_id)

        async with self._aconnect() as conn:
            async with conn.cursor() as cur:
                if not dry_run:
                    await cur.execute(
                        "SELECT pg_advisory_xact_lock(%s)",
                        (consolidation_lock_key(self.schema, self.table_prefix),),
                    )
                if pipeline_id is not None:
                    await cur.execute(
                        self._sql(
                            "SELECT * FROM {schema}.{prefix}chunks"
                            " WHERE chunk_id NOT IN"
                            " (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                            " AND pipeline_id = %s"
                        ),
                        (pipeline_id,),
                    )
                else:
                    await cur.execute(
                        self._sql(
                            "SELECT * FROM {schema}.{prefix}chunks"
                            " WHERE chunk_id NOT IN"
                            " (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                        )
                    )
                rows = await cur.fetchall()
                desc = cur.description

            all_chunks = [self._row_to_chunk(self._normalize_row(r, desc)) for r in rows]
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
                        async with conn.cursor() as cur:
                            prior_supersedes = parse_supersedes_ids(keeper.supersedes)
                            merged_supersedes = list(dict.fromkeys([*prior_supersedes, *loser_ids]))
                            supersedes_json = json.dumps(merged_supersedes)
                            new_gen = keeper.generation + 1
                            dissenters: dict[str, set[str]] = {}
                            for cid in [keeper.chunk_id, *loser_ids]:
                                await cur.execute(
                                    self._sql(
                                        "SELECT identity_id FROM {schema}.{prefix}dissent_log WHERE chunk_id = %s"
                                    ),
                                    (cid,),
                                )
                                dissenters[cid] = {str(r["identity_id"]) for r in await self._afetchall(cur)}
                            total_dissent = merged_dissent_count(
                                {c.chunk_id: c.dissent_count for c in (keeper, *losers)}, dissenters
                            )
                            if keeper.caused_by in loser_ids:
                                # A deleted source must not stay referenced by its keeper.
                                await cur.execute(
                                    self._sql(
                                        "UPDATE {schema}.{prefix}chunks SET caused_by = NULL WHERE chunk_id = %s"
                                    ),
                                    (keeper.chunk_id,),
                                )
                            total_retrieval = keeper.retrieval_count + sum(c.retrieval_count for c in losers)
                            rederived: list[str] = []
                            for loser_id in loser_ids:
                                await cur.execute(
                                    self._sql(
                                        "DELETE FROM {schema}.{prefix}chunks"
                                        " WHERE chunk_id = %s"
                                    ),
                                    (loser_id,),
                                )
                                # Repoint historical rows so version chains never dangle.
                                await cur.execute(
                                    self._sql(
                                        "UPDATE {schema}.{prefix}chunks"
                                        " SET superseded_by = %s WHERE superseded_by = %s"
                                    ),
                                    (keeper.chunk_id, loser_id),
                                )
                                rederived += [
                                    child
                                    for child in await self._async_derivation_children(conn, loser_id)
                                    if child != keeper.chunk_id
                                ]
                                await cur.execute(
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
                                await cur.execute(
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
                                    await cur.execute(
                                        self._sql(
                                            "INSERT INTO {schema}.{prefix}dissent_log (chunk_id, identity_id, created_at)"
                                            " SELECT %s, identity_id, created_at FROM {schema}.{prefix}dissent_log"
                                            " WHERE chunk_id = %s ON CONFLICT DO NOTHING"
                                        ),
                                        (keeper.chunk_id, loser_id),
                                    )
                                    await cur.execute(
                                        self._sql("DELETE FROM {schema}.{prefix}dissent_log WHERE chunk_id = %s"),
                                        (loser_id,),
                                    )
                                await cur.execute(
                                    self._sql(
                                        "UPDATE {schema}.{prefix}chunks"
                                        " SET caused_by = %s WHERE caused_by = %s AND chunk_id != %s"
                                    ),
                                    (keeper.chunk_id, loser_id, keeper.chunk_id),
                                )
                                await cur.execute(
                                    self._sql(
                                        "INSERT INTO {schema}.{prefix}tombstones"
                                        " (chunk_id, forward_ref, tombstoned_at, expires_at)"
                                        " VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING"
                                    ),
                                    (loser_id, keeper.chunk_id, time.time(), time.time() + 86400),
                                )
                                # Durable (unlike the expiring tombstone): lets outcome
                                # feedback recorded against the loser credit the keeper.
                                validate_chunk_alias(loser_id, keeper.chunk_id, EQUIVALENT_CONSOLIDATION)
                                await cur.execute(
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
                            await cur.execute(
                                self._sql(
                                    "UPDATE {schema}.{prefix}chunks"
                                    " SET generation = %s, supersedes = %s,"
                                    " dissent_count = %s, retrieval_count = %s"
                                    " WHERE chunk_id = %s"
                                ),
                                (new_gen, supersedes_json, total_dissent, total_retrieval, keeper.chunk_id),
                            )
                            await self._async_reclamp_derivation_for_chunks(conn, rederived)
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
            await self._async_emit_consolidation_whisper(pipeline_id=pipeline_id)

        report.duration_seconds = time.monotonic() - started
        return report

    async def _async_emit_consolidation_whisper(self, *, pipeline_id: str | None) -> None:
        """Emit consolidation_ready whisper via async coordination. Silently swallows errors."""
        if self._acoordination is None:
            return
        whisper = Whisper(
            from_agent="ncp_consolidator",
            target="*",
            whisper_type="consolidation_ready",
            payload=f"consolidation_complete pipeline:{pipeline_id or 'all'}",
            confidence=1.0,
            pipeline_id=pipeline_id,
        )
        try:
            await self._acoordination.emit_whisper(whisper)
        except Exception:
            pass

    async def async_calibrate(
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
        """Re-score base_trust on live chunks using async DB I/O. Full parity with calibrate()."""
        started = time.monotonic()
        report = CalibrationReport(dry_run=dry_run, pipeline_id=pipeline_id)

        if chunk_id is not None:
            if trust is None or not (0.0 <= trust <= 1.0):
                raise ValueError(
                    f"trust must be in [0.0, 1.0] when chunk_id is specified, got {trust!r}"
                )
            row = None
            desc = None
            async with self._aconnect() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        self._sql(
                            "SELECT * FROM {schema}.{prefix}chunks"
                            " WHERE chunk_id = %s"
                            " AND chunk_id NOT IN"
                            " (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                        ),
                        (chunk_id,),
                    )
                    row = await cur.fetchone()
                    desc = cur.description
            if row is None:
                report.skipped += 1
                report.duration_seconds = time.monotonic() - started
                return report
            chunk_obj = self._row_to_chunk(self._normalize_row(row, desc))
            report.change_log.append({
                "chunk_id": chunk_id,
                "old_trust": chunk_obj.base_trust,
                "new_trust": trust,
                "reason": "manual_override",
            })
            if not dry_run:
                async with self._aconnect() as conn:
                    async with conn.cursor() as cur:
                        await cur.execute(
                            self._sql(
                                "UPDATE {schema}.{prefix}chunks"
                                " SET base_trust = %s WHERE chunk_id = %s"
                            ),
                            (trust, chunk_id),
                        )
                        updated = int(getattr(cur, "rowcount", 0)) > 0
                if updated:
                    report.adjusted += 1
                else:
                    report.skipped += 1
            else:
                report.adjusted += 1
            report.duration_seconds = time.monotonic() - started
            return report

        cutoff_age = recency_half_life_seconds
        # One connection, so one transaction, for the whole writing pass: the
        # advisory lock below is transaction-scoped and must cover every read and
        # write, as in PgvectorStore.calibrate. Separate transactions released it
        # after the first read, so a concurrent sync pass could interleave and
        # double-count outcomes and retrieval counts into reputation.
        async with self._aconnect() as pass_conn:
            async with self._ashared(pass_conn) as conn:
                async with conn.cursor() as cur:
                    if not dry_run:
                        # Same lock as PgvectorStore.calibrate: serializes writing
                        # passes (sync or async) so outcomes and retrieval counts
                        # are never double-counted into reputation.
                        await cur.execute(
                            "SELECT pg_advisory_xact_lock(%s)",
                            (calibration_lock_key(self.schema, self.table_prefix),),
                        )
                    if pipeline_id is not None:
                        await cur.execute(
                            self._sql(
                                "SELECT chunk_id, base_trust, src, written_by, generation, created_at,"
                                " retrieval_count, caused_by, dissent_count, pipeline_id,"
                                " CASE WHEN src = 'skill_ref' THEN conditions END AS skill_conditions"
                                " FROM {schema}.{prefix}chunks"
                                " WHERE chunk_id NOT IN"
                                " (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                                " AND pipeline_id = %s"
                            ),
                            (pipeline_id,),
                        )
                    else:
                        await cur.execute(
                            self._sql(
                                "SELECT chunk_id, base_trust, src, written_by, generation, created_at,"
                                " retrieval_count, caused_by, dissent_count, pipeline_id,"
                                " CASE WHEN src = 'skill_ref' THEN conditions END AS skill_conditions"
                                " FROM {schema}.{prefix}chunks"
                                " WHERE chunk_id NOT IN"
                                " (SELECT chunk_id FROM {schema}.{prefix}tombstones)"
                            )
                        )
                    rows = await cur.fetchall()
                    desc = cur.description

            updates: list[tuple[float, str]] = []
            feedback_rows: list[FeedbackRow] = []
            chunk_author: dict[str, str] = {}
            consumed_feedback_ids: list[str] = []
            now = time.time()
            normalized_rows = [self._normalize_row(row, desc) for row in rows]
            # R9: user-registered skills are never batch-decayed.
            exempt_skill_ids = registered_skill_chunk_ids(
                (str(r["chunk_id"]), r["skill_conditions"])
                for r in normalized_rows
                if r.get("skill_conditions")
            )
            for r in normalized_rows:
                cid = str(r["chunk_id"])
                bt = float(r.get("base_trust", 0.7))
                src = str(r.get("src") or "")
                generation = int(r.get("generation") or 0)
                created_at = float(r.get("created_at") or now)
                rc = int(r.get("retrieval_count") or 0)
                age_seconds = max(0.0, now - created_at)

                if src == "user_verified":
                    report.protected += 1
                    continue

                if not feedback_mode:
                    if cid in exempt_skill_ids:
                        report.protected += 1
                    elif age_seconds > cutoff_age and bt > 0.5 and generation == 0:
                        new_trust = max(0.0, bt * decay_factor)
                        report.change_log.append({
                            "chunk_id": cid,
                            "old_trust": bt,
                            "new_trust": new_trust,
                            "reason": "batch_decay",
                        })
                        updates.append((new_trust, cid))
                        report.adjusted += 1
                    else:
                        report.skipped += 1
                else:
                    written_by = str(r.get("written_by") or "system")
                    chunk_author[cid] = self.resolve_identity(written_by, pipeline_id=pipeline_id)
                    feedback_rows.append(
                        FeedbackRow(
                            chunk_id=cid,
                            pipeline_id=r.get("pipeline_id"),
                            base_trust=bt,
                            retrieval_count=rc,
                            caused_by=r.get("caused_by"),
                            dissent_count=int(r.get("dissent_count") or 0),
                        )
                    )

            # CAP-T3: initialize outcome tracking
            consumed_outcome_ids: list[str] = []
            applied_now: list[tuple[str, str, float]] = []
            if feedback_mode and feedback_rows:
                # WI-G3: chunks without a caused_by scalar (e.g. edges added via
                # the MCP edges arg only) still get an ancestor via a caused_by
                # edge row, so multi-hop propagation can walk them.
                missing_parent_ids = [row.chunk_id for row in feedback_rows if not row.caused_by]
                if missing_parent_ids and propagation_factor > 0.0 and propagation_max_hops > 0:
                    fallback_edges = await self._aquery_chunk_edges(
                        pass_conn,
                        [cid for cid in dict.fromkeys(missing_parent_ids) if cid],
                        edge_types=["caused_by"],
                        direction="out",
                        limit=None,
                    )
                    fallback_parent = resolve_caused_by_fallback(fallback_edges)
                    if fallback_parent:
                        feedback_rows = [
                            dataclass_replace(row, caused_by=fallback_parent[row.chunk_id])
                            if row.chunk_id in fallback_parent
                            else row
                            for row in feedback_rows
                        ]

                outcome_evidence = None
                async with self._ashared(pass_conn) as conn:
                    outcomes = await self._aload_unconsumed_outcomes(conn, pipeline_id=pipeline_id)
                    if outcomes:
                        from ncp.stores.calibration import (
                            apply_outcome_step_aliases,
                            compute_outcome_evidence,
                            scope_outcome_steps,
                            settled_outcome_ids,
                        )
                        prior_steps = await self._aload_outcome_application_steps(
                            conn, [o.outcome_id for o in outcomes]
                        )
                        outcomes, prior_steps, alias_audit = apply_outcome_step_aliases(
                            outcomes,
                            await self._aload_chunk_aliases(conn, [cid for o in outcomes for cid in o.chunk_ids]),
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
                        calibratable = await self._acalibratable_chunk_ids(
                            conn, [cid for o in outcomes for cid in o.chunk_ids]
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
                async with self._ashared(pass_conn) as conn:
                    prior = await self._aload_reputation(
                        conn,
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

            if not dry_run and (
                updates or (feedback_mode and (rep_updates or consumed_feedback_ids or consumed_outcome_ids or applied_now))
            ):
                async with self._ashared(pass_conn) as conn:
                    if updates:
                        async with conn.cursor() as cur:
                            for new_trust, cid in updates:
                                await cur.execute(
                                    self._sql(
                                        "UPDATE {schema}.{prefix}chunks"
                                        " SET base_trust = %s WHERE chunk_id = %s"
                                    ),
                                    (new_trust, cid),
                                )
                    if feedback_mode:
                        await self._aupsert_reputation_updates(conn, rep_updates, now=now)
                        if consumed_feedback_ids:
                            async with conn.cursor() as cur:
                                placeholders = ",".join(["%s"] * len(consumed_feedback_ids))
                                await cur.execute(
                                    self._sql(
                                        "UPDATE {schema}.{prefix}chunks"
                                        " SET retrieval_count = 0, dissent_count = 0"
                                        f" WHERE chunk_id IN ({placeholders})"
                                    ),
                                    tuple(consumed_feedback_ids),
                                )
                        await self._arecord_outcome_applications(conn, applied_now, now=now)
                        if consumed_outcome_ids:
                            await self._amark_outcomes_consumed(conn, consumed_outcome_ids)

        report.duration_seconds = time.monotonic() - started
        return report

    def resolve_identity(
        self,
        agent_id: str,
        *,
        pipeline_id: str | None = None,
        signature: str | None = None,
        content: str | None = None,
    ) -> str:
        del pipeline_id, signature, content
        return agent_id

    # ------------------------------------------------------------------
    # Sync abstract methods — not supported on async-native store
    # ------------------------------------------------------------------

    def _not_implemented(self, name: str) -> None:
        raise NotImplementedError(
            f"{name} is not available on AsyncPgvectorStore. "
            "Use async_* methods or PgvectorStore for sync access."
        )

    def write(self, chunk: SubconsciousChunk, *, allow_duplicate: bool = False) -> bool:  # type: ignore[override]
        self._not_implemented("write")
        return False  # unreachable

    def query(self, text: str, **kwargs: Any) -> list[SubconsciousChunk]:  # type: ignore[override]
        self._not_implemented("query")
        return []  # unreachable

    def emit_whisper(self, whisper: Whisper) -> None:
        self._not_implemented("emit_whisper")

    def drain_whispers(self, *, agent_id: str, **kwargs: Any) -> list[Whisper]:  # type: ignore[override]
        self._not_implemented("drain_whispers")
        return []

    def peek_whispers(self, *, agent_id: str, **kwargs: Any) -> list[Whisper]:  # type: ignore[override]
        self._not_implemented("peek_whispers")
        return []

    def acknowledge_whispers(self, whisper_ids: Any, *, agent_id: str | None = None) -> int:  # type: ignore[override]
        self._not_implemented("acknowledge_whispers")
        return 0

    def whisper_pending(self, whisper_id: str) -> bool:  # type: ignore[override]
        self._not_implemented("whisper_pending")
        return False

    def get_working_zone(self, **kwargs: Any) -> Any:  # type: ignore[override]
        self._not_implemented("get_working_zone")

    def log_turn_record(self, record: TurnRecord) -> None:
        self._not_implemented("log_turn_record")

    def resolve_recent_ref(self, ref: str) -> TurnRecord | None:
        self._not_implemented("resolve_recent_ref")
        return None

    def list_chunks(self, **kwargs: Any) -> dict[str, object]:  # type: ignore[override]
        self._not_implemented("list_chunks")
        return {}  # unreachable

    def list_whispers(self, **kwargs: Any) -> list[dict]:  # type: ignore[override]
        self._not_implemented("list_whispers")
        return []  # unreachable

    def list_turns(self, **kwargs: Any) -> list[TurnRecord]:  # type: ignore[override]
        self._not_implemented("list_turns")
        return []  # unreachable

    def log_cost(self, *, agent_id: str, response: NCPResponse) -> None:
        self._not_implemented("log_cost")

    def log_cost_raw(self, **kwargs: Any) -> None:  # type: ignore[override]
        self._not_implemented("log_cost_raw")

    def log_embedding_cost(self, **kwargs: Any) -> None:
        """Sync facade not supported; use async_log_embedding_cost() on this async-native store."""
        self._not_implemented("log_embedding_cost")

    def embedding_cost_summary(self, **kwargs: Any) -> Any:
        """Sync facade not supported; use async_embedding_cost_summary() on this async-native store."""
        self._not_implemented("embedding_cost_summary")
        return {}

    def log_conscious(self, conscious: ConsciousBlock, *, snapshot_hash: str) -> None:
        self._not_implemented("log_conscious")

    def load_latest_conscious(self, *, pipeline_id: str | None, agent_id: str) -> ConsciousBlock | None:
        self._not_implemented("load_latest_conscious")
        return None

    def get_pipeline_goal_versions(self, *, pipeline_id: str, **kwargs: Any) -> dict[str, int]:  # type: ignore[override]
        self._not_implemented("get_pipeline_goal_versions")
        return {}

    def get_chunk_records_by_ids(self, ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        self._not_implemented("get_chunk_records_by_ids")
        return {}  # unreachable

    def get_chunk_aliases_for(self, ids: Sequence[str]) -> dict[str, str]:
        self._not_implemented("get_chunk_aliases_for")
        return {}  # unreachable

    def get_sidecar_witness(self, project: str) -> str | None:
        self._not_implemented("get_sidecar_witness")
        return None  # unreachable

    def swap_sidecar_witness(self, project: str, old: str | None, new: str | None) -> bool:
        self._not_implemented("swap_sidecar_witness")
        return False  # unreachable

    def get_chunk_records_and_witness(
        self, ids: Sequence[str], project: str
    ) -> tuple[dict[str, dict[str, Any]], str | None]:
        self._not_implemented("get_chunk_records_and_witness")
        return {}, None  # unreachable

    def consolidate(self, **kwargs: Any) -> Any:  # type: ignore[override]
        self._not_implemented("consolidate")

    def calibrate(self, **kwargs: Any) -> Any:  # type: ignore[override]
        self._not_implemented("calibrate")

    def viz_data(self, **kwargs: Any) -> Any:  # type: ignore[override]
        self._not_implemented("viz_data")

    def status_detail(self, **kwargs: Any) -> Any:  # type: ignore[override]
        self._not_implemented("status_detail")

    def cost_summary(self, **kwargs: Any) -> Any:  # type: ignore[override]
        self._not_implemented("cost_summary")
