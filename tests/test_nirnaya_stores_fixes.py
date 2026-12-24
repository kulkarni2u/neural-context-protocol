"""Focused regression tests for nirnaya store fixes."""

from __future__ import annotations

import json
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ncp.config import NCPConfig
from ncp.stores.migrations import MigrationRunner
from ncp.stores.calibration import rollup_reputation
from ncp.stores.redis_coordination import RedisCoordination
from ncp.stores.retrieval import RetrievalPolicy
from ncp.stores.sqlite import SQLiteStore
from ncp.types import SubconsciousChunk


def _chunk(
    chunk_id: str,
    content: str,
    *,
    src: str = "tool_result",
    written_by: str = "agent_a",
    base_trust: float = 0.7,
    conditions: list[str] | None = None,
    expiry: float | None = None,
    supersedes: str | None = None,
    caused_by: str | None = None,
    retrieval_count: int = 0,
    dissent_count: int = 0,
    pipeline_id: str = "pipe_test",
) -> SubconsciousChunk:
    return SubconsciousChunk(
        chunk_id=chunk_id,
        layer="semantic",
        content=content,
        src=src,
        written_by=written_by,
        base_trust=base_trust,
        conditions=conditions or [],
        expiry=expiry,
        supersedes=supersedes,
        caused_by=caused_by,
        retrieval_count=retrieval_count,
        dissent_count=dissent_count,
        pipeline_id=pipeline_id,
        zone="working",
        scope="pipeline",
    )


# ---------------------------------------------------------------------------
# 1. rollup_reputation double-counting & zero delta
# ---------------------------------------------------------------------------


def test_rollup_reputation_no_double_count_when_reflected_in_change_log() -> None:
    change_log = [{"chunk_id": "c1", "old_trust": 0.5, "new_trust": 0.8, "reason": "outcome_success"}]
    updates = rollup_reputation(
        change_log,
        {"c1": "author_a"},
        {"author_a": (1.0, 1.0)},
        gain=2.0,
        forget=1.0,
        outcome_evidence={"c1": 0.3},
    )
    assert len(updates) == 1
    u = updates[0]
    assert u.positive_evidence == pytest.approx(0.3 * 2.0)
    assert u.negative_evidence == pytest.approx(0.0)
    assert u.obs_delta == 1


def test_rollup_reputation_skips_zero_outcome_evidence() -> None:
    updates = rollup_reputation(
        [],
        {"c1": "author_a"},
        {"author_a": (1.0, 1.0)},
        gain=2.0,
        forget=1.0,
        outcome_evidence={"c1": 0.0},
    )
    assert updates == ()


def test_rollup_reputation_adds_only_unapplied_clamped_remainder() -> None:
    # Positive clamp: old=0.8, new=1.0 (delta=0.2), oe=+0.5 -> remainder=+0.3, total=0.5
    pos_updates = rollup_reputation(
        [{"chunk_id": "c1", "old_trust": 0.8, "new_trust": 1.0, "reason": "outcome_success"}],
        {"c1": "author_a"},
        {"author_a": (1.0, 1.0)},
        gain=2.0,
        forget=1.0,
        outcome_evidence={"c1": 0.5},
    )
    assert len(pos_updates) == 1
    assert pos_updates[0].positive_evidence == pytest.approx(0.5 * 2.0)
    assert pos_updates[0].obs_delta == 1

    # Negative clamp: old=0.2, new=0.0 (delta=-0.2), oe=-0.5 -> remainder=-0.3, total=0.5
    neg_updates = rollup_reputation(
        [{"chunk_id": "c2", "old_trust": 0.2, "new_trust": 0.0, "reason": "outcome_failure"}],
        {"c2": "author_b"},
        {"author_b": (1.0, 1.0)},
        gain=2.0,
        forget=1.0,
        outcome_evidence={"c2": -0.5},
    )
    assert len(neg_updates) == 1
    assert neg_updates[0].negative_evidence == pytest.approx(0.5 * 2.0)
    assert neg_updates[0].obs_delta == 1


def test_rollup_reputation_folds_fully_clamped_missing_entry() -> None:
    updates = rollup_reputation(
        [],
        {"c1": "author_a"},
        {"author_a": (1.0, 1.0)},
        gain=2.0,
        forget=1.0,
        outcome_evidence={"c1": 0.4},
    )
    assert len(updates) == 1
    assert updates[0].positive_evidence == pytest.approx(0.4 * 2.0)
    assert updates[0].obs_delta == 1


# ---------------------------------------------------------------------------
# 2. SQLite fallback_to_trust_recency uses reputation-blended trust
# ---------------------------------------------------------------------------


def test_sqlite_fallback_uses_reputation_blended_trust(tmp_path) -> None:
    cfg = NCPConfig(values={"retrieval": {"reputation_weight": 0.8}}, project_root=tmp_path)
    store = SQLiteStore(tmp_path / "fallback.db", config=cfg)
    store.write(_chunk("c_low", "alpha beta gamma", written_by="low_rep", base_trust=0.7))
    store.write(_chunk("c_high", "delta epsilon zeta", written_by="high_rep", base_trust=0.7))
    with store._connect() as conn:
        conn.execute(
            "INSERT INTO reputation (identity_id, alpha, beta, obs_count, last_updated) VALUES (?, ?, ?, ?, ?)",
            ("low_rep", 1.0, 20.0, 19, time.time()),
        )
        conn.execute(
            "INSERT INTO reputation (identity_id, alpha, beta, obs_count, last_updated) VALUES (?, ?, ?, ?, ?)",
            ("high_rep", 20.0, 1.0, 19, time.time()),
        )

    results = store.query(
        "nonexistent_token_xyz",
        k=2,
        pipeline_id="pipe_test",
        fallback_to_trust_recency=True,
    )
    assert [c.chunk_id for c in results] == ["c_high", "c_low"]
    assert results[0].relevance > results[1].relevance


# ---------------------------------------------------------------------------
# 3. SQLite consolidate() safety & lineage
# ---------------------------------------------------------------------------


def test_sqlite_consolidate_excludes_expired_chunks(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "consolidate_exp.db")
    store.write(_chunk("c_live", "exact same deployment note", base_trust=0.7))
    store.write(
        _chunk("c_exp", "exact same deployment note", base_trust=0.9),
        allow_duplicate=True,
    )
    with store._connect() as conn:
        conn.execute("UPDATE chunks SET expiry = ? WHERE chunk_id = 'c_exp'", (time.time() - 10.0,))
    report = store.consolidate(pipeline_id="pipe_test", similarity_threshold=0.65)
    assert report.merged == 0
    with store._connect() as conn:
        ids = {r["chunk_id"] for r in conn.execute("SELECT chunk_id FROM chunks").fetchall()}
    assert ids == {"c_live", "c_exp"}


def test_sqlite_consolidate_protects_user_verified_and_registered_skills(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "consolidate_prot.db")
    # user_verified has LOWER trust than tool_result, yet must survive as keeper.
    store.write(_chunk("c_uv", "always run lint before commit", src="user_verified", base_trust=0.5))
    store.write(
        _chunk("c_tr", "always run lint before commit", src="tool_result", base_trust=0.9),
        allow_duplicate=True,
    )
    # Second user_verified duplicate must also never be deleted.
    store.write(
        _chunk("c_uv2", "always run lint before commit", src="user_verified", base_trust=0.4),
        allow_duplicate=True,
    )
    # Registered skill_ref must also survive.
    store.write(
        _chunk(
            "c_skill",
            "always run lint before commit",
            src="skill_ref",
            base_trust=0.45,
            conditions=["registered_by:user", "skill:lint", "hash:abc"],
        ),
        allow_duplicate=True,
    )

    store.consolidate(pipeline_id="pipe_test", similarity_threshold=0.65)
    with store._connect() as conn:
        ids = {r["chunk_id"] for r in conn.execute("SELECT chunk_id FROM chunks").fetchall()}
    assert "c_uv" in ids
    assert "c_uv2" in ids
    assert "c_skill" in ids
    assert "c_tr" not in ids


def test_sqlite_consolidate_unions_supersedes_sums_counts_and_repoints_caused_by(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "consolidate_lineage.db")
    store.write(
        _chunk(
            "c_keep",
            "database timeout retry policy note",
            base_trust=0.9,
            supersedes=json.dumps(["c_old"]),
        )
    )
    store.write(
        _chunk(
            "c_lose",
            "database timeout retry policy note",
            base_trust=0.7,
        ),
        allow_duplicate=True,
    )
    store.write(
        _chunk(
            "c_child",
            "completely unrelated child observation",
            base_trust=0.7,
            caused_by="c_lose",
        )
    )
    with store._connect() as conn:
        conn.execute(
            "UPDATE chunks SET base_trust = 0.9, retrieval_count = 3, dissent_count = 1,"
            " caused_by = 'c_lose' WHERE chunk_id = 'c_keep'"
        )
        conn.execute(
            "UPDATE chunks SET base_trust = 0.7, retrieval_count = 5, dissent_count = 2"
            " WHERE chunk_id = 'c_lose'"
        )

    report = store.consolidate(pipeline_id="pipe_test", similarity_threshold=0.65)
    assert report.merged == 1
    with store._connect() as conn:
        keeper = conn.execute("SELECT * FROM chunks WHERE chunk_id = 'c_keep'").fetchone()
        child = conn.execute("SELECT caused_by FROM chunks WHERE chunk_id = 'c_child'").fetchone()
    assert json.loads(keeper["supersedes"]) == ["c_old", "c_lose"]
    assert int(keeper["retrieval_count"]) == 8
    assert int(keeper["dissent_count"]) == 3
    assert child["caused_by"] == "c_keep"
    assert keeper["caused_by"] is None  # its source was merged away


# ---------------------------------------------------------------------------
# 4. PG & AsyncPG _row_to_chunk dropped columns
# ---------------------------------------------------------------------------


def _sample_pg_row() -> dict:
    return {
        "chunk_id": "pg_1",
        "layer": "semantic",
        "content": "hello",
        "src": "tool_result",
        "written_by": "agent_a",
        "caused_by": None,
        "conscious_hash": None,
        "evidence_id": None,
        "generation": 1,
        "base_trust": 0.8,
        "written_at_drift": 0.1,
        "result_confidence": None,
        "result_attempts": None,
        "conditions": json.dumps(["registered_by:user", "skill:foo"]),
        "valid_while": None,
        "expiry": None,
        "owner": None,
        "chunk_type": "prose",
        "pipeline_id": "pipe_pg",
        "scope": "pipeline",
        "zone": "working",
        "schema_version": 1,
        "supersedes": None,
        "source_refs": "[]",
        "meta": "{}",
        "created_at": 1700000000.0,
        "retrieval_count": 7,
        "last_retrieved_at": 1700000123.5,
        "dissent_count": 2,
        "verified": True,
        "embedding": "[0.25, 0.75]",
        "valid_from": None,
        "valid_to": None,
        "superseded_by": None,
    }


def test_pgvector_row_to_chunk_populates_retrieval_and_embedding() -> None:
    from ncp.stores.pgvector import PgvectorStore

    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_cur.fetchall.return_value = []
    mock_cur.description = None
    mock_conn.cursor.return_value = mock_cur
    store = PgvectorStore("postgresql://localhost/test", connect_factory=lambda _dsn: mock_conn)

    chunk = store._row_to_chunk(_sample_pg_row())
    assert chunk.retrieval_count == 7
    assert chunk.last_retrieved_at == pytest.approx(1700000123.5)
    assert chunk.embedding == pytest.approx([0.25, 0.75])
    assert chunk.conditions == ["registered_by:user", "skill:foo"]


def test_async_pgvector_row_to_chunk_decodes_conditions_retrieval_and_embedding() -> None:
    pytest.importorskip("psycopg", reason="psycopg extra not installed")
    pytest.importorskip("psycopg_pool", reason="psycopg_pool extra not installed")
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    pool = MagicMock()
    with patch("psycopg_pool.AsyncConnectionPool", return_value=pool):
        store = AsyncPgvectorStore("postgresql://localhost/test")

    chunk = store._row_to_chunk(_sample_pg_row())
    assert chunk.conditions == ["registered_by:user", "skill:foo"]
    assert chunk.retrieval_count == 7
    assert chunk.last_retrieved_at == pytest.approx(1700000123.5)
    assert chunk.embedding == pytest.approx([0.25, 0.75])


# ---------------------------------------------------------------------------
# 5. PG & AsyncPG vector search: set_config, bi-temporal pushdown, hybrid
# ---------------------------------------------------------------------------


def test_pgvector_query_vector_uses_set_config_and_bitemporal_pushdown_and_policy() -> None:
    from ncp.stores.pgvector import PgvectorStore

    emb = [0.0] * 1536
    emb[0] = 1.0
    now = time.time()
    row_low_trust = {
        **_sample_pg_row(),
        "chunk_id": "low_trust",
        "base_trust": 0.1,
        "generation": 4,
        "created_at": now - 86400.0,
        "vec_distance": 0.05,
        "embedding": None,
    }
    row_high_trust = {
        **_sample_pg_row(),
        "chunk_id": "high_trust",
        "base_trust": 0.95,
        "generation": 0,
        "created_at": now,
        "vec_distance": 0.06,
        "embedding": None,
    }

    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_cur.fetchall.return_value = [row_low_trust, row_high_trust]
    mock_cur.description = None
    mock_conn.cursor.return_value = mock_cur

    store = PgvectorStore(
        "postgresql://localhost/test",
        connect_factory=lambda _dsn: mock_conn,
        ivfflat_probes=12,
    )
    mock_cur.execute.reset_mock()

    results = store.query("test", k=2, retrieval_mode="vector", embedding=emb)
    probes_sql, probes_params = mock_cur.execute.call_args_list[0][0]
    assert "set_config('ivfflat.probes'" in probes_sql
    assert probes_params == ("12",)

    select_sql = mock_cur.execute.call_args_list[1][0][0]
    assert "superseded_by IS NULL" in select_sql
    assert "valid_to IS NULL OR valid_to > %s" in select_sql
    assert select_sql.index("superseded_by IS NULL") < select_sql.index("ORDER BY")

    assert [c.chunk_id for c in results] == ["high_trust", "low_trust"]


def test_pgvector_hybrid_keeps_pure_vector_match() -> None:
    from ncp.stores.pgvector import PgvectorStore

    emb = [0.0] * 1536
    emb[0] = 1.0
    row = {
        **_sample_pg_row(),
        "chunk_id": "vec_only",
        "content": "completely disjoint words",
        "created_at": time.time(),
        "embedding": emb,
    }
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_cur.fetchall.return_value = [row]
    mock_cur.description = None
    mock_conn.cursor.return_value = mock_cur

    store = PgvectorStore("postgresql://localhost/test", connect_factory=lambda _dsn: mock_conn)
    results = store.query("unrelatedquerytoken", k=2, retrieval_mode="hybrid", embedding=emb)
    assert [c.chunk_id for c in results] == ["vec_only"]


@pytest.mark.anyio
async def test_async_pgvector_query_parity_policy_fallback_reranker_and_vector_only() -> None:
    pytest.importorskip("psycopg", reason="psycopg extra not installed")
    pytest.importorskip("psycopg_pool", reason="psycopg_pool extra not installed")
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    emb = [0.0] * 1536
    emb[0] = 1.0
    row = {
        **_sample_pg_row(),
        "chunk_id": "async_vec_only",
        "content": "completely disjoint words",
        "created_at": time.time(),
        "embedding": emb,
    }

    def _make_pool(rows: list[dict]):
        pool = MagicMock()
        cur = MagicMock()
        cur.fetchall = AsyncMock(return_value=rows)
        cur.fetchone = AsyncMock(return_value=None)
        cur.execute = AsyncMock()
        cur.description = None
        cur.__aenter__ = AsyncMock(return_value=cur)
        cur.__aexit__ = AsyncMock(return_value=False)
        conn = MagicMock()
        conn.cursor = MagicMock(return_value=cur)
        conn.commit = AsyncMock()
        conn.rollback = AsyncMock()
        conn.__aenter__ = AsyncMock(return_value=conn)
        conn.__aexit__ = AsyncMock(return_value=False)
        pool.open = AsyncMock()
        pool.close = AsyncMock()
        pool.connection.return_value.__aenter__ = AsyncMock(return_value=conn)
        pool.connection.return_value.__aexit__ = AsyncMock(return_value=False)
        pool._cur = cur
        return pool

    custom_policy = RetrievalPolicy(generation_penalty_base=0.5)
    pool = _make_pool([row])
    with patch("psycopg_pool.AsyncConnectionPool", return_value=pool):
        store = AsyncPgvectorStore("postgresql://localhost/test", retrieval_policy=custom_policy)
    assert store.retrieval_policy is custom_policy

    # Pure vector match retained in hybrid mode
    results = await store.async_query("unrelatedquerytoken", k=2, retrieval_mode="hybrid", embedding=emb)
    assert [c.chunk_id for c in results] == ["async_vec_only"]

    # Fallback works when no lexical match and no embedding
    row_no_emb = {**row, "chunk_id": "fb_only", "embedding": None}
    pool_fb = _make_pool([row_no_emb])
    with patch("psycopg_pool.AsyncConnectionPool", return_value=pool_fb):
        store_fb = AsyncPgvectorStore("postgresql://localhost/test", retrieval_policy=custom_policy)
    store_fb.reranker = MagicMock()
    store_fb.reranker.enabled = True
    store_fb.reranker.rerank = MagicMock(side_effect=lambda _q, cands: cands)

    fb_results = await store_fb.async_query(
        "unrelatedquerytoken",
        k=2,
        retrieval_mode="hybrid",
        fallback_to_trust_recency=True,
    )
    assert [c.chunk_id for c in fb_results] == ["fb_only"]
    store_fb.reranker.rerank.assert_called_once()


# ---------------------------------------------------------------------------
# 6. RedisCoordination.claim_fetch_slot race fix
# ---------------------------------------------------------------------------


def test_redis_claim_fetch_slot_does_not_overwrite_fetch_count_and_formats_limit() -> None:
    client = MagicMock()
    client.hincrby.side_effect = [1, 6, 5]
    client.hgetall.return_value = {"pipeline_id": "pipe_1"}
    coord = RedisCoordination("redis://localhost:6379/0", client_factory=lambda _url: client)

    count, pipe = coord.claim_fetch_slot("sess_1", pipeline_id="pipe_1", max_fetches=5, ttl_seconds=120)
    assert (count, pipe) == (1, "pipe_1")
    for call in client.hset.call_args_list:
        mapping = call.kwargs.get("mapping", {})
        assert "fetch_count" not in mapping
    client.expire.assert_called_once_with(coord._fetch_key("sess_1"), 120)

    with pytest.raises(ValueError, match="max 5 per session"):
        coord.claim_fetch_slot("sess_1", pipeline_id="pipe_1", max_fetches=5)


# ---------------------------------------------------------------------------
# 7. Migration 022 & PGVECTOR_SCHEMA_TEMPLATE DOUBLE PRECISION
# ---------------------------------------------------------------------------


def test_migration_022_and_schema_template_use_double_precision() -> None:
    from ncp.stores.pgvector import PGVECTOR_SCHEMA_TEMPLATE

    runner = MigrationRunner(MagicMock(), schema="ncp", prefix="ncp_")
    files = {f.version: f for f in runner._discover()}
    assert 22 in files
    assert files[22].name == "022_outcomes_double_precision"
    up, down = MigrationRunner.parse_sections(files[22].path.read_text())
    assert "ALTER COLUMN weight TYPE DOUBLE PRECISION" in up
    assert "ALTER COLUMN created_at TYPE DOUBLE PRECISION" in up
    assert "ALTER COLUMN weight TYPE REAL" in down
    assert "ALTER COLUMN created_at TYPE REAL" in down
    sub = runner._sub(up) + runner._sub(down)
    assert "{schema}" not in sub and "{prefix}" not in sub

    assert "weight DOUBLE PRECISION NOT NULL DEFAULT 1.0" in PGVECTOR_SCHEMA_TEMPLATE
    assert "created_at DOUBLE PRECISION NOT NULL" in PGVECTOR_SCHEMA_TEMPLATE
