"""Regression and parity tests for store locking, whisper gating, calibration
partial steps, AsyncPgvectorStore parity, BaseStore contract, and migration 021.
"""

from __future__ import annotations

import asyncio
import sqlite3
import time
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import anyio
import pytest

from ncp.config import NCPConfig
from ncp.stores.base import BaseStore, NCPStoreUnavailableError
from ncp.stores.calibration import apply_outcome_step_aliases, compute_outcome_evidence, scope_outcome_steps
from ncp.stores.improvement_common import make_problem_id, new_attempt_id
from ncp.stores.migrations import MigrationError, MigrationRunner
from ncp.stores.redis import RedisStore
from ncp.stores.sqlite import SQLiteStore
from ncp.types import ImprovementAttempt, ImprovementProblem, OutcomeRecord, SubconsciousChunk, Whisper


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_sync_pg_store(*, coordination=None, config=None):
    from ncp.stores.pgvector import PgvectorStore

    conn = MagicMock()
    cursor = MagicMock()
    cursor.description = []
    cursor.fetchall.return_value = []
    cursor.fetchone.return_value = None
    cursor.rowcount = 1
    conn.cursor.return_value = cursor

    store = PgvectorStore(
        "postgresql://localhost/test",
        schema="ncp_test",
        table_prefix="t_",
        connect_factory=lambda _dsn: conn,
        coordination=coordination,
        config=config,
    )
    conn.reset_mock()
    cursor.reset_mock()
    return store, conn, cursor


def _make_async_pg_store(*, coordination=None, config=None):
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    pool = MagicMock()
    cursor = MagicMock()
    cursor.fetchall = AsyncMock(return_value=[])
    cursor.fetchone = AsyncMock(return_value=None)
    cursor.execute = AsyncMock()
    cursor.description = []
    cursor.rowcount = 1
    cursor.__aenter__ = AsyncMock(return_value=cursor)
    cursor.__aexit__ = AsyncMock(return_value=False)

    conn = MagicMock()
    conn.cursor = MagicMock(return_value=cursor)
    conn.commit = AsyncMock()
    conn.rollback = AsyncMock()
    conn.__aenter__ = AsyncMock(return_value=conn)
    conn.__aexit__ = AsyncMock(return_value=False)

    pool.open = AsyncMock()
    pool.close = AsyncMock()
    pool.connection = MagicMock()
    pool.connection.return_value.__aenter__ = AsyncMock(return_value=conn)
    pool.connection.return_value.__aexit__ = AsyncMock(return_value=False)

    with patch("psycopg_pool.AsyncConnectionPool", return_value=pool):
        store = AsyncPgvectorStore(
            "postgresql://localhost/test",
            schema="ncp_test",
            table_prefix="t_",
            coordination=coordination,
            config=config,
        )
    return store, pool, conn, cursor


def _chunk_row(chunk_id: str, *, content: str = "alpha beta", base_trust: float = 0.7, **extra) -> dict:
    row = {
        "chunk_id": chunk_id,
        "layer": "semantic",
        "content": content,
        "src": "tool_result",
        "written_by": "agent_a",
        "generation": 0,
        "base_trust": base_trust,
        "pipeline_id": "p1",
        "zone": "working",
        "scope": "pipeline",
        "chunk_type": "prose",
        "schema_version": 1,
        "supersedes": None,
        "created_at": time.time() - 60,
        "retrieval_count": 0,
        "caused_by": None,
        "conscious_hash": None,
        "evidence_id": None,
        "result_confidence": None,
        "result_attempts": None,
        "valid_while": None,
        "expiry": None,
        "owner": None,
        "written_at_drift": 0.0,
        "embedding": None,
        "dissent_count": 0,
        "verified": False,
        "valid_from": None,
        "valid_to": None,
        "superseded_by": None,
        "version": 1,
        "source_refs": [],
        "conditions": [],
        "meta": {},
    }
    row.update(extra)
    return row


def _whisper(wid: str, *, from_agent: str = "alice", task_id: str | None = None, wtype: str = "nudge") -> Whisper:
    payload = '{"alert_code":"TEST","description":"msg"}' if wtype == "alert" else "msg"
    return Whisper(
        whisper_id=wid,
        from_agent=from_agent,
        target="bob",
        whisper_type=wtype,  # type: ignore[arg-type]
        payload=payload,
        confidence=0.9,
        pipeline_id="p1",
        task_id=task_id,
    )


# ---------------------------------------------------------------------------
# 1. get_chunks_by_ids / async_get_chunks_by_ids
# ---------------------------------------------------------------------------


def test_pgvector_get_chunks_by_ids_empty_and_filters() -> None:
    store, conn, cur = _make_sync_pg_store()
    assert store.get_chunks_by_ids([]) == []
    conn.cursor.assert_not_called()

    row_live = _chunk_row("c1")
    row_superseded = _chunk_row("c2", superseded_by="c3", valid_to=time.time() - 10)
    cur.fetchall.return_value = [row_live, row_superseded]
    cur.description = [(k,) for k in row_live]

    got = store.get_chunks_by_ids(["c1", "c2", "c1"])
    assert [c.chunk_id for c in got] == ["c1"]
    sql = cur.execute.call_args[0][0]
    assert "tombstones" in sql
    assert "expiry IS NULL OR expiry > %s" in sql


@pytest.mark.anyio
async def test_async_pgvector_get_chunks_by_ids_empty_and_filters() -> None:
    store, _pool, conn, cur = _make_async_pg_store()
    assert await store.async_get_chunks_by_ids([]) == []
    conn.cursor.assert_not_called()

    row_live = _chunk_row("c1")
    row_superseded = _chunk_row("c2", superseded_by="c3", valid_to=time.time() - 10)
    cur.fetchall = AsyncMock(return_value=[row_live, row_superseded])
    cur.description = [(k,) for k in row_live]

    got = await store.async_get_chunks_by_ids(["c1", "c2", "c1"])
    assert [c.chunk_id for c in got] == ["c1"]


# ---------------------------------------------------------------------------
# 2. whisper_pending checks Redis when coordination configured
# ---------------------------------------------------------------------------


def test_pgvector_whisper_pending_uses_redis_when_configured() -> None:
    coord = MagicMock()
    coord.get_whisper.side_effect = lambda wid: _whisper(wid) if wid == "w_live" else None
    store, conn, _cur = _make_sync_pg_store(coordination=coord)

    assert store.whisper_pending("w_live") is True
    assert store.whisper_pending("w_gone") is False
    conn.cursor.assert_not_called()


def test_pgvector_whisper_pending_falls_back_to_postgres_without_redis() -> None:
    store, _conn, cur = _make_sync_pg_store(coordination=None)
    cur.fetchone.return_value = (1,)
    cur.description = [("?column?",)]
    assert store.whisper_pending("w_pg") is True
    assert "whispers" in cur.execute.call_args[0][0]


# ---------------------------------------------------------------------------
# 3. drain_whispers reputation gating preserves rejected whispers
# ---------------------------------------------------------------------------


def test_pgvector_drain_whispers_gating_peeks_and_only_acks_accepted() -> None:
    low = _whisper("w_low", from_agent="bad")
    high = _whisper("w_high", from_agent="good")
    coord = MagicMock()
    coord.peek_whispers.return_value = [low, high]
    coord.acknowledge_whispers.return_value = 1

    cfg = NCPConfig(values={"whispers": {"min_author_reputation": 0.7}}, project_root=Path("."))
    store, _conn, cur = _make_sync_pg_store(coordination=coord, config=cfg)
    cur.fetchall.return_value = [
        ("bad", 1.0, 99.0),
        ("good", 95.0, 5.0),
    ]
    cur.description = [("identity_id",), ("alpha",), ("beta",)]

    got = store.drain_whispers(agent_id="bob", pipeline_id="p1", max_items=3)
    assert [w.whisper_id for w in got] == ["w_high"]
    coord.drain_whispers.assert_not_called()
    coord.acknowledge_whispers.assert_called_once_with(["w_high"], agent_id="bob")


@pytest.mark.anyio
async def test_async_pgvector_drain_whispers_gating_peeks_and_only_acks_accepted() -> None:
    low = _whisper("w_low", from_agent="bad")
    high = _whisper("w_high", from_agent="good")
    coord = MagicMock()
    coord.peek_whispers = AsyncMock(return_value=[low, high])
    coord.acknowledge_whispers = AsyncMock(return_value=1)
    coord.drain_whispers = AsyncMock(return_value=[])

    cfg = NCPConfig(values={"whispers": {"min_author_reputation": 0.7}}, project_root=Path("."))
    store, _pool, _conn, cur = _make_async_pg_store(coordination=coord, config=cfg)
    cur.fetchall = AsyncMock(return_value=[("bad", 1.0, 99.0), ("good", 95.0, 5.0)])
    cur.description = [("identity_id",), ("alpha",), ("beta",)]

    got = await store.async_drain_whispers(agent_id="bob", pipeline_id="p1", max_items=3)
    assert [w.whisper_id for w in got] == ["w_high"]
    coord.drain_whispers.assert_not_awaited()
    coord.acknowledge_whispers.assert_awaited_once_with(["w_high"], agent_id="bob")


# ---------------------------------------------------------------------------
# 4. AsyncRedisCoordination parity
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_async_redis_peek_filters_and_public_acknowledge() -> None:
    from ncp.stores.redis_coordination import AsyncRedisCoordination

    w1 = _whisper("w1", task_id="t1", wtype="nudge")
    w2 = _whisper("w2", task_id="t2", wtype="alert")
    w3 = _whisper("w3", task_id="t1", wtype="alert")
    by_id = {"w1": w1, "w2": w2, "w3": w3}

    fake_client = MagicMock()
    fake_client.zrange = AsyncMock(side_effect=lambda key, *_: ["w1", "w2", "w3"] if key.endswith(":bob") else [])
    fake_client.hgetall = AsyncMock(return_value={})
    fake_client.zrem = AsyncMock()
    fake_client.delete = AsyncMock(return_value=1)

    coord = AsyncRedisCoordination("redis://localhost", client_factory=lambda *_: fake_client)
    coord._aclient_or_raise = AsyncMock(return_value=fake_client)  # type: ignore[method-assign]
    coord._async_load_whisper = AsyncMock(side_effect=lambda _c, wid: by_id.get(wid))  # type: ignore[method-assign]

    by_task = await coord.peek_whispers(agent_id="bob", pipeline_id="p1", task_ids=["t1"])
    assert {w.whisper_id for w in by_task} == {"w1", "w3"}

    by_type = await coord.peek_whispers(agent_id="bob", pipeline_id="p1", whisper_types=["alert"])
    assert {w.whisper_id for w in by_type} == {"w2", "w3"}

    by_both = await coord.peek_whispers(
        agent_id="bob", pipeline_id="p1", task_ids=["t1"], whisper_types=["alert"]
    )
    assert [w.whisper_id for w in by_both] == ["w3"]
    assert await coord.peek_whispers(agent_id="bob", pipeline_id="p1", task_ids=[]) == []

    # Public acknowledge_whispers accepts Sequence[str] (tuple); legacy alias delegates.
    assert await coord.acknowledge_whispers(("w1",), agent_id="bob") == 1
    assert await coord._async_acknowledge_whispers(("w2",), agent_id="bob") == 1


# ---------------------------------------------------------------------------
# 5. Concurrency & locking
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_async_pgvector_open_serializes_and_hides_failed_pool() -> None:
    store, pool, _conn, cur = _make_async_pg_store()

    open_calls = 0

    async def slow_open() -> None:
        nonlocal open_calls
        open_calls += 1
        await asyncio.sleep(0.02)

    pool.open = AsyncMock(side_effect=slow_open)
    async with anyio.create_task_group() as tg:
        tg.start_soon(store.open)
        tg.start_soon(store.open)
    assert open_calls == 1
    assert store._apool is pool

    # Failure during _ainit_db must close pool and leave _apool as None.
    store2, pool2, _conn2, cur2 = _make_async_pg_store()
    cur2.execute = AsyncMock(side_effect=RuntimeError("ddl boom"))
    with pytest.raises(RuntimeError, match="ddl boom"):
        await store2.open()
    assert store2._apool is None
    pool2.close.assert_awaited_once()


def test_pgvector_consolidate_holds_advisory_xact_lock_single_tx() -> None:
    store, conn, cur = _make_sync_pg_store()
    cur.fetchall.return_value = []
    store.consolidate(pipeline_id="p1", dry_run=False)
    executed = [call[0][0] for call in cur.execute.call_args_list]
    assert any("pg_advisory_xact_lock" in sql for sql in executed)
    # Only the context manager's final commit, never mid-loop commits.
    assert conn.commit.call_count == 1


@pytest.mark.anyio
async def test_async_pgvector_consolidate_holds_advisory_xact_lock() -> None:
    store, _pool, conn, cur = _make_async_pg_store()
    await store.open()
    conn.commit.reset_mock()
    cur.execute.reset_mock()
    cur.fetchall = AsyncMock(return_value=[])
    await store.async_consolidate(pipeline_id="p1", dry_run=False)
    executed = [call[0][0] for call in cur.execute.call_args_list]
    assert any("pg_advisory_xact_lock" in sql for sql in executed)
    assert conn.commit.await_count == 1


def test_migration_runner_locks_before_reading_state(tmp_path: Path) -> None:
    (tmp_path / "001_a.sql").write_text("-- UP\nCREATE TABLE a ();\n-- DOWN\nDROP TABLE a;")
    order: list[str] = []
    conn = MagicMock()
    cur = MagicMock()
    conn.cursor.return_value = cur

    def exec_spy(sql, params=None):
        order.append(str(sql))

    cur.execute.side_effect = exec_spy
    cur.fetchone.return_value = (True,)
    cur.fetchall.return_value = []

    runner = MigrationRunner(conn, schema="ncp", prefix="ncp_", migrations_dir=tmp_path)
    runner.apply_all()
    lock_idx = next(i for i, s in enumerate(order) if "pg_try_advisory_lock" in s)
    select_idx = next(i for i, s in enumerate(order) if "SELECT version" in s)
    assert lock_idx < select_idx

    order.clear()
    with pytest.raises(MigrationError, match="not applied"):
        runner.rollback(1)
    lock_idx = next(i for i, s in enumerate(order) if "pg_try_advisory_lock" in s)
    select_idx = next(i for i, s in enumerate(order) if "SELECT version" in s)
    assert lock_idx < select_idx


def test_manual_calibrate_checks_rowcount_on_all_stores(tmp_path: Path) -> None:
    # SQLiteStore
    sql_store = SQLiteStore(tmp_path / "ncp.db")
    sql_store.write(SubconsciousChunk(
        chunk_id="c1", layer="semantic", content="manual target", src="tool_result",
        pipeline_id="p1", written_by="a", base_trust=0.5,
    ))
    rep = sql_store.calibrate(chunk_id="c1", trust=0.8)
    assert rep.adjusted == 1 and rep.skipped == 0

    # PgvectorStore with rowcount == 0
    pg_store, _conn, cur = _make_sync_pg_store()
    cur.fetchone.return_value = ("c1", 0.5, "tool_result")
    cur.description = [("chunk_id",), ("base_trust",), ("src",)]
    cur.rowcount = 0
    pg_rep = pg_store.calibrate(chunk_id="c1", trust=0.8)
    assert pg_rep.adjusted == 0 and pg_rep.skipped == 1


@pytest.mark.anyio
async def test_async_manual_calibrate_checks_rowcount() -> None:
    store, _pool, _conn, cur = _make_async_pg_store()
    row = _chunk_row("c1", base_trust=0.5)
    cur.fetchone = AsyncMock(return_value=row)
    cur.description = [(k,) for k in row]
    cur.rowcount = 0
    rep = await store.async_calibrate(chunk_id="c1", trust=0.8)
    assert rep.adjusted == 0 and rep.skipped == 1


# ---------------------------------------------------------------------------
# 6. Auto-calibration partial step & pipeline scoping
# ---------------------------------------------------------------------------


def test_partial_step_does_not_consume_or_double_apply_and_manual_finishes(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    store.write(SubconsciousChunk(
        chunk_id="c1", layer="semantic", content="partial step target", src="tool_result",
        pipeline_id="p1", written_by="author", base_trust=0.5,
    ))
    store.record_outcome(OutcomeRecord(
        outcome_id="o1", chunk_ids=["c1"], success=True, weight=0.4, pipeline_id="p1",
    ))

    def _state():
        with store._connect() as c:
            trust = float(c.execute("SELECT base_trust FROM chunks WHERE chunk_id='c1'").fetchone()[0])
            consumed = int(c.execute("SELECT consumed FROM outcomes WHERE outcome_id='o1'").fetchone()[0])
            step = c.execute(
                "SELECT applied_step FROM outcome_applications WHERE outcome_id='o1' AND chunk_id='c1'"
            ).fetchone()
            return trust, consumed, (None if step is None else float(step[0]))

    # First partial pass (0.1 * 0.4 = +0.04)
    store.calibrate(pipeline_id="p1", feedback_mode=True, outcome_step=0.1)
    assert _state() == (pytest.approx(0.54), 0, pytest.approx(0.1))

    # Repeated partial pass at same step must NOT double-apply
    store.calibrate(pipeline_id="p1", feedback_mode=True, outcome_step=0.1)
    assert _state() == (pytest.approx(0.54), 0, pytest.approx(0.1))

    # Higher partial step (0.25) applies remaining 0.15 * 0.4 = +0.06
    store.calibrate(pipeline_id="p1", feedback_mode=True, outcome_step=0.25)
    assert _state() == (pytest.approx(0.60), 0, pytest.approx(0.25))

    # Full manual pass (1.0) applies remaining 0.75 * 0.4 = +0.30 and consumes
    store.calibrate(pipeline_id="p1", feedback_mode=True, outcome_step=1.0)
    assert _state() == (pytest.approx(0.90), 1, pytest.approx(1.0))

    # Second full pass is idempotent
    store.calibrate(pipeline_id="p1", feedback_mode=True, outcome_step=1.0)
    assert _state() == (pytest.approx(0.90), 1, pytest.approx(1.0))


def test_outcome_and_calibratable_helpers_filter_by_pipeline(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    store.write(SubconsciousChunk(
        chunk_id="ca", layer="semantic", content="pipe A", src="tool_result",
        pipeline_id="A", written_by="a", base_trust=0.5,
    ))
    store.write(SubconsciousChunk(
        chunk_id="cb", layer="semantic", content="pipe B", src="tool_result",
        pipeline_id="B", written_by="b", base_trust=0.5,
    ))
    store.record_outcome(OutcomeRecord(outcome_id="oa", chunk_ids=["ca"], success=True, pipeline_id="A"))
    store.record_outcome(OutcomeRecord(outcome_id="ob", chunk_ids=["cb"], success=True, pipeline_id="B"))
    store.record_outcome(OutcomeRecord(outcome_id="on", chunk_ids=["ca"], success=True, pipeline_id=None))

    with store._connect() as conn:
        ids_a = {o.outcome_id for o in store._load_unconsumed_outcomes(conn, pipeline_id="A")}
        assert ids_a == {"oa", "on"}
        cal_a = store._calibratable_chunk_ids(conn, ["ca", "cb"], pipeline_id="A")
        assert cal_a == {"ca"}


def test_step_alias_and_scope_helpers() -> None:
    out = OutcomeRecord(outcome_id="o1", chunk_ids=["loser_a", "loser_b"], success=True, weight=1.0)
    eff, eff_steps, audit = apply_outcome_step_aliases(
        [out],
        {"loser_a": "keeper", "loser_b": "keeper"},
        {("o1", "loser_a"): 0.1, ("o1", "loser_b"): 0.3},
    )
    assert eff[0].chunk_ids == ["keeper"]
    assert eff_steps[("o1", "keeper")] == pytest.approx(0.3)
    assert len(audit) == 2

    scoped, deltas, entries = scope_outcome_steps(eff, {"keeper"}, eff_steps, outcome_step=1.0)
    assert deltas == {("o1", "keeper"): pytest.approx(0.7)}
    assert entries == [("o1", "keeper", pytest.approx(1.0))]
    assert compute_outcome_evidence(scoped, pair_steps=deltas) == {"keeper": pytest.approx(0.7)}


# ---------------------------------------------------------------------------
# 7. AsyncPgvectorStore improvement records CRUD
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_async_pgvector_improvement_records_crud() -> None:
    store, _pool, _conn, cur = _make_async_pg_store()
    prob = ImprovementProblem(
        problem_id=make_problem_id(pipeline_id="p1", scope="proc/x", name="Slow"),
        pipeline_id="p1", scope="proc/x", name="Slow", opened_at=100.0,
    )
    prob_row = {
        "problem_id": prob.problem_id, "pipeline_id": "p1", "scope": "proc/x",
        "name": "Slow", "opened_at": 100.0, "alias_of": None,
    }
    cur.fetchall = AsyncMock(return_value=[prob_row])
    cur.description = [(k,) for k in prob_row]

    got_p = await store.async_upsert_improvement_problem(prob)
    assert got_p.problem_id == prob.problem_id
    assert (await store.async_get_improvement_problem(prob.problem_id)) is not None
    assert len(await store.async_list_improvement_problems(pipeline_id="p1")) == 1

    att = ImprovementAttempt(
        attempt_id=new_attempt_id(), problem_id=prob.problem_id,
        kind="repair", what="fix", created_at=101.0,
    )
    recorded = await store.async_record_improvement_attempt(att)
    assert recorded.problem_id == prob.problem_id

    att_row = {
        "attempt_id": att.attempt_id, "problem_id": prob.problem_id, "kind": "repair",
        "status": "applied", "accepted": 1, "what": "fix", "rationale": None,
        "files": [], "candidate_chunk_id": None, "predicted": ["t1"], "fixed": ["t1"],
        "missed": [], "passed": 1.0, "total": 1.0, "mean_output_tokens": None,
        "anchor_rate": None, "anchor_output_tokens": None, "model": None,
        "benchmark": None, "note": None, "created_at": 101.0, "resolved_at": None,
    }
    cur.fetchall = AsyncMock(return_value=[att_row])
    cur.description = [(k,) for k in att_row]
    updated = await store.async_update_improvement_attempt(att.attempt_id, status="applied", accepted=True)
    assert updated.status == "applied" and updated.accepted is True
    listed = await store.async_list_improvement_attempts(candidate_chunk_id="c1")
    assert [a.attempt_id for a in listed] == [att.attempt_id]
    with pytest.raises(ValueError):
        await store.async_update_improvement_attempt(att.attempt_id, status="bogus")

    # Cross-pipeline merge rejected
    other_row = dict(prob_row, problem_id="prob_other", pipeline_id="p2")
    cur.fetchall = AsyncMock(side_effect=[[prob_row], [other_row]])
    cur.description = [(k,) for k in prob_row]
    with pytest.raises(ValueError, match="across pipelines"):
        await store.async_merge_improvement_problems(src_problem_id=prob.problem_id, dst_problem_id="prob_other")


# ---------------------------------------------------------------------------
# 8. BaseStore contract, exception narrowing, fallback, SQLite user_version
# ---------------------------------------------------------------------------


def test_base_store_declares_optional_methods() -> None:
    for name in (
        "status_detail",
        "cost_summary",
        "register_identity",
        "list_identities",
        "revoke_identity",
        "list_reputation",
        "async_get_chunks_by_ids",
    ):
        assert hasattr(BaseStore, name), f"BaseStore missing {name}"


@pytest.mark.parametrize("exc_cls", [KeyError, RuntimeError, AttributeError, LookupError, TypeError, ValueError, AssertionError])
def test_pgvector_connect_does_not_swallow_programming_errors(exc_cls: type[BaseException]) -> None:
    store, _conn, _cur = _make_sync_pg_store()
    with pytest.raises(exc_cls):
        with store._connect():
            raise exc_cls("boom")


def test_pgvector_connect_still_wraps_operational_errors() -> None:
    store, _conn, _cur = _make_sync_pg_store()
    with pytest.raises(NCPStoreUnavailableError):
        with store._connect():
            raise OSError("connection dropped")


def test_pgvector_query_fallback_to_trust_recency() -> None:
    store, _conn, cur = _make_sync_pg_store()
    row = _chunk_row("c_fb", content="completely unrelated tokens", base_trust=0.9)
    cur.fetchall.return_value = [row]
    cur.description = [(k,) for k in row]

    assert store.query("nonmatchingxyz", fallback_to_trust_recency=False) == []
    assert store.retrieval_fallback_count() == 0

    got = store.query("nonmatchingxyz", fallback_to_trust_recency=True)
    assert [c.chunk_id for c in got] == ["c_fb"]
    assert store.retrieval_fallback_count() == 1


def test_sqlite_init_db_user_version_indexes_and_error_handling(tmp_path: Path) -> None:
    db = tmp_path / "ncp.db"
    store = SQLiteStore(db)
    with store._connect() as conn:
        uv = int(conn.execute("PRAGMA user_version").fetchone()[0])
        indexes = {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'").fetchall()
        }
    assert uv >= 2
    assert "idx_outcomes_consumed" in indexes
    assert "idx_chunks_superseded_by" in indexes

    # Second open skips ALTERs / FTS rebuild completely.
    executed: list[str] = []
    real_connect = SQLiteStore._connect

    from contextlib import contextmanager

    @contextmanager
    def spy_connect(self):
        with real_connect(self) as c:
            class Spy:
                def execute(self, sql, *args):
                    executed.append(str(sql))
                    return c.execute(sql, *args)

                def executescript(self, sql):
                    executed.append(str(sql))
                    return c.executescript(sql)

            yield Spy()

    with patch.object(SQLiteStore, "_connect", spy_connect):
        SQLiteStore(db)
    assert executed[0] == "PRAGMA user_version"
    assert not any("ALTER TABLE" in sql or "chunks_fts" in sql for sql in executed)

    # Non-duplicate ALTER error is NOT swallowed.
    db2 = tmp_path / "bad.db"
    bad_conn = sqlite3.connect(db2)
    bad_conn.execute("CREATE TABLE dummy (id INT)")
    bad_conn.close()
    with patch.object(SQLiteStore, "_init_db") as _:
        s2 = SQLiteStore(db2)
    with patch.object(s2, "_connect") as mock_c:
        fake_conn = MagicMock()
        fake_conn.execute.side_effect = [
            MagicMock(fetchone=lambda: (0,)),
            sqlite3.OperationalError("database or disk is full"),
        ]
        mock_c.return_value.__enter__.return_value = fake_conn
        with pytest.raises(sqlite3.OperationalError, match="disk is full"):
            SQLiteStore._init_db(s2)


# ---------------------------------------------------------------------------
# 9. Migration 021 & RedisStore placeholder
# ---------------------------------------------------------------------------


def test_migration_021_discovered_well_formed_and_matches_template() -> None:
    from ncp.stores.pgvector import PGVECTOR_SCHEMA_TEMPLATE

    runner = MigrationRunner(MagicMock(), schema="ncp", prefix="ncp_")
    files = {f.version: f for f in runner._discover()}
    assert 21 in files
    assert files[21].name == "021_review_indexes_and_schema"
    up, down = MigrationRunner.parse_sections(files[21].path.read_text())
    for fragment in (
        "embedding_cost_log",
        "drift_history",
        "applied_step",
        "cost_source",
        "idx_outcomes_consumed",
        "idx_chunks_superseded_by",
        "idx_whispers_thread",
        "idx_whispers_task",
        "idx_conscious_pipeline_agent",
    ):
        assert fragment in up
        assert fragment in PGVECTOR_SCHEMA_TEMPLATE
    sub = runner._sub(up) + runner._sub(down)
    assert "{schema}" not in sub and "{prefix}" not in sub


def test_redis_store_placeholder_message_drops_stale_version() -> None:
    with pytest.raises(NotImplementedError) as excinfo:
        RedisStore("redis://localhost:6379")
    assert "0.2.0" not in str(excinfo.value)


def test_pgvector_drain_gating_looks_past_many_rejected_whispers() -> None:
    queued = [_whisper(f"w_low{i}", from_agent="bad") for i in range(20)]
    queued.append(_whisper("w_high", from_agent="good"))
    coord = MagicMock()
    coord.peek_whispers.side_effect = lambda **kw: queued[: kw["max_items"]]

    cfg = NCPConfig(values={"whispers": {"min_author_reputation": 0.7}}, project_root=Path("."))
    store, _conn, cur = _make_sync_pg_store(coordination=coord, config=cfg)
    cur.fetchall.return_value = [("bad", 1.0, 99.0), ("good", 95.0, 5.0)]
    cur.description = [("identity_id",), ("alpha",), ("beta",)]

    got = store.drain_whispers(agent_id="bob", pipeline_id="p1", max_items=3)
    assert [w.whisper_id for w in got] == ["w_high"]
