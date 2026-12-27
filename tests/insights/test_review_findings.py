"""Regression tests for PR #86 review findings (A-01 through A-06) and #85 quarantine."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sqlite3

import pytest

from ncp.context_policy import AccessFilter
from ncp.insights.ablation import TrialOutcome
from ncp.insights.consensus import assess_support
from ncp.insights.coverage import Checklist, RequirementSpec, coverage
from ncp.insights.debt import rank_issues
from ncp.insights.models import InsightScope, Observation, PolicyContextError, Selection, Snapshot
from ncp.insights.regret import LaterSolution, TurnSnapshot, missed
from ncp.insights.report import run_report_from_case
from ncp.insights.snapshot import (
    AccessCheckedCache,
    capture_snapshot_async,
    capture_snapshot_sync,
    recheck_access_before_export,
)
from ncp.stores.sqlite import SQLiteStore
from ncp.types import OutcomeRecord, SubconsciousChunk

AS_OF = datetime(2026, 12, 26, 12, 0, 0, tzinfo=timezone.utc)


class _AsyncSQLiteAdapter:
    """Async-only store adapter mimicking AsyncPgvectorStore without sync reads."""

    def __init__(self, backing: SQLiteStore) -> None:
        self._backing = backing

    def get_chunk_records_by_ids(self, ids):  # pragma: no cover - sync forbidden
        raise NotImplementedError("sync driver forbidden in event loop")

    def list_outcomes(self, **kwargs):  # pragma: no cover
        raise NotImplementedError("sync driver forbidden in event loop")

    async def async_graph_data(self, *, pipeline_id=None, limit=500, as_of=None):
        return self._backing.graph_data(pipeline_id=pipeline_id, limit=limit, as_of=as_of)

    async def async_get_chunk_records_by_ids(self, ids):
        return self._backing.get_chunk_records_by_ids(ids)

    async def async_get_chunk_aliases_for(self, ids):
        return self._backing.get_chunk_aliases_for(ids)

    async def async_get_chunk_edges(self, chunk_ids, **kwargs):
        return self._backing.get_chunk_edges(chunk_ids, **kwargs)

    async def async_list_outcomes(self, **kwargs):
        return self._backing.list_outcomes(**kwargs)

    async def async_list_tasks(self, **kwargs):
        return self._backing.list_tasks(**kwargs)


# ── A-01: Outcomes cross the snapshot access boundary ─────────────────────────


@pytest.mark.asyncio
async def test_a01_outcomes_access_isolation_sync_and_async(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "a01.db")
    assert store.write(
        SubconsciousChunk(
            chunk_id="c_p1",
            layer="semantic",
            content="Pipeline 1 fact",
            src="tool_result",
            base_trust=0.9,
            verified=True,
            pipeline_id="p1",
        )
    )
    assert store.write(
        SubconsciousChunk(
            chunk_id="c_p2",
            layer="semantic",
            content="Pipeline 2 secret fact",
            src="tool_result",
            base_trust=0.9,
            verified=True,
            pipeline_id="p2",
        )
    )

    store.record_outcome(
        OutcomeRecord(outcome_id="o_p1_only", turn_id="t_p1", chunk_ids=["c_p1"], success=True)
    )
    store.record_outcome(
        OutcomeRecord(outcome_id="o_foreign", turn_id="t_p2", chunk_ids=["c_p2"], success=False)
    )
    store.record_outcome(
        OutcomeRecord(
            outcome_id="o_mixed", turn_id="t_mix", chunk_ids=["c_p1", "c_p2"], success=False
        )
    )
    store.record_outcome(
        OutcomeRecord(outcome_id="o_unscoped", turn_id="t_none", chunk_ids=[], success=False)
    )

    af = AccessFilter(pipelines=frozenset({"p1"}))
    snap_sync = capture_snapshot_sync(
        store,
        scope_id="p1",
        policy_revision="pol-1",
        as_of=AS_OF,
        access_filter=af,
        visible_pipelines=("p1",),
        pipeline_id="p1",
    )
    assert [o.outcome_id for o in snap_sync.outcomes] == ["o_p1_only"]

    snap_async = await capture_snapshot_async(
        _AsyncSQLiteAdapter(store),
        scope_id="p1",
        policy_revision="pol-1",
        as_of=AS_OF,
        access_filter=af,
        visible_pipelines=("p1",),
        pipeline_id="p1",
    )
    assert [o.outcome_id for o in snap_async.outcomes] == ["o_p1_only"]

    if os.environ.get("NCP_RUN_PGVECTOR_INTEGRATION") == "1":
        from ncp.stores.pgvector import PgvectorStore
        from ncp.stores.pgvector_async import AsyncPgvectorStore

        dsn = os.environ["NCP_PGVECTOR_DSN"]
        pg_sync = PgvectorStore(dsn=dsn, table_prefix="insights_a01_")
        pg_sync.write(
            SubconsciousChunk(
                chunk_id="c_p1",
                layer="semantic",
                content="Pipeline 1 fact",
                src="tool_result",
                base_trust=0.9,
                verified=True,
                pipeline_id="p1",
            )
        )
        pg_sync.write(
            SubconsciousChunk(
                chunk_id="c_p2",
                layer="semantic",
                content="Pipeline 2 secret fact",
                src="tool_result",
                base_trust=0.9,
                verified=True,
                pipeline_id="p2",
            )
        )
        for o in (
            OutcomeRecord(outcome_id="o_p1_only", turn_id="t_p1", chunk_ids=["c_p1"], success=True),
            OutcomeRecord(outcome_id="o_foreign", turn_id="t_p2", chunk_ids=["c_p2"], success=False),
            OutcomeRecord(
                outcome_id="o_mixed", turn_id="t_mix", chunk_ids=["c_p1", "c_p2"], success=False
            ),
            OutcomeRecord(outcome_id="o_unscoped", turn_id="t_none", chunk_ids=[], success=False),
        ):
            pg_sync.record_outcome(o)

        pg_snap_sync = capture_snapshot_sync(
            pg_sync,
            scope_id="p1",
            policy_revision="pol-1",
            as_of=AS_OF,
            access_filter=af,
            visible_pipelines=("p1",),
            pipeline_id="p1",
        )
        assert [o.outcome_id for o in pg_snap_sync.outcomes] == ["o_p1_only"]

        pg_async = AsyncPgvectorStore(dsn=dsn, table_prefix="insights_a01_")
        pg_snap_async = await capture_snapshot_async(
            pg_async,
            scope_id="p1",
            policy_revision="pol-1",
            as_of=AS_OF,
            access_filter=af,
            visible_pipelines=("p1",),
            pipeline_id="p1",
        )
        assert [o.outcome_id for o in pg_snap_async.outcomes] == ["o_p1_only"]


# ── A-02: Cache identity includes scope_id and principal_id ──────────────────


def test_a02_cache_identity_and_recheck_isolate_scope_and_principal() -> None:
    af = AccessFilter(min_trust=0.5)
    scope_1 = InsightScope(
        scope_id="scope_one",
        policy_revision="pol-1",
        principal_id="alice",
        visible_pipelines=("shared",),
        access_filter=af,
    )
    scope_2 = InsightScope(
        scope_id="scope_two",
        policy_revision="pol-1",
        principal_id="alice",
        visible_pipelines=("shared",),
        access_filter=af,
    )
    scope_1_bob = InsightScope(
        scope_id="scope_one",
        policy_revision="pol-1",
        principal_id="bob",
        visible_pipelines=("shared",),
        access_filter=af,
    )

    cache = AccessCheckedCache()
    cache.put("shared_cache_key", scope_1, {"secret": "scope_one_val"})

    assert cache.get("shared_cache_key", scope_1) == {"secret": "scope_one_val"}
    assert cache.get("shared_cache_key", scope_2) is None
    assert cache.get("shared_cache_key", scope_1_bob) is None

    with pytest.raises(PolicyContextError):
        recheck_access_before_export(scope=scope_1, current_scope=scope_2)
    with pytest.raises(PolicyContextError):
        recheck_access_before_export(scope=scope_1, current_scope=scope_1_bob)


# ── A-03: Bounded results are incomplete; pagination & task errors surface ───


@pytest.mark.asyncio
async def test_a03_bounded_capture_marks_incomplete_and_coverage_returns_unknown(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "a03.db"
    store = SQLiteStore(db_path)
    now_epoch = AS_OF.timestamp()
    for idx, cid in enumerate(("c_oldest_target", "c_mid", "c_newest")):
        assert store.write(
            SubconsciousChunk(
                chunk_id=cid,
                layer="semantic",
                content=f"Item {cid}",
                src="tool_result",
                base_trust=0.95,
                verified=True,
                pipeline_id="p_bound",
                valid_from=now_epoch - 60,
                conditions=(
                    ["key:svc.target", "source_event:evt_t"]
                    if cid == "c_oldest_target"
                    else [f"source_event:evt_{idx}"]
                ),
            )
        )
    # Force deterministic created_at ordering so c_oldest_target sits past limit=2
    with sqlite3.connect(db_path) as conn:
        conn.execute("UPDATE chunks SET created_at = ? WHERE chunk_id = 'c_oldest_target'", (now_epoch - 300,))
        conn.execute("UPDATE chunks SET created_at = ? WHERE chunk_id = 'c_mid'", (now_epoch - 200,))
        conn.execute("UPDATE chunks SET created_at = ? WHERE chunk_id = 'c_newest'", (now_epoch - 100,))
        conn.commit()

    checklist = Checklist(
        checklist_id="bound_chk",
        version="1",
        domain="svc",
        requirements=(
            RequirementSpec(
                key="svc.target", scope_id="p_bound", freshness_seconds=3600.0, severity="high"
            ),
        ),
    )

    # Sync bounded limit=2 misses c_oldest_target -> search_complete=False -> unknown!
    bounded_sync = capture_snapshot_sync(
        store,
        scope_id="p_bound",
        policy_revision="pol-1",
        as_of=AS_OF,
        visible_pipelines=("p_bound",),
        pipeline_id="p_bound",
        limit=2,
    )
    assert bounded_sync.search_complete is False
    cov_bounded = coverage(checklist, bounded_sync, AS_OF)
    assert [f.key for f in cov_bounded.unknown] == ["svc.target"]
    assert cov_bounded.missing == ()

    # Async bounded limit=2 misses c_oldest_target -> search_complete=False -> unknown!
    bounded_async = await capture_snapshot_async(
        _AsyncSQLiteAdapter(store),
        scope_id="p_bound",
        policy_revision="pol-1",
        as_of=AS_OF,
        visible_pipelines=("p_bound",),
        pipeline_id="p_bound",
        limit=2,
    )
    assert bounded_async.search_complete is False
    cov_async_bounded = coverage(checklist, bounded_async, AS_OF)
    assert [f.key for f in cov_async_bounded.unknown] == ["svc.target"]

    # Seed-only capture is also marked incomplete
    seed_snap = capture_snapshot_sync(
        store,
        scope_id="p_bound",
        policy_revision="pol-1",
        as_of=AS_OF,
        visible_pipelines=("p_bound",),
        seed_ids=["c_mid"],
    )
    assert seed_snap.search_complete is False
    assert "seed_only_capture" in seed_snap.search_reasons

    # Complete capture covering all 3 items verifies svc.target
    full_sync = capture_snapshot_sync(
        store,
        scope_id="p_bound",
        policy_revision="pol-1",
        as_of=AS_OF,
        visible_pipelines=("p_bound",),
        pipeline_id="p_bound",
        limit=10,
    )
    assert full_sync.search_complete is True
    cov_full = coverage(checklist, full_sync, AS_OF)
    assert [f.key for f in cov_full.verified] == ["svc.target"]

    # Multi-page sync pagination (>200 items) fetches all pages within limit
    big_store = SQLiteStore(tmp_path / "a03_multipage.db")
    for idx in range(215):
        assert big_store.write(
            SubconsciousChunk(
                chunk_id=f"mp_{idx:03d}",
                layer="semantic",
                content=f"Page item {idx}",
                src="tool_result",
                base_trust=0.9,
                verified=True,
                pipeline_id="p_mp",
                valid_from=now_epoch - 30,
                conditions=(
                    ["key:svc.mp_last", "source_event:evt_mp"]
                    if idx == 0
                    else [f"source_event:evt_mp_{idx}"]
                ),
            )
        )
    mp_snap = capture_snapshot_sync(
        big_store,
        scope_id="p_mp",
        policy_revision="pol-1",
        as_of=AS_OF,
        visible_pipelines=("p_mp",),
        pipeline_id="p_mp",
        limit=250,
    )
    assert mp_snap.search_complete is True
    assert len(mp_snap.observations) == 215

    # Task-list failure surfaces explicitly in Snapshot and DebtReport
    class _FailingTaskStore:
        def list_chunks(self, **kwargs):
            return {"chunks": [], "total": 0}

        def list_tasks(self, **kwargs):
            raise RuntimeError("task_ledger_unavailable")

    fail_snap = capture_snapshot_sync(
        _FailingTaskStore(),
        scope_id="p_bound",
        policy_revision="pol-1",
        as_of=AS_OF,
    )
    assert fail_snap.task_list_complete is False
    assert "RuntimeError" in (fail_snap.task_list_error or "")
    debt_rep = rank_issues(fail_snap, as_of=AS_OF)
    assert any(i.status == "incomplete_task_list" for i in debt_rep.incomplete_coverage)

    if os.environ.get("NCP_RUN_PGVECTOR_INTEGRATION") == "1":
        from ncp.stores.pgvector import PgvectorStore
        from ncp.stores.pgvector_async import AsyncPgvectorStore

        dsn = os.environ["NCP_PGVECTOR_DSN"]
        pg_sync = PgvectorStore(dsn=dsn, table_prefix="insights_a03_")
        for idx, cid in enumerate(("c_oldest_target", "c_mid", "c_newest")):
            pg_sync.write(
                SubconsciousChunk(
                    chunk_id=cid,
                    layer="semantic",
                    content=f"PG item {cid}",
                    src="tool_result",
                    base_trust=0.95,
                    verified=True,
                    pipeline_id="p_bound",
                    valid_from=now_epoch - 60,
                    conditions=(
                        ["key:svc.target", "source_event:evt_t"]
                        if cid == "c_oldest_target"
                        else [f"source_event:evt_{idx}"]
                    ),
                )
            )
        with pg_sync._connect() as conn:
            cur = conn.cursor()
            cur.execute(
                f"UPDATE {pg_sync._table_name('chunks')} SET created_at = %s WHERE chunk_id = 'c_oldest_target'",
                (now_epoch - 300,),
            )
            cur.execute(
                f"UPDATE {pg_sync._table_name('chunks')} SET created_at = %s WHERE chunk_id = 'c_mid'",
                (now_epoch - 200,),
            )
            cur.execute(
                f"UPDATE {pg_sync._table_name('chunks')} SET created_at = %s WHERE chunk_id = 'c_newest'",
                (now_epoch - 100,),
            )
            conn.commit()

        pg_bounded_sync = capture_snapshot_sync(
            pg_sync,
            scope_id="p_bound",
            policy_revision="pol-1",
            as_of=AS_OF,
            visible_pipelines=("p_bound",),
            pipeline_id="p_bound",
            limit=2,
        )
        assert pg_bounded_sync.search_complete is False
        assert [f.key for f in coverage(checklist, pg_bounded_sync, AS_OF).unknown] == ["svc.target"]

        pg_async = AsyncPgvectorStore(dsn=dsn, table_prefix="insights_a03_")
        pg_bounded_async = await capture_snapshot_async(
            pg_async,
            scope_id="p_bound",
            policy_revision="pol-1",
            as_of=AS_OF,
            visible_pipelines=("p_bound",),
            pipeline_id="p_bound",
            limit=2,
        )
        assert pg_bounded_async.search_complete is False
        assert [f.key for f in coverage(checklist, pg_bounded_async, AS_OF).unknown] == ["svc.target"]


# ── A-04: Capturing a snapshot preserves old observation age ─────────────────


@pytest.mark.asyncio
async def test_a04_six_month_old_item_fails_24h_freshness_in_sync_and_async(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "a04.db"
    store = SQLiteStore(db_path)
    six_months_ago = (AS_OF - timedelta(days=180)).timestamp()

    # Item without valid_from: relies on DB created_at (6 months old)
    assert store.write(
        SubconsciousChunk(
            chunk_id="old_6m",
            layer="semantic",
            content="Six month old fact",
            src="tool_result",
            base_trust=0.95,
            verified=True,
            pipeline_id="p_age",
            conditions=["key:svc.cert", "source_event:evt_6m"],
        )
    )
    with sqlite3.connect(db_path) as conn:
        conn.execute("UPDATE chunks SET created_at = ? WHERE chunk_id = 'old_6m'", (six_months_ago,))
        conn.commit()

    checklist = Checklist(
        checklist_id="age_chk",
        version="1",
        domain="svc",
        requirements=(
            RequirementSpec(
                key="svc.cert",
                scope_id="p_age",
                freshness_seconds=86400.0,  # 24 hours
                severity="high",
            ),
        ),
    )

    snap_sync = capture_snapshot_sync(
        store,
        scope_id="p_age",
        policy_revision="pol-1",
        as_of=AS_OF,
        visible_pipelines=("p_age",),
        pipeline_id="p_age",
    )
    assert snap_sync.observations[0].observed_at is not None
    assert snap_sync.observations[0].observed_at < AS_OF - timedelta(days=179)
    assert snap_sync.observations[0].captured_at == AS_OF
    cov_sync = coverage(checklist, snap_sync, AS_OF)
    assert [f.key for f in cov_sync.stale] == ["svc.cert"]
    assert cov_sync.verified == ()

    snap_async = await capture_snapshot_async(
        _AsyncSQLiteAdapter(store),
        scope_id="p_age",
        policy_revision="pol-1",
        as_of=AS_OF,
        visible_pipelines=("p_age",),
        pipeline_id="p_age",
    )
    assert snap_async.observations[0].observed_at is not None
    assert snap_async.observations[0].observed_at < AS_OF - timedelta(days=179)
    assert snap_async.observations[0].captured_at == AS_OF
    cov_async = coverage(checklist, snap_async, AS_OF)
    assert [f.key for f in cov_async.stale] == ["svc.cert"]

    if os.environ.get("NCP_RUN_PGVECTOR_INTEGRATION") == "1":
        from ncp.stores.pgvector import PgvectorStore
        from ncp.stores.pgvector_async import AsyncPgvectorStore

        dsn = os.environ["NCP_PGVECTOR_DSN"]
        pg_sync = PgvectorStore(dsn=dsn, table_prefix="insights_a04_")
        pg_sync.write(
            SubconsciousChunk(
                chunk_id="old_6m",
                layer="semantic",
                content="Six month old fact",
                src="tool_result",
                base_trust=0.95,
                verified=True,
                pipeline_id="p_age",
                conditions=["key:svc.cert", "source_event:evt_6m"],
            )
        )
        with pg_sync._connect() as conn:
            cur = conn.cursor()
            cur.execute(
                f"UPDATE {pg_sync._table_name('chunks')} SET created_at = %s WHERE chunk_id = 'old_6m'",
                (six_months_ago,),
            )
            conn.commit()

        pg_snap_sync = capture_snapshot_sync(
            pg_sync,
            scope_id="p_age",
            policy_revision="pol-1",
            as_of=AS_OF,
            visible_pipelines=("p_age",),
            pipeline_id="p_age",
        )
        assert [f.key for f in coverage(checklist, pg_snap_sync, AS_OF).stale] == ["svc.cert"]

        pg_async = AsyncPgvectorStore(dsn=dsn, table_prefix="insights_a04_")
        pg_snap_async = await capture_snapshot_async(
            pg_async,
            scope_id="p_age",
            policy_revision="pol-1",
            as_of=AS_OF,
            visible_pipelines=("p_age",),
            pipeline_id="p_age",
        )
        assert [f.key for f in coverage(checklist, pg_snap_async, AS_OF).stale] == ["svc.cert"]

    # Unknown observation age -> unknown for freshness checks
    unknown_age_snap = Snapshot(
        scope_id="p_age",
        policy_revision="pol-1",
        as_of=AS_OF,
        turn_id="t_unk",
        task_class="audit",
        visible_pipelines=("p_age",),
        observations=(
            Observation(
                id="obs_no_ts",
                source_event="evt_no_ts",
                observed_at=None,
                captured_at=AS_OF,
                pipeline_id="p_age",
                scope_id="p_age",
                key="svc.cert",
                verified=True,
                base_trust=0.95,
            ),
        ),
    )
    cov_unk = coverage(checklist, unknown_age_snap, AS_OF)
    assert [f.key for f in cov_unk.unknown] == ["svc.cert"]
    assert "unknown_observation_age" in cov_unk.unknown[0].reasons


# ── A-05: Scope changes and revoked baselines reject replay with zero calls ──


def test_a05_scope_mismatch_policy_change_and_revoked_baseline_make_zero_runner_calls() -> None:
    calls: list[int] = []

    def counting_runner(items, **kwargs):
        calls.append(1)
        return TrialOutcome(quality=0.9, tokens=50, status="ok")

    snap = TurnSnapshot(
        turn_id="t_a05",
        scope_id="pipe_orig",
        policy_revision="pol-v1",
        as_of=AS_OF,
        task_id="task_a05",
        budget_tokens=200,
        visible_pipelines=("pipe_orig",),
        selections=(
            Selection(
                candidate_id="base_ok",
                rank=0,
                tokens=40,
                stage="selected",
                selected=True,
                observed_at=AS_OF - timedelta(minutes=10),
                pipeline_id="pipe_orig",
                base_trust=0.75,
            ),
            Selection(
                candidate_id="fix_cand",
                rank=1,
                tokens=40,
                stage="rank",
                selected=False,
                observed_at=AS_OF - timedelta(minutes=10),
                pipeline_id="pipe_orig",
                base_trust=0.95,
            ),
        ),
    )
    sol = LaterSolution(
        candidate_id="fix_cand",
        observed_at=AS_OF - timedelta(minutes=10),
        pipeline_id="pipe_orig",
    )

    # 1. Foreign scope_id -> 0 calls, no saving
    foreign_scope = InsightScope(
        scope_id="pipe_foreign", policy_revision="pol-v1", visible_pipelines=("pipe_foreign",)
    )
    res_foreign = missed(snap, sol, counting_runner, current_scope=foreign_scope)
    assert calls == []
    assert res_foreign.claimed_saving is False
    assert "scope_identity_mismatch" in res_foreign.reasons

    # 2. Policy change without fresh reauthorization -> 0 calls, no saving
    changed_policy = InsightScope(
        scope_id="pipe_orig",
        policy_revision="pol-v2",
        visible_pipelines=("pipe_orig",),
        access_filter=AccessFilter(min_trust=0.8),
    )
    res_pol = missed(snap, sol, counting_runner, current_scope=changed_policy)
    assert calls == []
    assert res_pol.claimed_saving is False
    assert "policy_changed_requires_fresh_authorization" in res_pol.reasons

    # 2b. Policy change WITH fresh reauthorization where baseline item fails min_trust=0.8 -> 0 calls!
    res_pol_reauth_fail = missed(
        snap,
        sol,
        counting_runner,
        current_scope=changed_policy,
        reauthorized_selections=snap.selections,
    )
    assert calls == []
    assert res_pol_reauth_fail.claimed_saving is False
    assert "unauthorized_baseline_item" in res_pol_reauth_fail.reasons

    # 3. Revoked baseline item -> 0 calls, no saving
    revoked_base_snap = snap.model_copy(
        update={
            "selections": (
                snap.selections[0].model_copy(update={"revoked": True}),
                snap.selections[1],
            )
        }
    )
    res_rev_base = missed(revoked_base_snap, sol, counting_runner)
    assert calls == []
    assert res_rev_base.claimed_saving is False
    assert "revoked_baseline_item" in res_rev_base.reasons


# ── A-06: General reports do not use Kafka demo scoring ──────────────────────


def test_a06_general_report_unevaluated_and_renaming_ids_cannot_change_quality() -> None:
    def _non_kafka_case(*, item_names: tuple[str, str], evaluator=None) -> dict:
        sel_a, miss_b = item_names
        case = {
            "schema_version": "v1",
            "seed": 7,
            "scope_id": "billing_service",
            "policy_revision": "pol-billing-1",
            "as_of": AS_OF.isoformat(),
            "turn_id": "turn_bill_1",
            "task_class": "billing_audit",
            "visible_pipelines": ["billing_service"],
            "budget_tokens": 120,
            "observations": [
                {
                    "id": sel_a,
                    "source_event": "evt_bill_1",
                    "observed_at": (AS_OF - timedelta(minutes=5)).isoformat(),
                    "pipeline_id": "billing_service",
                    "scope_id": "billing_service",
                    "key": "billing.tax_rate",
                    "value_digest": "vat_20",
                    "verified": True,
                    "base_trust": 0.9,
                }
            ],
            "selections": [
                {
                    "candidate_id": sel_a,
                    "rank": 0,
                    "tokens": 40,
                    "stage": "selected",
                    "selected": True,
                    "observed_at": (AS_OF - timedelta(minutes=5)).isoformat(),
                    "pipeline_id": "billing_service",
                    "base_trust": 0.6,
                },
                {
                    "candidate_id": miss_b,
                    "rank": 1,
                    "tokens": 50,
                    "stage": "rank",
                    "selected": False,
                    "observed_at": (AS_OF - timedelta(minutes=5)).isoformat(),
                    "pipeline_id": "billing_service",
                    "base_trust": 0.95,
                },
            ],
            "consensus": {"claim_id": "claim_tax", "supporting_ids": [sel_a]},
            "checklist": {
                "checklist_id": "billing_chk",
                "version": "1",
                "domain": "billing",
                "requirements": [
                    {"key": "billing.tax_rate", "scope_id": "billing_service", "freshness_seconds": 3600.0}
                ],
            },
            "ablation": {
                "task_id": "task_bill",
                "model_family": "billing-model",
                "budget_tokens": 120,
                "items": [
                    {"item_id": sel_a, "tokens": 40, "pipeline_id": "billing_service", "base_trust": 0.6},
                    {"item_id": miss_b, "tokens": 50, "pipeline_id": "billing_service", "base_trust": 0.95},
                ],
            },
            "regret": {
                "task_id": "task_bill",
                "model_family": "billing-model",
                "budget_tokens": 120,
                "later_solution": {
                    "candidate_id": miss_b,
                    "observed_at": (AS_OF - timedelta(minutes=5)).isoformat(),
                    "pipeline_id": "billing_service",
                },
            },
            "portability": {
                "claim": {
                    "claim_id": "claim_bill",
                    "source_revision": "rev-1",
                    "scope_id": "billing_service",
                    "policy_revision": "pol-billing-1",
                },
                "recommend_model_family": "billing-model",
                "recommend_budget": 100,
                "abstain_model_family": "unseen",
                "abstain_budget": 10,
                "variants": [
                    {
                        "variant_id": "v1",
                        "claim_id": "claim_bill",
                        "format": "structured_facts",
                        "source_revision": "rev-1",
                        "tokens": 40,
                        "cost": 0.01,
                        "scope_id": "billing_service",
                        "is_canonical": True,
                        "pipeline_id": "billing_service",
                    }
                ],
                "trials": [],
            },
        }
        if evaluator is not None:
            case["evaluator"] = evaluator
        return case

    # 1. Without declared evaluator -> UNEVALUATED (even when items use Kafka names!)
    rep_uneval = run_report_from_case(
        _non_kafka_case(item_names=("stale_250_summary", "correction_500_partitions")),
        mode="report",
    )
    assert rep_uneval.ablation.unevaluated is True
    assert rep_uneval.ablation.status == "UNEVALUATED"
    assert rep_uneval.regret.unevaluated is True
    assert rep_uneval.regret.status == "UNEVALUATED"
    assert "UNEVALUATED" in rep_uneval.to_text()

    # 2. With declared evaluator -> renaming IDs cannot change measured quality
    rep_plain_ids = run_report_from_case(
        _non_kafka_case(item_names=("bill_item_a", "bill_item_b"), evaluator={"type": "trust_weighted"}),
        mode="report",
    )
    rep_kafka_ids = run_report_from_case(
        _non_kafka_case(
            item_names=("stale_250_summary", "correction_500_partitions"),
            evaluator={"type": "trust_weighted"},
        ),
        mode="report",
    )
    assert rep_plain_ids.regret.paired_gain == pytest.approx(rep_kafka_ids.regret.paired_gain)
    assert list(rep_plain_ids.ablation.utility_delta.values()) == pytest.approx(
        list(rep_kafka_ids.ablation.utility_delta.values())
    )


# ── Joint #85 integration: Quarantined memory cannot contribute ──────────────


def test_quarantined_memory_cannot_contribute_to_consensus_or_coverage(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "quarantine.db")
    assert store.write(
        SubconsciousChunk(
            chunk_id="q_obs_1",
            layer="semantic",
            content="Quarantined claim 1",
            src="tool_result",
            base_trust=0.95,
            verified=True,
            pipeline_id="p_q",
            conditions=["key:svc.auth", "source_event:evt_q1", "status:quarantined"],
        )
    )
    assert store.write(
        SubconsciousChunk(
            chunk_id="q_obs_2",
            layer="semantic",
            content="Quarantined claim 2",
            src="tool_result",
            base_trust=0.95,
            verified=True,
            pipeline_id="p_q",
            conditions=["key:svc.auth", "source_event:evt_q2", "quarantined:true"],
        )
    )

    snap = capture_snapshot_sync(
        store,
        scope_id="p_q",
        policy_revision="pol-q",
        as_of=AS_OF,
        visible_pipelines=("p_q",),
        pipeline_id="p_q",
    )
    cons = assess_support("claim_auth", ["q_obs_1", "q_obs_2"], snap)
    assert cons.roots == ()
    assert cons.independent_count == 0
    assert cons.status == "UNKNOWN"
    assert "quarantined_excluded" in cons.reasons

    chk = Checklist(
        checklist_id="q_chk",
        version="1",
        domain="svc",
        requirements=(
            RequirementSpec(key="svc.auth", scope_id="p_q", freshness_seconds=3600.0, min_roots=1),
        ),
    )
    cov = coverage(chk, snap, AS_OF)
    assert cov.verified == ()
    assert [f.key for f in cov.missing] == ["svc.auth"]


# ── A-07: Pipeline-scoped snapshot filters foreign and mixed outcomes ─────────


@pytest.mark.asyncio
async def test_a07_pipeline_scoped_snapshot_filters_foreign_and_mixed_outcomes_preserving_global(
    tmp_path: Path,
) -> None:
    store = SQLiteStore(tmp_path / "a07.db")
    for chunk in (
        SubconsciousChunk(
            chunk_id="c_one",
            layer="semantic",
            content="Pipeline one local fact",
            src="tool_result",
            base_trust=0.95,
            verified=True,
            pipeline_id="one",
            scope="pipeline",
        ),
        SubconsciousChunk(
            chunk_id="c_two",
            layer="semantic",
            content="Pipeline two foreign fact",
            src="tool_result",
            base_trust=0.95,
            verified=True,
            pipeline_id="two",
            scope="pipeline",
        ),
        SubconsciousChunk(
            chunk_id="c_global",
            layer="semantic",
            content="Shared global fact",
            src="tool_result",
            base_trust=0.95,
            verified=True,
            pipeline_id="global",
            scope="global",
        ),
    ):
        assert store.write(chunk)

    store.record_outcome(OutcomeRecord(outcome_id="o_one", turn_id="t1", chunk_ids=["c_one"], success=True))
    store.record_outcome(OutcomeRecord(outcome_id="o_two", turn_id="t2", chunk_ids=["c_two"], success=False))
    store.record_outcome(
        OutcomeRecord(outcome_id="o_mixed", turn_id="t3", chunk_ids=["c_one", "c_two"], success=False)
    )
    store.record_outcome(
        OutcomeRecord(outcome_id="o_global", turn_id="t4", chunk_ids=["c_global"], success=True)
    )

    async_store = _AsyncSQLiteAdapter(store)
    for visible in (None, ("one", "two"), ("one",)):
        sync_snap = capture_snapshot_sync(
            store,
            scope_id="one",
            policy_revision="pol-a07",
            as_of=AS_OF,
            visible_pipelines=visible,
            pipeline_id="one",
        )
        async_snap = await capture_snapshot_async(
            async_store,
            scope_id="one",
            policy_revision="pol-a07",
            as_of=AS_OF,
            visible_pipelines=visible,
            pipeline_id="one",
        )
        assert {o.outcome_id for o in sync_snap.outcomes} == {"o_one", "o_global"}
        assert {o.outcome_id for o in async_snap.outcomes} == {"o_one", "o_global"}

    # Explicit AccessFilter restricting pipelines still excludes global outcomes
    strict_snap = capture_snapshot_sync(
        store,
        scope_id="one",
        policy_revision="pol-a07",
        as_of=AS_OF,
        access_filter=AccessFilter(pipelines=frozenset({"one"})),
        visible_pipelines=("one",),
        pipeline_id="one",
    )
    assert {o.outcome_id for o in strict_snap.outcomes} == {"o_one"}

    if os.environ.get("NCP_RUN_PGVECTOR_INTEGRATION") == "1":
        from ncp.stores.pgvector import PgvectorStore
        from ncp.stores.pgvector_async import AsyncPgvectorStore

        dsn = os.environ["NCP_PGVECTOR_DSN"]
        pg_sync = PgvectorStore(dsn=dsn, table_prefix="insights_a07_")
        with pg_sync._connect() as conn:
            cur = conn.cursor()
            cur.execute(f"DELETE FROM {pg_sync._table_name('outcomes')}")
            cur.execute(f"DELETE FROM {pg_sync._table_name('chunks')}")
            conn.commit()

        for chunk in (
            SubconsciousChunk(
                chunk_id="pg_c_one",
                layer="semantic",
                content="PG Pipeline one local fact",
                src="tool_result",
                base_trust=0.95,
                verified=True,
                pipeline_id="one",
                scope="pipeline",
            ),
            SubconsciousChunk(
                chunk_id="pg_c_two",
                layer="semantic",
                content="PG Pipeline two foreign fact",
                src="tool_result",
                base_trust=0.95,
                verified=True,
                pipeline_id="two",
                scope="pipeline",
            ),
            SubconsciousChunk(
                chunk_id="pg_c_global",
                layer="semantic",
                content="PG Global fact",
                src="tool_result",
                base_trust=0.95,
                verified=True,
                pipeline_id="global",
                scope="global",
            ),
        ):
            assert pg_sync.write(chunk)

        pg_sync.record_outcome(
            OutcomeRecord(outcome_id="pg_o_one", turn_id="t1", chunk_ids=["pg_c_one"], success=True)
        )
        pg_sync.record_outcome(
            OutcomeRecord(outcome_id="pg_o_two", turn_id="t2", chunk_ids=["pg_c_two"], success=False)
        )
        pg_sync.record_outcome(
            OutcomeRecord(
                outcome_id="pg_o_mixed",
                turn_id="t3",
                chunk_ids=["pg_c_one", "pg_c_two"],
                success=False,
            )
        )
        pg_sync.record_outcome(
            OutcomeRecord(outcome_id="pg_o_global", turn_id="t4", chunk_ids=["pg_c_global"], success=True)
        )

        pg_async = AsyncPgvectorStore(dsn=dsn, table_prefix="insights_a07_")
        for visible in (None, ("one", "two"), ("one",)):
            pg_sync_snap = capture_snapshot_sync(
                pg_sync,
                scope_id="one",
                policy_revision="pol-a07",
                as_of=AS_OF,
                visible_pipelines=visible,
                pipeline_id="one",
            )
            pg_async_snap = await capture_snapshot_async(
                pg_async,
                scope_id="one",
                policy_revision="pol-a07",
                as_of=AS_OF,
                visible_pipelines=visible,
                pipeline_id="one",
            )
            assert {o.outcome_id for o in pg_sync_snap.outcomes} == {"pg_o_one", "pg_o_global"}
            assert {o.outcome_id for o in pg_async_snap.outcomes} == {"pg_o_one", "pg_o_global"}


# ── A-08: Reauthorization cannot tamper with frozen regret turn trace ────────


def test_a08_reauthorization_preserves_frozen_trace_and_rejects_tampering() -> None:
    observed_items: list[tuple[str, int]] = []
    calls: list[int] = []

    def tracking_runner(items, **kwargs):
        calls.append(1)
        observed_items.extend((it.item_id, it.tokens) for it in items)
        ids = {it.item_id for it in items}
        return TrialOutcome(quality=0.95 if "cand_1" in ids else 0.40, tokens=sum(i.tokens for i in items), status="ok")

    orig_obs_at = AS_OF - timedelta(minutes=15)
    base_sel = Selection(
        candidate_id="base_1",
        rank=0,
        tokens=60,
        stage="selected",
        selected=True,
        observed_at=orig_obs_at,
        pipeline_id="pipe_a08",
        base_trust=0.70,
        verified=False,
    )
    cand_sel = Selection(
        candidate_id="cand_1",
        rank=1,
        tokens=50,
        stage="budget",
        selected=False,
        observed_at=orig_obs_at,
        pipeline_id="pipe_a08",
        base_trust=0.95,
        verified=True,
    )
    snap = TurnSnapshot(
        turn_id="t_a08",
        scope_id="pipe_a08",
        policy_revision="pol-v1",
        as_of=AS_OF,
        task_id="task_a08",
        budget_tokens=100,
        visible_pipelines=("pipe_a08",),
        selections=(base_sel, cand_sel),
    )
    sol = LaterSolution(candidate_id="cand_1", observed_at=orig_obs_at, pipeline_id="pipe_a08")
    pol_v2 = InsightScope(
        scope_id="pipe_a08",
        policy_revision="pol-v2",
        as_of=AS_OF,
        visible_pipelines=("pipe_a08",),
        access_filter=AccessFilter(min_trust=0.80),
    )

    # 1. Added candidate ID rejected with zero runner calls
    extra_sel = cand_sel.model_copy(update={"candidate_id": "injected_cand", "rank": 2})
    res_added = missed(
        snap,
        sol,
        tracking_runner,
        current_scope=pol_v2,
        reauthorized_selections=(base_sel.model_copy(update={"base_trust": 0.85}), cand_sel, extra_sel),
    )
    assert calls == []
    assert res_added.claimed_saving is False
    assert "unexpected_candidate_in_reauthorization" in res_added.reasons

    # 2. Duplicate IDs rejected (both in reauthorized_selections and in turn_snapshot.selections)
    res_dup_reauth = missed(
        snap,
        sol,
        tracking_runner,
        current_scope=pol_v2,
        reauthorized_selections=(
            base_sel.model_copy(update={"base_trust": 0.85}),
            cand_sel,
            cand_sel,
        ),
    )
    assert calls == []
    assert res_dup_reauth.claimed_saving is False
    assert "duplicate_candidate_in_reauthorization" in res_dup_reauth.reasons

    dup_snap = snap.model_copy(update={"selections": (base_sel, cand_sel, cand_sel)})
    res_dup_snap = missed(dup_snap, sol, tracking_runner)
    assert calls == []
    assert res_dup_snap.claimed_saving is False
    assert "duplicate_candidate_in_trace" in res_dup_snap.reasons

    # 3. Changed baseline membership rejected with zero runner calls
    res_membership = missed(
        snap,
        sol,
        tracking_runner,
        current_scope=pol_v2,
        reauthorized_selections=(
            base_sel.model_copy(update={"selected": False, "base_trust": 0.85}),
            cand_sel.model_copy(update={"selected": True}),
        ),
    )
    assert calls == []
    assert res_membership.claimed_saving is False
    assert "reauthorization_changed_baseline_selection" in res_membership.reasons

    # 4. Mutated frozen trace fields (e.g. token shrinking) rejected with zero runner calls
    res_mutated = missed(
        snap,
        sol,
        tracking_runner,
        current_scope=pol_v2,
        reauthorized_selections=(
            base_sel.model_copy(update={"base_trust": 0.85}),
            cand_sel.model_copy(update={"tokens": 5}),
        ),
    )
    assert calls == []
    assert res_mutated.claimed_saving is False
    assert "reauthorization_mutated_trace" in res_mutated.reasons

    # 5. Valid policy refresh updating auth metadata succeeds and preserves frozen tokens
    res_ok = missed(
        snap,
        sol,
        tracking_runner,
        current_scope=pol_v2,
        reauthorized_selections=(
            base_sel.model_copy(update={"base_trust": 0.85, "verified": True}),
            cand_sel,
        ),
    )
    assert len(calls) == 2
    assert res_ok.claimed_saving is True
    assert res_ok.paired_gain == pytest.approx(0.55)
    assert ("base_1", 60) in observed_items
    assert ("cand_1", 50) in observed_items


# ── A-09: Principal identity propagates and is strictly checked ──────────────


def test_a09_principal_id_propagates_across_turn_context_snapshot_report_and_missed() -> None:
    from ncp.insights.ablation import TurnContext
    from ncp.insights.regret import RetrievalTraceWrapper

    calls: list[str | None] = []

    def principal_tracking_runner(items, **kwargs):
        turn_ctx = kwargs.get("turn")
        calls.append(turn_ctx.principal_id if turn_ctx is not None else None)
        ids = {it.item_id for it in items}
        return TrialOutcome(quality=0.9 if "cand_p" in ids else 0.3, tokens=40, status="ok")

    turn_ctx = TurnContext(
        turn_id="t_ctx",
        scope_id="p_a09",
        policy_revision="pol-1",
        as_of=AS_OF,
        task_id="task_a09",
        budget_tokens=100,
        visible_pipelines=("p_a09",),
        principal_id="alice",
    )
    assert turn_ctx.insight_scope().principal_id == "alice"

    alice_scope = InsightScope(
        scope_id="p_a09",
        policy_revision="pol-1",
        as_of=AS_OF,
        visible_pipelines=("p_a09",),
        principal_id="alice",
    )
    wrapper = RetrievalTraceWrapper(alice_scope)
    snap_alice = wrapper.capture(
        turn_id="t_a09",
        task_id="task_a09",
        task_class="general",
        model_family="mock-model",
        budget_tokens=100,
        candidates=(
            {"candidate_id": "base_p", "tokens": 60, "pipeline_id": "p_a09", "base_trust": 0.8},
            {"candidate_id": "cand_p", "tokens": 50, "pipeline_id": "p_a09", "base_trust": 0.95},
        ),
        selected_ids=("base_p",),
    )
    assert snap_alice.principal_id == "alice"
    assert snap_alice.insight_scope().principal_id == "alice"

    sol = LaterSolution(candidate_id="cand_p", observed_at=AS_OF, pipeline_id="p_a09")

    # 1. Matching principal_id succeeds and propagates to TurnContext
    res_alice = missed(snap_alice, sol, principal_tracking_runner, current_scope=alice_scope)
    assert res_alice.claimed_saving is True
    assert calls == ["alice", "alice"]

    # 2. Different principal_id ("bob") fails closed with zero runner calls
    calls.clear()
    bob_scope = InsightScope(
        scope_id="p_a09",
        policy_revision="pol-1",
        as_of=AS_OF,
        visible_pipelines=("p_a09",),
        principal_id="bob",
    )
    res_bob = missed(snap_alice, sol, principal_tracking_runner, current_scope=bob_scope)
    assert calls == []
    assert res_bob.claimed_saving is False
    assert "scope_identity_mismatch" in res_bob.reasons

    # 3. Legacy trace with principal_id=None rejects caller with principal_id="alice" (never inferred)
    legacy_snap = snap_alice.model_copy(update={"principal_id": None})
    res_legacy_mismatch = missed(legacy_snap, sol, principal_tracking_runner, current_scope=alice_scope)
    assert calls == []
    assert res_legacy_mismatch.claimed_saving is False
    assert "scope_identity_mismatch" in res_legacy_mismatch.reasons

    # 4. Legacy trace with principal_id=None succeeds under principal_id=None / None current_scope
    calls.clear()
    res_legacy_ok = missed(legacy_snap, sol, principal_tracking_runner, current_scope=None)
    assert res_legacy_ok.claimed_saving is True
    assert calls == [None, None]

    # 5. Report runner preserves principal_id across Snapshot, TurnContext, and TurnSnapshot
    calls.clear()
    rep = run_report_from_case(
        {
            "schema_version": "v1",
            "seed": 3,
            "scope_id": "p_a09",
            "policy_revision": "pol-1",
            "principal_id": "alice",
            "as_of": AS_OF.isoformat(),
            "turn_id": "turn_rep_p",
            "task_class": "general",
            "visible_pipelines": ["p_a09"],
            "budget_tokens": 100,
            "evaluator": {"type": "trust_weighted"},
            "observations": [
                {
                    "id": "base_p",
                    "source_event": "evt_1",
                    "observed_at": AS_OF.isoformat(),
                    "pipeline_id": "p_a09",
                    "scope_id": "p_a09",
                    "key": "svc.key",
                    "value_digest": "v1",
                    "verified": True,
                    "base_trust": 0.8,
                }
            ],
            "selections": [
                {
                    "candidate_id": "base_p",
                    "rank": 0,
                    "tokens": 60,
                    "stage": "selected",
                    "selected": True,
                    "observed_at": AS_OF.isoformat(),
                    "pipeline_id": "p_a09",
                    "base_trust": 0.6,
                },
                {
                    "candidate_id": "cand_p",
                    "rank": 1,
                    "tokens": 50,
                    "stage": "rank",
                    "selected": False,
                    "observed_at": AS_OF.isoformat(),
                    "pipeline_id": "p_a09",
                    "base_trust": 0.95,
                },
            ],
            "consensus": {"claim_id": "claim_p", "supporting_ids": ["base_p"]},
            "checklist": {
                "checklist_id": "chk_p",
                "version": "1",
                "domain": "svc",
                "requirements": [{"key": "svc.key", "scope_id": "p_a09", "freshness_seconds": 3600.0}],
            },
            "ablation": {
                "task_id": "task_a09",
                "budget_tokens": 100,
                "items": [
                    {"item_id": "base_p", "tokens": 60, "pipeline_id": "p_a09", "base_trust": 0.6},
                    {"item_id": "cand_p", "tokens": 50, "pipeline_id": "p_a09", "base_trust": 0.95},
                ],
            },
            "regret": {
                "task_id": "task_a09",
                "budget_tokens": 100,
                "later_solution": {
                    "candidate_id": "cand_p",
                    "observed_at": AS_OF.isoformat(),
                    "pipeline_id": "p_a09",
                },
            },
            "portability": {
                "claim": {
                    "claim_id": "claim_p",
                    "source_revision": "rev-1",
                    "scope_id": "p_a09",
                    "policy_revision": "pol-1",
                },
                "recommend_model_family": "mock-model",
                "recommend_budget": 100,
                "abstain_model_family": "unseen",
                "abstain_budget": 10,
                "variants": [
                    {
                        "variant_id": "v1",
                        "claim_id": "claim_p",
                        "format": "structured_facts",
                        "source_revision": "rev-1",
                        "tokens": 40,
                        "cost": 0.01,
                        "scope_id": "p_a09",
                        "is_canonical": True,
                        "pipeline_id": "p_a09",
                    }
                ],
                "trials": [],
            },
        },
        mode="report",
        runner=principal_tracking_runner,
    )
    assert calls and all(p == "alice" for p in calls)
    assert rep.regret.claimed_saving is True

