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
