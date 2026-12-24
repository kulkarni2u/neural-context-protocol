"""Fixture-based tests for P1-C failure-aware offline evaluation."""

from __future__ import annotations

import time
from pathlib import Path

from ncp.eval import build_failure_report
from ncp.stores.sqlite import SQLiteStore
from ncp.types import ChunkEdge, OutcomeRecord, SubconsciousChunk


def test_build_failure_report_classifies_all_categories(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    now = time.time()

    chunks = [
        SubconsciousChunk(
            chunk_id="c_ok",
            layer="semantic",
            content="healthy verified fact",
            src="user_verified",
            base_trust=0.95,
            pipeline_id="p1",
        ),
        SubconsciousChunk(
            chunk_id="c_low",
            layer="semantic",
            content="low trust guess",
            src="agent_inferred",
            base_trust=0.25,
            pipeline_id="p1",
        ),
        SubconsciousChunk(
            chunk_id="c_expired",
            layer="semantic",
            content="stale ttl fact",
            src="tool_result",
            base_trust=0.80,
            pipeline_id="p1",
            expiry=now + 30,
        ),
        SubconsciousChunk(
            chunk_id="c_contra",
            layer="semantic",
            content="disputed claim",
            src="tool_result",
            base_trust=0.80,
            pipeline_id="p1",
        ),
        SubconsciousChunk(
            chunk_id="c_contra_other",
            layer="semantic",
            content="contradicting claim",
            src="user_verified",
            base_trust=0.95,
            pipeline_id="p1",
        ),
    ]
    for c in chunks:
        assert store.write(c)
    store.add_chunk_edges(
        [
            ChunkEdge(
                src_chunk_id="c_contra_other",
                dst_chunk_id="c_contra",
                edge_type="contradicts",
                created_by="reviewer",
            )
        ]
    )

    outcomes = [
        OutcomeRecord(outcome_id="o_ok", chunk_ids=["c_ok"], success=True, eval_source="verifier"),
        OutcomeRecord(outcome_id="o_miss", chunk_ids=[], success=False, eval_source="self_report"),
        OutcomeRecord(outcome_id="o_missing", chunk_ids=["does_not_exist"], success=False, eval_source="human"),
        OutcomeRecord(outcome_id="o_contra", chunk_ids=["c_contra"], success=False, eval_source="verifier"),
        OutcomeRecord(outcome_id="o_expired", chunk_ids=["c_expired"], success=False, eval_source="verifier"),
        OutcomeRecord(outcome_id="o_low", chunk_ids=["c_low"], success=False, eval_source="self_report"),
        OutcomeRecord(outcome_id="o_unattr", chunk_ids=["c_ok"], success=False, eval_source="human"),
    ]
    for o in outcomes:
        store.record_outcome(o)

    report = build_failure_report(store, now=now + 60, min_trust_threshold=0.5)
    assert report.total_outcomes == 7
    assert report.success_count == 1
    assert report.failure_count == 6
    assert report.by_category == {
        "contradicted_source": 1,
        "expired_or_superseded_source": 1,
        "low_trust_source": 1,
        "missing_source": 1,
        "retrieval_miss": 1,
        "unattributed_failure": 1,
    }
    assert report.by_eval_source == {"human": 2, "self_report": 2, "verifier": 2}
    as_dict = report.to_dict()
    assert as_dict["failure_count"] == 6


def test_failure_report_catches_superseded_and_low_trust_ancestor(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    old_c = SubconsciousChunk(
        chunk_id="sup_old",
        layer="semantic",
        content="old fact",
        src="tool_result",
        base_trust=0.80,
        pipeline_id="p1",
    )
    new_c = SubconsciousChunk(
        chunk_id="sup_new",
        layer="semantic",
        content="new fact",
        src="user_verified",
        base_trust=0.95,
        pipeline_id="p1",
    )
    weak_anc = SubconsciousChunk(
        chunk_id="weak_anc",
        layer="semantic",
        content="weak ancestor rumor",
        src="agent_inferred",
        base_trust=0.20,
        pipeline_id="p1",
    )
    child_via_ev = SubconsciousChunk(
        chunk_id="child_via_ev",
        layer="semantic",
        content="high trust claim referencing weak evidence",
        src="user_verified",
        base_trust=0.95,
        evidence_id="weak_anc",
        pipeline_id="p1",
    )
    for c in (old_c, new_c, weak_anc, child_via_ev):
        assert store.write(c)
    assert store.supersede("sup_old", "sup_new")

    report = build_failure_report(
        store,
        outcomes=[
            OutcomeRecord(outcome_id="o_sup", chunk_ids=["sup_old"], success=False, eval_source="verifier"),
            OutcomeRecord(outcome_id="o_anc", chunk_ids=["child_via_ev"], success=False, eval_source="verifier"),
        ],
        min_trust_threshold=0.5,
    )
    assert report.by_category == {
        "expired_or_superseded_source": 1,
        "low_trust_source": 1,
    }
