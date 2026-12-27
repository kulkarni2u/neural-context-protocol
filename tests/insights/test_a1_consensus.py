"""Acceptance and boundary tests for 02 / False consensus detection."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
import random

import pytest

from ncp.context_policy import AccessFilter
from ncp.insights.consensus import assess_support, async_assess_support
from ncp.insights.models import (
    InsightScope,
    Observation,
    PolicyContextError,
    SnapshotValidationError,
)
from ncp.insights.snapshot import AccessCheckedCache, assert_no_raw_text
from ncp.stores.sqlite import SQLiteStore
from ncp.types import ChunkEdge, SubconsciousChunk
from tests.insights.fixtures_a1 import (
    build_cycle_snapshot,
    build_diamond_snapshot,
    build_merged_aliases_snapshot,
    build_two_independent_snapshot,
    load_json_fixture,
)


def test_five_copied_reports_yield_one_root_and_correlated(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    assert store.write(
        SubconsciousChunk(
            chunk_id="schema_reading_1",
            layer="semantic",
            content="Kafka topic orders currently has 250 partitions.",
            src="tool_result",
            base_trust=0.95,
            verified=True,
            pipeline_id="pipe_kafka",
            written_by="kafka_admin",
            conditions=["source_event:evt_kafka_01"],
        )
    )
    report_ids = []
    for idx in range(1, 6):
        rid = f"agent_report_{idx}"
        report_ids.append(rid)
        assert store.write(
            SubconsciousChunk(
                chunk_id=rid,
                layer="semantic",
                content=f"Agent {idx} repeats: 250 partitions.",
                src="agent_inferred",
                base_trust=0.6,
                pipeline_id="pipe_kafka",
                written_by=f"agent_{idx}",
                caused_by="schema_reading_1",
                conditions=[f"source_event:evt_agent_{idx}"],
            )
        )

    scope = InsightScope(
        scope_id="pipe_kafka",
        policy_revision="pol-v1",
        visible_pipelines=("pipe_kafka",),
    )
    res = assess_support("claim_partitions_250", report_ids, scope, store=store)
    assert res.roots == ("schema_reading_1",)
    assert res.independent_count == 1
    assert res.status == "CORRELATED"
    assert res.incomplete is False
    assert res.collapsed_count == 4
    assert_no_raw_text(res.to_dict())


def test_two_independent_readings_and_shared_provider_warning() -> None:
    snap_distinct = build_two_independent_snapshot(shared_provider=False)
    res_distinct = assess_support("claim_ok", ["reading_alpha", "reading_beta"], snap_distinct)
    assert res_distinct.roots == ("reading_alpha", "reading_beta")
    assert res_distinct.independent_count == 2
    assert res_distinct.status == "INDEPENDENT"
    assert res_distinct.incomplete is False
    assert res_distinct.warnings == ()

    # Shared provider alone is only a warning; still 2 independent collection events.
    snap_shared = build_two_independent_snapshot(shared_provider=True)
    res_shared = assess_support("claim_ok", ["reading_alpha", "reading_beta"], snap_shared)
    assert res_shared.roots == ("reading_alpha", "reading_beta")
    assert res_shared.independent_count == 2
    assert res_shared.status == "INDEPENDENT"
    assert "shared_provider:telemetry_cli" in res_shared.warnings
    assert "shared_provider:telemetry_cli" in res_shared.reasons

    fixture = load_json_fixture("two_independent_sources.json")
    assert res_distinct.independent_count == fixture["expected"]["independent_count"]


def test_hidden_parent_is_indistinguishable_from_missing_parent(tmp_path: Path) -> None:
    # Store 1: parent exists in same pipeline, but is hidden by AccessFilter (unverified / low trust)
    store_hidden = SQLiteStore(tmp_path / "hidden.db")
    assert store_hidden.write(
        SubconsciousChunk(
            chunk_id="parent_x",
            layer="semantic",
            content="Restricted low-trust raw trace",
            src="agent_inferred",
            base_trust=0.35,
            verified=False,
            pipeline_id="public_pipe",
            written_by="sec",
        )
    )
    assert store_hidden.write(
        SubconsciousChunk(
            chunk_id="child_r",
            layer="semantic",
            content="Verified derived summary",
            src="tool_result",
            base_trust=0.90,
            verified=True,
            pipeline_id="public_pipe",
            evidence_id="parent_x",
            written_by="pub",
        )
    )

    # Store 2: parent actually missing
    store_missing = SQLiteStore(tmp_path / "missing.db")
    assert store_missing.write(
        SubconsciousChunk(
            chunk_id="child_r",
            layer="semantic",
            content="Verified derived summary",
            src="tool_result",
            base_trust=0.90,
            verified=True,
            pipeline_id="public_pipe",
            evidence_id="parent_x",
            written_by="pub",
        )
    )

    scope = InsightScope(
        scope_id="public_pipe",
        policy_revision="pol-v1",
        visible_pipelines=("public_pipe",),
        access_filter=AccessFilter(
            pipelines=frozenset({"public_pipe"}),
            min_trust=0.80,
            require_verified=True,
        ),
    )
    res_hidden = assess_support("claim_x", ["child_r"], scope, store=store_hidden)
    res_missing = assess_support("claim_x", ["child_r"], scope, store=store_missing)

    assert res_hidden == res_missing
    assert res_hidden.status == "UNKNOWN"
    assert res_hidden.incomplete is True
    assert "missing_ancestry" in res_hidden.reasons


def test_reordering_and_duplicates_change_no_count() -> None:
    snap = build_diamond_snapshot()
    base = assess_support("claim_diamond", ["diamond_top_a", "diamond_top_b"], snap)
    reordered = assess_support(
        "claim_diamond",
        ["diamond_top_b", "diamond_top_a", "diamond_top_b", "diamond_top_a", "diamond_top_a"],
        snap,
    )
    rng = random.Random(42)
    shuffled = ["diamond_top_a", "diamond_top_b", "diamond_top_a", "branch_left", "branch_right"]
    rng.shuffle(shuffled)
    mixed = assess_support("claim_diamond", shuffled, snap)

    assert base.roots == ("root_schema",)
    assert base.independent_count == 1
    assert base.status == "CORRELATED"
    assert reordered.roots == base.roots
    assert reordered.independent_count == base.independent_count
    assert reordered.status == base.status
    assert mixed.roots == base.roots
    assert mixed.independent_count == base.independent_count
    assert mixed.status == base.status


def test_synthetic_graphs_diamond_cycle_aliases_and_depth_limit() -> None:
    # Diamond
    diamond_fixture = load_json_fixture("diamond.json")
    d_res = assess_support("claim_d", ["diamond_top_a", "diamond_top_b"], build_diamond_snapshot())
    assert list(d_res.roots) == diamond_fixture["expected"]["roots"]
    assert d_res.status == diamond_fixture["expected"]["status"]

    # Cycle
    cycle_fixture = load_json_fixture("cycle.json")
    c_res = assess_support("claim_c", ["cyc_a", "cyc_b"], build_cycle_snapshot())
    assert c_res.status == cycle_fixture["expected"]["status"]
    assert c_res.incomplete is True
    assert cycle_fixture["expected"]["reason"] in c_res.reasons

    # Merged aliases
    alias_fixture = load_json_fixture("merged_aliases.json")
    a_res = assess_support(
        "claim_a", ["keeper_obs", "loser_obs_1", "loser_obs_2"], build_merged_aliases_snapshot()
    )
    assert list(a_res.roots) == alias_fixture["expected"]["roots"]
    assert a_res.independent_count == alias_fixture["expected"]["independent_count"]
    assert a_res.status == alias_fixture["expected"]["status"]

    # Depth limit -> UNKNOWN
    deep_res = assess_support(
        "claim_d", ["diamond_top_a", "diamond_top_b"], build_diamond_snapshot(), max_depth=1
    )
    assert deep_res.status == "UNKNOWN"
    assert deep_res.incomplete is True
    assert "max_depth_reached" in deep_res.reasons


def test_dissent_separated_from_support(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "dissent.db")
    for cid, ev, content in (
        ("claim_main", "evt_0", "Partitions set to 250"),
        ("supp_1", "evt_1", "Confirmed 250 partitions"),
        ("supp_2", "evt_2", "Independently confirmed 250"),
        ("diss_1", "evt_3", "Contradicted: actually 500 partitions"),
    ):
        assert store.write(
            SubconsciousChunk(
                chunk_id=cid,
                layer="semantic",
                content=content,
                src="tool_result",
                base_trust=0.9,
                verified=True,
                pipeline_id="pipe_d",
                conditions=[f"source_event:{ev}"],
            )
        )
    store.add_chunk_edges(
        [ChunkEdge(src_chunk_id="diss_1", dst_chunk_id="claim_main", edge_type="contradicts")]
    )
    scope = InsightScope(scope_id="pipe_d", policy_revision="pol-v1", visible_pipelines=("pipe_d",))
    res = assess_support("claim_main", ["supp_1", "supp_2", "diss_1"], scope, store=store)
    assert res.roots == ("supp_1", "supp_2")
    assert res.independent_count == 2
    assert res.dissent_ids == ("diss_1",)
    assert res.dissent_roots == ("diss_1",)
    assert res.status == "CONTESTED"
    assert "dissent_separated" in res.reasons


def test_policy_context_utc_and_cache_invalidation_boundaries() -> None:
    from ncp.insights.models import ensure_utc_datetime

    with pytest.raises(PolicyContextError):
        assess_support("c1", ["r1"], "pipe_only")
    with pytest.raises(PolicyContextError):
        assess_support("c1", ["r1"], {"scope_id": "pipe_only"})
    with pytest.raises(SnapshotValidationError):
        ensure_utc_datetime(datetime(2026, 12, 25, 12, 0, 0), "observed_at")
    with pytest.raises(ValueError, match="UTC"):
        Observation(id="o1", observed_at=datetime(2026, 12, 25, 12, 0, 0))  # naive rejected

    scope_a = InsightScope(
        scope_id="p1",
        policy_revision="pol-1",
        access_filter=AccessFilter(min_trust=0.5),
    )
    scope_b = InsightScope(
        scope_id="p1",
        policy_revision="pol-1",
        access_filter=AccessFilter(min_trust=0.9),
    )
    cache = AccessCheckedCache()
    cache.put("k1", scope_a, {"ok": True})
    assert cache.get("k1", scope_a) == {"ok": True}
    # Access rule change invalidates cached entry
    assert cache.get("k1", scope_b) is None


@pytest.mark.asyncio
async def test_async_assess_support_awaits_records_without_sync_driver(tmp_path: Path) -> None:
    backing = SQLiteStore(tmp_path / "async_sim.db")
    assert backing.write(
        SubconsciousChunk(
            chunk_id="r_a",
            layer="semantic",
            content="Obs A",
            src="tool_result",
            verified=True,
            pipeline_id="p_async",
            conditions=["source_event:evt_a"],
        )
    )
    assert backing.write(
        SubconsciousChunk(
            chunk_id="r_b",
            layer="semantic",
            content="Obs B",
            src="tool_result",
            verified=True,
            pipeline_id="p_async",
            conditions=["source_event:evt_b"],
        )
    )

    class AsyncOnlyStoreWrapper:
        """Simulates AsyncPgvectorStore: sync provenance methods raise NotImplementedError."""

        def get_chunk_records_by_ids(self, ids):  # pragma: no cover - must never be called
            raise NotImplementedError("sync driver forbidden in event loop")

        async def async_get_chunk_records_by_ids(self, ids):
            return backing.get_chunk_records_by_ids(ids)

        async def async_get_chunk_aliases_for(self, ids):
            return backing.get_chunk_aliases_for(ids)

        async def async_get_chunk_edges(self, chunk_ids, **kwargs):
            return backing.get_chunk_edges(chunk_ids, **kwargs)

    scope = InsightScope(
        scope_id="p_async", policy_revision="pol-v1", visible_pipelines=("p_async",)
    )
    res = await async_assess_support("claim_async", ["r_a", "r_b"], scope, store=AsyncOnlyStoreWrapper())
    assert res.independent_count == 2
    assert res.status == "INDEPENDENT"
