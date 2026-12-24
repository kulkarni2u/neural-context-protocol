"""Fail-ability of the benchmark gates and exactness of the provenance walk."""

from __future__ import annotations

import time
from pathlib import Path

import pytest

import ncp.benchmarks as benchmarks
import ncp.stores.sqlite as sqlite_module
from ncp.context_policy import AccessFilter
from ncp.provenance import explain_chunk
from ncp.stores.sqlite import SQLiteStore
from ncp.types import ChunkEdge, ConsolidationReport, SubconsciousChunk

# ---------------------------------------------------------------------------
# fanin_reduce gate
# ---------------------------------------------------------------------------


def _fanin(tmp_path: Path) -> dict:
    return benchmarks.run_fanin_reduce_benchmark(store_path=tmp_path / "fanin.db")


def _assert_only_failed(artifact: dict, condition: str) -> None:
    summary = artifact["summary"]
    assert [name for name, ok in summary["gate_checks"].items() if not ok] == [condition]
    assert summary["pass"] is False


def test_fanin_provenance_check_consolidates_real_clusters(tmp_path: Path) -> None:
    check = _fanin(tmp_path)["checks"]["provenance_integrity"]

    assert check == {"ok": True, "checked_clusters": 2, "merged_chunks": 3}


def test_fanin_fails_when_consolidation_boosts_keeper_trust(tmp_path, monkeypatch) -> None:
    original = SQLiteStore.consolidate

    def boosting(self, **kwargs):
        report = original(self, **kwargs)
        with self._connect() as connection:
            for entry in report.merge_log:
                connection.execute(
                    "UPDATE chunks SET base_trust = 1.0 WHERE chunk_id = ?", (entry["kept"],)
                )
        return report

    monkeypatch.setattr(SQLiteStore, "consolidate", boosting)

    _assert_only_failed(_fanin(tmp_path), "provenance_integrity")


def test_fanin_fails_when_consolidation_stops_isolating_scope(tmp_path, monkeypatch) -> None:
    def scope_blind(chunks):
        buckets: dict[tuple[str, str | None], list] = {}
        for chunk in chunks:
            buckets.setdefault((chunk.layer, chunk.pipeline_id), []).append(chunk)
        return [group for group in buckets.values() if len(group) > 1]

    monkeypatch.setattr(sqlite_module, "cluster_by_tags", scope_blind)

    _assert_only_failed(_fanin(tmp_path), "provenance_integrity")


def test_fanin_fails_when_nothing_is_consolidated(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(SQLiteStore, "consolidate", lambda self, **kwargs: ConsolidationReport())

    artifact = _fanin(tmp_path)

    assert artifact["checks"]["provenance_integrity"]["checked_clusters"] == 0
    _assert_only_failed(artifact, "provenance_integrity")


def test_fanin_fails_when_concurrent_writes_are_lost(tmp_path, monkeypatch) -> None:
    original = SQLiteStore.write

    def lossy(self, chunk, *args, **kwargs):
        if chunk.chunk_id.startswith("fanin_conc_") and chunk.chunk_id.endswith("_0"):
            return True
        return original(self, chunk, *args, **kwargs)

    monkeypatch.setattr(SQLiteStore, "write", lossy)

    _assert_only_failed(_fanin(tmp_path), "concurrency")


def test_fanin_fails_when_access_filter_is_ignored(tmp_path, monkeypatch) -> None:
    original = SQLiteStore.query

    def unfiltered(self, *args, **kwargs):
        kwargs.pop("access_filter", None)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(SQLiteStore, "query", unfiltered)

    artifact = _fanin(tmp_path)

    assert artifact["checks"]["scoped_retrieval"]["foreign_leaked"] is True
    _assert_only_failed(artifact, "scoped_retrieval")


def test_fanin_fails_when_scoped_check_has_no_positive_control(tmp_path, monkeypatch) -> None:
    original = SQLiteStore.query

    def always_filtered(self, *args, **kwargs):
        return [
            c for c in original(self, *args, **kwargs) if not c.chunk_id.startswith("fanin_foreign_")
        ]

    monkeypatch.setattr(SQLiteStore, "query", always_filtered)

    _assert_only_failed(_fanin(tmp_path), "scoped_retrieval")


@pytest.mark.parametrize(
    ("override", "condition"),
    [
        ({"reduced_tokens": 100}, "reduced_below_raw_dump"),
        ({"merged_count": 0}, "reducer_merged"),
        ({"wasted_duplicate_slots": 0}, "default_wastes_slots"),
        ({"concurrency_ok": False}, "concurrency"),
        ({"provenance_ok": False}, "provenance_integrity"),
        ({"scoped_retrieval_ok": False}, "scoped_retrieval"),
    ],
)
def test_fanin_each_gate_condition_can_fail(override: dict, condition: str) -> None:
    passing = {
        "raw_dump_tokens": 100,
        "reduced_tokens": 90,
        "merged_count": 1,
        "wasted_duplicate_slots": 1,
        "concurrency_ok": True,
        "provenance_ok": True,
        "scoped_retrieval_ok": True,
    }
    assert all(benchmarks._fanin_gate_checks(**passing).values())

    checks = benchmarks._fanin_gate_checks(**{**passing, **override})

    assert [name for name, ok in checks.items() if not ok] == [condition]


# ---------------------------------------------------------------------------
# explain_chunk
# ---------------------------------------------------------------------------


@pytest.fixture
def store(tmp_path: Path) -> SQLiteStore:
    return SQLiteStore(tmp_path / "prov.db")


def _write(store: SQLiteStore, chunk_id: str, **fields) -> None:
    fields.setdefault("content", f"fact {chunk_id} {chunk_id * 7}")
    fields.setdefault("layer", "semantic")
    fields.setdefault("src", "tool_result")
    fields.setdefault("pipeline_id", "p")
    fields.setdefault("base_trust", 0.8)
    assert store.write(SubconsciousChunk(chunk_id=chunk_id, **fields), allow_duplicate=True)


def _links(explanation) -> set[tuple[str, str, str]]:
    return {(x.src_chunk_id, x.dst_chunk_id, x.relation) for x in explanation.links}


def test_explain_max_depth_truncates_and_reports_it(store) -> None:
    for i in range(6):
        _write(store, f"n{i}", caused_by=f"n{i + 1}" if i < 5 else None)

    cut = explain_chunk(store, "n0", max_depth=2)
    full = explain_chunk(store, "n0", max_depth=5)

    assert [(n.chunk_id, n.depth) for n in cut.nodes] == [("n0", 0), ("n1", 1), ("n2", 2)]
    assert cut.max_depth_reached is True
    assert [n.chunk_id for n in full.nodes] == [f"n{i}" for i in range(6)]
    assert full.max_depth_reached is False
    assert full.root_sources == ["n5"]


def test_explain_cycles_ignore_contradicts_and_diamonds(store) -> None:
    _write(store, "top", source_refs=["left", "right"])
    _write(store, "left", source_refs=["base"])
    _write(store, "right", source_refs=["base"])
    _write(store, "base")
    store.add_chunk_edges(
        [
            ChunkEdge(src_chunk_id="left", dst_chunk_id="right", edge_type="contradicts", created_by="t"),
            ChunkEdge(src_chunk_id="right", dst_chunk_id="left", edge_type="contradicts", created_by="t"),
        ]
    )
    _write(store, "loop_a", caused_by="loop_b")
    _write(store, "loop_b", caused_by="loop_a")

    diamond = explain_chunk(store, "top")

    assert diamond.cycle_detected is False
    assert diamond.root_sources == ["base"]
    assert explain_chunk(store, "loop_a").cycle_detected is True


def test_explain_walks_raw_ref_supersedes_and_source_ref(store) -> None:
    _write(store, "raw")
    _write(store, "old")
    _write(store, "ref")
    _write(store, "root", raw_ref="raw", supersedes="old", source_refs=["ref"])
    with store._connect() as connection:
        # Drop the typed edges so only the chunk's own fields can drive the walk.
        connection.execute("DELETE FROM chunk_edges")

    explanation = explain_chunk(store, "root")

    assert _links(explanation) == {
        ("root", "raw", "raw_ref"),
        ("root", "old", "supersedes"),
        ("root", "ref", "source_ref"),
    }
    assert explanation.root_sources == ["old", "raw", "ref"]


def test_explain_walks_alias_to_its_keeper(store) -> None:
    _write(store, "alias_src")
    _write(store, "alias_dst")
    with store._connect() as connection:
        connection.execute(
            "INSERT INTO chunk_aliases (alias_id, target_id, reason, pipeline_id, created_at)"
            " VALUES ('alias_src', 'alias_dst', 'equivalent_consolidation', 'p', ?)",
            (time.time(),),
        )

    explanation = explain_chunk(store, "alias_src")

    assert ("alias_src", "alias_dst", "aliased_to") in _links(explanation)
    assert explanation.nodes[0].aliased_to == "alias_dst"


def test_explain_flags_tombstoned_source(store) -> None:
    _write(store, "gone")
    _write(store, "child", source_refs=["gone"])
    with store._connect() as connection:
        connection.execute(
            "INSERT INTO tombstones (chunk_id, forward_ref, tombstoned_at, expires_at)"
            " VALUES ('gone', NULL, ?, ?)",
            (time.time(), time.time() + 3600),
        )

    explanation = explain_chunk(store, "child")

    node = next(n for n in explanation.nodes if n.chunk_id == "gone")
    assert node.tombstoned is True
    assert "tombstoned" in node.flags
    assert explanation.has_tombstoned_source is True


def test_explain_flags_expired_source_relative_to_now(store) -> None:
    expiry = time.time() + 3600
    _write(store, "short_lived", expiry=expiry)
    _write(store, "child", source_refs=["short_lived"])

    assert explain_chunk(store, "child").has_expired_source is False
    assert explain_chunk(store, "child", now=expiry + 1).has_expired_source is True


@pytest.mark.parametrize(("src", "dst"), [("claim", "other"), ("other", "claim")])
def test_explain_reports_contradiction_in_either_direction(store, src, dst) -> None:
    _write(store, "claim")
    _write(store, "other")
    store.add_chunk_edges(
        [ChunkEdge(src_chunk_id=src, dst_chunk_id=dst, edge_type="contradicts", created_by="t")]
    )

    explanation = explain_chunk(store, "claim")

    assert explanation.root_contradicted is True
    assert explanation.nodes[0].contradicted_by == ("other",)


def test_explain_hides_chunk_rejected_by_access_filter(store) -> None:
    _write(store, "secret")

    hidden = explain_chunk(store, "secret", access_filter=AccessFilter(pipelines=frozenset({"x"})))

    assert hidden.found is False
    assert hidden.nodes[0].base_trust is None
