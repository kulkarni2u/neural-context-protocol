"""Targeted regression tests for Nirnaya auth/redaction/clamping/CLI fixes."""

from __future__ import annotations

import time
from pathlib import Path
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from ncp.cli import main as cli_main
from ncp.context_policy import AccessFilter
from ncp.decisions import SchemaRegistry, persist_decision_record
from ncp.principals import (
    LOOKUP_SCOPED_TOOLS,
    AuthorizationError,
    Principal,
    ToolAuthorizer,
)
from ncp.provenance import explain_chunk
from ncp.skill_cache import (
    _MANIFEST_SECTION_INDEX,
    _section_chunk_id,
    cache_skill,
    latest_registered_skill,
    latest_skill,
    list_skills,
    registered_skill_info,
)
from ncp.stores.sqlite import SQLiteStore
from ncp.types import ChunkEdge, DecisionRecord, SubconsciousChunk


def _p(
    *,
    name: str = "alice",
    agent_id: str | None = "alice",
    pipelines: set[str] | None = None,
    caps: set[str] | None = None,
) -> Principal:
    return Principal(
        name=name,
        agent_id=agent_id,
        pipelines=None if pipelines is None else frozenset(pipelines),
        capabilities=frozenset(caps or ()),
    )


def _chunk(
    chunk_id: str,
    *,
    by: str = "alice",
    pipeline_id: str | None = "p1",
    scope: str = "pipeline",
    src: str = "tool_result",
    base_trust: float = 0.80,
    caused_by: str | None = None,
    content: str | None = None,
) -> SubconsciousChunk:
    return SubconsciousChunk(
        chunk_id=chunk_id,
        layer="semantic",
        content=content if content is not None else f"unique body for {chunk_id}",
        src=src,  # type: ignore[arg-type]
        written_by=by,
        pipeline_id=pipeline_id,
        scope=scope,  # type: ignore[arg-type]
        base_trust=base_trust,
        caused_by=caused_by,
    )


# ── 1. SkillInfo.manifest_chunk_id ───────────────────────────────────────────


def test_skill_info_exposes_manifest_chunk_id(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    content = "Always verify invariants before writing output. " * 10
    res = cache_skill(content, skill_id="acme/auth_skill", store=store, registered_by="user")
    expected_id = _section_chunk_id("acme/auth_skill", res.content_hash, _MANIFEST_SECTION_INDEX)

    info_latest = latest_skill("acme/auth_skill", store=store)
    assert info_latest is not None
    assert info_latest.manifest_chunk_id == expected_id

    info_reg = latest_registered_skill("acme/auth_skill", store=store)
    assert info_reg is not None
    assert info_reg.manifest_chunk_id == expected_id

    info_exact = registered_skill_info("acme/auth_skill", res.content_hash, store=store)
    assert info_exact is not None
    assert info_exact.manifest_chunk_id == expected_id

    listed = list_skills(store=store)
    assert len(listed) == 1
    assert listed[0].manifest_chunk_id == expected_id

    recs = store.get_chunk_records_by_ids([expected_id])
    assert recs[expected_id]["chunk"] is not None


def test_skill_info_pipeline_scoped_manifest_chunk_id(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    res = cache_skill("Private workflow rule. " * 10, skill_id="acme/priv", store=store, pipeline_id="p1")
    expected_id = _section_chunk_id("acme/priv", res.content_hash, _MANIFEST_SECTION_INDEX, pipeline_id="p1")

    info = latest_skill("acme/priv", store=store, pipeline_id="p1")
    assert info is not None
    assert info.manifest_chunk_id == expected_id


# ── 2. ToolAuthorizer gaps ───────────────────────────────────────────────────


def test_explain_chunk_registered_in_lookup_scoped_tools() -> None:
    assert "ncp_explain_chunk" in LOOKUP_SCOPED_TOOLS


def test_explain_chunk_auth_blocks_foreign_and_allows_own_or_global(tmp_path: Path) -> None:
    import sqlite3

    store = SQLiteStore(tmp_path / "ncp.db")
    store.write(_chunk("c_p1", pipeline_id="p1"))
    store.write(_chunk("c_p2", pipeline_id="p2"))
    store.write(_chunk("c_global", pipeline_id=None, scope="global"))
    store.write(
        SubconsciousChunk(
            chunk_id="c_p2_expired",
            layer="semantic",
            content="expired foreign chunk",
            src="tool_result",
            written_by="bob",
            pipeline_id="p2",
            expiry=time.time() + 3600,
        )
    )
    with sqlite3.connect(tmp_path / "ncp.db") as conn:
        conn.execute("UPDATE chunks SET expiry = ? WHERE chunk_id = ?", (time.time() - 60, "c_p2_expired"))

    auth = ToolAuthorizer(store)
    limited = _p(pipelines={"p1"})
    unrestricted = _p(pipelines=None)

    auth.check_call(limited, "ncp_explain_chunk", {"chunk_id": "c_p1"})
    auth.check_call(limited, "ncp_explain_chunk", {"chunk_id": "c_global"})
    auth.check_call(unrestricted, "ncp_explain_chunk", {"chunk_id": "c_p2"})

    with pytest.raises(AuthorizationError):
        auth.check_call(limited, "ncp_explain_chunk", {"chunk_id": "c_p2"})
    with pytest.raises(AuthorizationError):
        auth.check_call(limited, "ncp_explain_chunk", {"chunk_id": "c_p2_expired"})


def test_explain_chunk_filter_result_redacts_foreign_nodes_and_contradicts(tmp_path: Path) -> None:
    import sqlite3

    store = SQLiteStore(tmp_path / "ncp.db")
    assert store.write(_chunk("deep_p2", by="bob", pipeline_id="p2"))
    assert store.write(_chunk("mid_p2", by="bob", pipeline_id="p2", caused_by="deep_p2"))
    assert store.write(_chunk("contra_p2", by="bob", pipeline_id="p2"))
    assert store.write(_chunk("contra_p1", by="alice", pipeline_id="p1"))
    assert store.write(_chunk("root_p1", by="alice", pipeline_id="p1"))
    # Seed legacy cross-pipeline links directly so we test filter_result even
    # when a store holds pre-existing cross-pipeline references.
    with sqlite3.connect(tmp_path / "ncp.db") as conn:
        conn.execute("UPDATE chunks SET caused_by = ? WHERE chunk_id = ?", ("mid_p2", "root_p1"))
        conn.execute(
            "INSERT INTO chunk_edges (edge_id, src_chunk_id, dst_chunk_id, edge_type, weight, created_at, created_by) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            ("edge_legacy_contra", "contra_p2", "root_p1", "contradicts", 1.0, time.time(), "bob"),
        )
    store.add_chunk_edges([
        ChunkEdge(src_chunk_id="contra_p1", dst_chunk_id="root_p1", edge_type="contradicts", created_by="alice"),
    ])

    auth = ToolAuthorizer(store)
    limited = _p(pipelines={"p1"})

    raw_foreign_root = explain_chunk(store, "mid_p2").to_dict()
    filtered_root = auth.filter_result(limited, "ncp_explain_chunk", raw_foreign_root)
    assert filtered_root["found"] is False  # type: ignore[index]
    assert filtered_root["nodes"] == []  # type: ignore[index]
    assert filtered_root["links"] == []  # type: ignore[index]

    raw = explain_chunk(store, "root_p1").to_dict()
    filtered = auth.filter_result(limited, "ncp_explain_chunk", raw)
    assert isinstance(filtered, dict)
    nodes_by_id = {n["chunk_id"]: n for n in filtered["nodes"]}
    assert nodes_by_id["root_p1"]["exists"] is True
    assert nodes_by_id["root_p1"]["contradicted_by"] == ["contra_p1"]
    assert filtered["root_contradicted"] is True
    # Foreign ancestor is redacted with no existence oracle.
    assert nodes_by_id["mid_p2"]["redacted"] is True
    assert nodes_by_id["mid_p2"]["exists"] is False
    assert nodes_by_id["mid_p2"]["base_trust"] is None
    assert nodes_by_id["mid_p2"]["tombstoned"] is False
    assert nodes_by_id["mid_p2"]["contradicted_by"] == []
    assert nodes_by_id["mid_p2"]["aliased_to"] is None
    # Subgraph behind blocked node is pruned.
    assert "deep_p2" not in nodes_by_id
    assert "contra_p2" not in nodes_by_id
    assert filtered["has_redacted_source"] is True


def test_write_memory_edges_authorization(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    store.write(_chunk("alice_p1", by="alice", pipeline_id="p1"))
    store.write(_chunk("bob_p1", by="bob", pipeline_id="p1"))
    store.write(_chunk("alice_p2", by="alice", pipeline_id="p2"))
    store.write(_chunk("bob_p2", by="bob", pipeline_id="p2"))
    store.write(_chunk("global_ref", by="sys", pipeline_id=None, scope="global"))

    auth = ToolAuthorizer(store)
    alice = _p(name="alice", agent_id="alice", pipelines={"p1"})

    # Own chunk in allowed pipeline passes supersedes.
    auth.check_call(
        alice,
        "ncp_write_memory",
        {"pipeline_id": "p1", "content": "x", "layer": "semantic", "src": "tool_result",
         "edges": [{"dst": "alice_p1", "type": "supersedes"}]},
    )
    # Foreign author supersedes fails.
    with pytest.raises(AuthorizationError):
        auth.check_call(
            alice,
            "ncp_write_memory",
            {"pipeline_id": "p1", "content": "x", "layer": "semantic", "src": "tool_result",
             "edges": [{"dst": "bob_p1", "type": "supersedes"}]},
        )
    # Own author supersedes in foreign pipeline fails.
    with pytest.raises(AuthorizationError):
        auth.check_call(
            alice,
            "ncp_write_memory",
            {"pipeline_id": "p1", "content": "x", "layer": "semantic", "src": "tool_result",
             "edges": [{"dst": "alice_p2", "type": "supersedes"}]},
        )

    # Foreign pipeline dst fails for contradicts, caused_by, derived_from.
    for edge_type in ("contradicts", "caused_by", "derived_from"):
        with pytest.raises(AuthorizationError):
            auth.check_call(
                alice,
                "ncp_write_memory",
                {"pipeline_id": "p1", "content": "x", "layer": "semantic", "src": "tool_result",
                 "edges": [{"dst": "bob_p2", "type": edge_type}]},
            )
        # Allowed pipeline dst passes.
        auth.check_call(
            alice,
            "ncp_write_memory",
            {"pipeline_id": "p1", "content": "x", "layer": "semantic", "src": "tool_result",
             "edges": [{"dst": "alice_p1", "type": edge_type}]},
        )

    # contradicts against global chunk is denied for pipeline-limited principal.
    with pytest.raises(AuthorizationError):
        auth.check_call(
            alice,
            "ncp_write_memory",
            {"pipeline_id": "p1", "content": "x", "layer": "semantic", "src": "tool_result",
             "edges": [{"dst": "global_ref", "type": "contradicts"}]},
        )
    # caused_by / derived_from from global chunk is allowed.
    for edge_type in ("caused_by", "derived_from"):
        auth.check_call(
            alice,
            "ncp_write_memory",
            {"pipeline_id": "p1", "content": "x", "layer": "semantic", "src": "tool_result",
             "edges": [{"dst": "global_ref", "type": edge_type}]},
        )


# ── 3. explain_chunk redaction hardening ─────────────────────────────────────


def test_explain_chunk_redaction_hides_existence_and_unauthorized_contradicts(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    store.write(
        SubconsciousChunk(
            chunk_id="high_root",
            layer="semantic",
            content="high trust grounded claim",
            src="user_verified",
            written_by="alice",
            pipeline_id="p1",
            base_trust=0.90,
            evidence_id="low_src",
        )
    )
    store.write(_chunk("low_src", pipeline_id="p1", base_trust=0.30, src="agent_inferred"))
    store.write(_chunk("low_contra_in", pipeline_id="p1", base_trust=0.25, src="agent_inferred"))
    store.write(_chunk("low_contra_out", pipeline_id="p1", base_trust=0.25, src="agent_inferred"))
    store.write(_chunk("high_contra_ok", pipeline_id="p1", base_trust=0.90, src="user_verified"))

    store.add_chunk_edges([
        ChunkEdge(src_chunk_id="low_contra_in", dst_chunk_id="high_root", edge_type="contradicts", created_by="a"),
        ChunkEdge(src_chunk_id="high_root", dst_chunk_id="low_contra_out", edge_type="contradicts", created_by="a"),
        ChunkEdge(src_chunk_id="high_contra_ok", dst_chunk_id="high_root", edge_type="contradicts", created_by="a"),
    ])

    af = AccessFilter(min_trust=0.80)

    # Redacted root: no existence oracle.
    root_redacted = explain_chunk(store, "low_src", access_filter=af).to_dict()
    assert root_redacted["found"] is False
    node = root_redacted["nodes"][0]
    assert node["redacted"] is True
    assert node["exists"] is False
    assert node["tombstoned"] is False
    assert node["base_trust"] is None
    assert node["contradicted_by"] == []
    assert node["aliased_to"] is None

    # Allowed root: redacted source has exists=False, unauthorized contradicts neighbors stripped.
    exp = explain_chunk(store, "high_root", access_filter=af).to_dict()
    assert exp["found"] is True
    assert exp["has_redacted_source"] is True
    assert exp["has_missing_source"] is True

    by_id = {n["chunk_id"]: n for n in exp["nodes"]}
    assert by_id["low_src"]["redacted"] is True
    assert by_id["low_src"]["exists"] is False
    assert by_id["high_root"]["contradicted_by"] == ["high_contra_ok"]
    assert "low_contra_in" not in by_id
    assert "low_contra_out" not in by_id
    for lnk in exp["links"]:
        assert lnk["dst_chunk_id"] not in {"low_contra_in", "low_contra_out"}


# ── 4. Derivation clamping hardening ─────────────────────────────────────────


def test_persist_decision_record_caps_mirror_trust_and_clamps_cross_pipeline(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    registry = SchemaRegistry.load()

    # Case A: high confidence with no sources is still capped at tool_result ceiling (0.80).
    d_high = DecisionRecord(
        schema_id="ncp.slot.binary",
        slot="deploy",
        state_hash="hash_a",
        choice=True,
        confidence=0.98,
        agent_id="alice",
        pipeline_id="p1",
        chunk_ids=[],
    )
    assert persist_decision_record(d_high, store=store, registry=registry, dual_write_chunks=True)
    listed = store.list_chunks(pipeline_id="p1", layer="reasoning_trace")["chunks"]
    assert len(listed) == 1
    assert listed[0]["base_trust"] == pytest.approx(0.80)  # type: ignore[index]

    # Case B: cross-pipeline low-trust source clamps mirror base_trust.
    store.write(_chunk("low_p_other", pipeline_id="p_other", src="agent_inferred", base_trust=0.30))
    d_cross = DecisionRecord(
        schema_id="ncp.slot.binary",
        slot="rollback",
        state_hash="hash_b",
        choice=False,
        confidence=0.95,
        agent_id="alice",
        pipeline_id="p2",
        chunk_ids=["low_p_other"],
    )
    assert persist_decision_record(
        d_cross,
        store=store,
        registry=registry,
        dual_write_chunks=True,
    )
    listed_p2 = store.list_chunks(pipeline_id="p2", layer="reasoning_trace")["chunks"]
    assert len(listed_p2) == 1
    assert listed_p2[0]["base_trust"] == pytest.approx(0.30)  # type: ignore[index]


# ── 5. CLI Postgres reporting crash ──────────────────────────────────────────


def test_cli_precedents_and_trust_drift_handle_not_implemented_cleanly(tmp_path: Path) -> None:
    from ncp.config import NCPConfig
    from ncp.stores.base import BaseStore

    class _StubBackend:
        query_precedents = BaseStore.query_precedents
        query_decisions = BaseStore.query_decisions
        trust_drift_data = BaseStore.trust_drift_data

    fake_cfg = NCPConfig({"store": {"type": "pgvector"}}, project_root=tmp_path)
    stub = _StubBackend()
    runner = CliRunner()

    with (
        patch("ncp.cli.ncp.configure", return_value=fake_cfg),
        patch("ncp.cli._resolve_runtime_store", return_value=stub),
    ):
        res_prec = runner.invoke(cli_main, ["precedents", "retry", "--cwd", str(tmp_path)])
        assert res_prec.exit_code != 0
        assert res_prec.exception is None or isinstance(res_prec.exception, SystemExit)
        assert "pgvector" in res_prec.output
        assert "not supported" in res_prec.output

        res_typed = runner.invoke(cli_main, ["precedents", "--schema-id", "ncp.slot.binary", "--cwd", str(tmp_path)])
        assert res_typed.exit_code != 0
        assert res_typed.exception is None or isinstance(res_typed.exception, SystemExit)
        assert "pgvector" in res_typed.output
        assert "not supported" in res_typed.output

        res_drift = runner.invoke(cli_main, ["trust-drift", "--cwd", str(tmp_path)])
        assert res_drift.exit_code != 0
        assert res_drift.exception is None or isinstance(res_drift.exception, SystemExit)
        assert "pgvector" in res_drift.output
        assert "not supported" in res_drift.output
