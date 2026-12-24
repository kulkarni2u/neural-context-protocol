"""Round-2 review regressions: MCP fetch/visibility, failure eval, provenance, CLI."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from ncp.cli import main
from ncp.config import load_config
from ncp.eval import classify_outcome_failure
from ncp.mcp.server import _handle_request, make_handlers
from ncp.principals import Principal, ToolAuthorizer
from ncp.provenance import explain_chunk
from ncp.skill_cache import cache_skill
from ncp.stores.sqlite import SQLiteStore
from ncp.types import ChunkEdge, OutcomeRecord, SubconsciousChunk

ALICE = Principal("alice", "alice", frozenset({"mine"}), frozenset())


def _config(tmp_path: Path, toml: str = "") -> Any:
    (tmp_path / ".ncp").mkdir(exist_ok=True)
    (tmp_path / ".ncp" / "config.toml").write_text('[store]\ntype = "sqlite"\n' + toml, encoding="utf-8")
    return load_config(cwd=tmp_path)


def _chunk(chunk_id: str, content: str = "", **kwargs: Any) -> SubconsciousChunk:
    fields: dict[str, Any] = {
        "layer": "semantic",
        "src": "tool_result",
        "pipeline_id": "p",
        "base_trust": 0.8,
        "content": content or f"claim {chunk_id} about rollout",
    }
    fields.update(kwargs)
    return SubconsciousChunk(chunk_id=chunk_id, **fields)


def _store(tmp_path: Path, *chunks: SubconsciousChunk) -> SQLiteStore:
    store = SQLiteStore(tmp_path / "ncp.db")
    for chunk in chunks:
        assert store.write(chunk, allow_duplicate=True)
    return store


def _rpc(handlers: Any, tool: str, args: dict[str, Any], store: Any = None) -> dict[str, Any]:
    """One tools/call; authorized as ALICE when ``store`` is given."""
    request = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool, "arguments": args}}
    response = _handle_request(
        request,
        handlers,
        principal=None if store is None else ALICE,
        authorizer=None if store is None else ToolAuthorizer(store),
    )
    return json.loads(response)


def _result(response: dict[str, Any]) -> Any:
    assert "error" not in response, response
    return json.loads(response["result"]["content"][0]["text"])


def _context_args(**kwargs: Any) -> dict[str, Any]:
    return {"agent_id": "x", "role": "r", "task": "alpha_task", "slot": "s", "intent": "review", **kwargs}


def _category(store: SQLiteStore, chunk_id: str, **kwargs: Any) -> str:
    outcome = OutcomeRecord(outcome_id="o", chunk_ids=[chunk_id], success=False)
    return classify_outcome_failure(outcome, store, **kwargs).category


# -- fetch budget -------------------------------------------------------------


def test_identityless_fetch_resets_each_turn(tmp_path: Path) -> None:
    store = _store(tmp_path, _chunk("m", "alpha beta gamma"))
    handlers = make_handlers(store, config=_config(tmp_path))
    for _ in range(5):
        _result(_rpc(handlers, "ncp_get_context", _context_args(pipeline_id="p", session_id="mine")))
        _result(_rpc(handlers, "ncp_fetch", {"query": "alpha"}))


def test_principal_budget_is_per_turn_whatever_session_id_it_sends(tmp_path: Path) -> None:
    store = _store(tmp_path)
    handlers = make_handlers(store, config=_config(tmp_path))
    _result(_rpc(handlers, "ncp_get_context", _context_args(agent_id="alice", pipeline_id="mine"), store))
    for i in range(3):
        _result(_rpc(handlers, "ncp_fetch", {"query": "q", "pipeline_id": "mine", "session_id": f"s{i}"}, store))
    refused = _rpc(handlers, "ncp_fetch", {"query": "q", "pipeline_id": "mine", "session_id": "new"}, store)
    assert "limit reached" in refused["error"]["message"]


# -- existence oracles --------------------------------------------------------


def _same_response(tmp_path: Path, tool: str, args: Any) -> None:
    seen = []
    for index, target in enumerate(("victim", "nosuch")):
        root = tmp_path / str(index)
        root.mkdir()
        store = _store(root, _chunk("victim", pipeline_id="secret"))
        handlers = make_handlers(store, config=_config(root))
        response = _rpc(handlers, tool, args(target), store)
        text = json.dumps(response).replace(target, "ID")
        if "result" in response:
            data = _result(response)
            text = json.dumps({k: v for k, v in data.items() if k not in ("chunk_id", "decision_id")})
        seen.append(text)
    assert seen[0] == seen[1]


def test_record_decision_caused_by_hidden_matches_unknown(tmp_path: Path) -> None:
    _same_response(
        tmp_path,
        "ncp_record_decision",
        lambda t: {"decision": "d", "rationale": "r", "pipeline_id": "mine", "caused_by": t},
    )


def test_post_turn_result_ref_hidden_matches_unknown(tmp_path: Path) -> None:
    _same_response(
        tmp_path,
        "ncp_post_turn",
        lambda t: {
            "pipeline_id": "mine", "result_summary": "s", "result_ref": t,
            "task": "t", "role": "r", "slot": "s", "intent": "i",
        },
    )


def test_visible_pipelines_argument_is_stripped_without_authorizer(tmp_path: Path) -> None:
    store = _store(tmp_path, _chunk("c", pipeline_id="p"))
    handlers = make_handlers(store, config=_config(tmp_path))
    data = _result(_rpc(handlers, "ncp_explain_chunk", {"chunk_id": "c", "_visible_pipelines": []}))
    assert data["found"] is True


# -- failure classification ---------------------------------------------------


def test_healthy_filtered_chunk_ignores_raw_ref(tmp_path: Path) -> None:
    store = _store(tmp_path, _chunk("raw1", base_trust=0.1), _chunk("f1", raw_ref="raw1"))
    assert _category(store, "f1") == "unattributed_failure"


def test_healthy_correction_ignores_superseded_target(tmp_path: Path) -> None:
    store = _store(tmp_path, _chunk("old", base_trust=0.1))
    assert store.write(_chunk("new", src="user_verified", supersedes="old"), allow_duplicate=True)
    store.supersede("old", "new")
    assert _category(store, "new") == "unattributed_failure"


def test_healthy_free_form_refs_are_not_missing_chunks(tmp_path: Path) -> None:
    store = _store(
        tmp_path,
        _chunk("d", source_refs=["tests/test_x.py", "https://ci/run/1"]),
        _chunk("e", evidence_id="log-123"),
    )
    assert _category(store, "d") == "unattributed_failure"
    assert _category(store, "e") == "unattributed_failure"


def test_contradicts_counts_only_against_the_contradicted_side(tmp_path: Path) -> None:
    store = _store(tmp_path, _chunk("new"), _chunk("old"))
    store.add_chunk_edges(
        [ChunkEdge(src_chunk_id="new", dst_chunk_id="old", edge_type="contradicts", created_by="r")]
    )
    assert _category(store, "new") == "unattributed_failure"
    assert _category(store, "old") == "contradicted_source"
    assert _category(store, "new") == "unattributed_failure"


def test_contradicted_ancestor(tmp_path: Path) -> None:
    store = _store(tmp_path, _chunk("anc"), _chunk("child", caused_by="anc"), _chunk("rebuttal"))
    store.add_chunk_edges(
        [ChunkEdge(src_chunk_id="rebuttal", dst_chunk_id="anc", edge_type="contradicts", created_by="r")]
    )
    assert _category(store, "child") == "contradicted_source"


@pytest.mark.parametrize(
    "refs", [{"caused_by": "gone"}, {"evidence_id": "sub_0123456789ab"}, {"source_refs": ["sub_0123456789ab"]}]
)
def test_missing_source(tmp_path: Path, refs: dict[str, Any]) -> None:
    store = _store(tmp_path, _chunk("child", **refs))
    assert _category(store, "child") == "missing_source"


def test_tombstoned_source_with_free_form_id(tmp_path: Path) -> None:
    store = _store(tmp_path, _chunk("src-note"), _chunk("child", source_refs=["src-note"]))
    store.tombstone("src-note")
    assert _category(store, "child") == "missing_source"


def test_expired_and_superseded_ancestors(tmp_path: Path) -> None:
    now = time.time()
    store = _store(
        tmp_path,
        _chunk("ttl", expiry=now + 30),
        _chunk("on_ttl", evidence_id="ttl"),
        _chunk("stale"),
        _chunk("fix"),
        _chunk("on_stale", caused_by="stale"),
    )
    assert store.supersede("stale", "fix")
    assert _category(store, "on_ttl", now=now + 60) == "expired_or_superseded_source"
    assert _category(store, "on_stale") == "expired_or_superseded_source"


def test_truncated_lineage_is_reported(tmp_path: Path) -> None:
    chain = [_chunk(f"n{i}", caused_by=f"n{i + 1}" if i < 39 else None) for i in range(40)]
    store = _store(tmp_path, *chain)
    outcome = OutcomeRecord(outcome_id="o", chunk_ids=["n0"], success=False)
    assert "deeper ancestors were not checked" in classify_outcome_failure(outcome, store).detail


# -- consolidation aliases ----------------------------------------------------


def _consolidated(tmp_path: Path) -> tuple[SQLiteStore, str, str]:
    body = "the deploy pipeline uses canary rollout with five percent traffic"
    store = _store(
        tmp_path,
        _chunk("k1", body, base_trust=0.9, conditions=["topic:deploy"]),
        _chunk("k2", body + " today", base_trust=0.7, conditions=["topic:deploy"]),
    )
    merge = store.consolidate(pipeline_id="p", similarity_threshold=0.5).merge_log[0]
    return store, merge["kept"], merge["merged"][0]


@pytest.mark.parametrize("tombstone_reaped", [False, True])
def test_explain_follows_consolidation_alias(tmp_path: Path, tombstone_reaped: bool) -> None:
    store, keeper, loser = _consolidated(tmp_path)
    if tombstone_reaped:
        with store._connect() as connection:
            connection.execute("DELETE FROM tombstones")
    for chunk_id, other in ((keeper, loser), (loser, keeper)):
        exp = explain_chunk(store, chunk_id, max_depth=0 if chunk_id == loser else 8)
        assert exp.found is True
        assert not (exp.has_missing_source or exp.has_tombstoned_source or exp.cycle_detected)
        assert other in {node.chunk_id for node in exp.nodes}
        assert _category(store, chunk_id) == "unattributed_failure"
    assert explain_chunk(store, loser).root_sources == [keeper]
    assert explain_chunk(store, keeper).root_sources == []

    hidden = explain_chunk(store, loser, visible_pipelines=["other"]).to_dict()
    absent = explain_chunk(store, "nope", visible_pipelines=["other"]).to_dict()
    assert json.dumps(hidden).replace(loser, "ID") == json.dumps(absent).replace("nope", "ID")


def test_evidence_naming_a_merged_loser_is_not_missing(tmp_path: Path) -> None:
    store, _keeper, loser = _consolidated(tmp_path)
    assert store.write(_chunk("child", "unrelated follow-up", evidence_id=loser))
    assert _category(store, "child") == "unattributed_failure"


# -- CLI text output ----------------------------------------------------------


def test_cli_explain_chunk_prints_markup_like_values_verbatim(tmp_path: Path) -> None:
    _config(tmp_path)
    runner = CliRunner()
    hostile = "c[/x][bold]:smile:\x1b[31m"
    result = runner.invoke(main, ["explain", "--cwd", str(tmp_path), "--chunk", hostile])
    assert result.exit_code == 0, result.output
    assert "chunk_id=c[/x][bold]:smile:\\x1b[31m" in result.output
    assert "[missing]" in result.output
    for field in ("root_contradicted=False", "cycle_detected=False", "max_depth_reached=False"):
        assert field in result.output


# -- ncp_skill context policy -------------------------------------------------


def test_skill_tool_applies_context_policy(tmp_path: Path) -> None:
    cfg = _config(
        tmp_path,
        "[skill_cache]\nenabled = true\n"
        "[context_policies.strict]\nversion = 1\n[context_policies.strict.access]\nmin_trust = 0.99\n"
        "[context_policies.open]\nversion = 1\n[context_policies.open.access]\nmin_trust = 0.0\n",
    )
    store = _store(tmp_path)
    cache_skill(
        "# Rollback\nDatabase migration rollback checklist.",
        skill_id="team/demo", store=store, config=cfg, registered_by="user",
    )
    handlers = make_handlers(store, config=cfg)

    def call(action: str, policy: str, **kwargs: Any) -> Any:
        return _result(_rpc(handlers, "ncp_skill", {"action": action, "context_policy": policy, **kwargs}))

    assert [s["skill_id"] for s in call("list", "open")["skills"]] == ["team/demo"]
    assert call("list", "strict")["skills"] == []
    assert "Rollback" in call("get", "open", skill_id="team/demo")["result"]
    assert "not_found" in call("get", "strict", skill_id="team/demo")["result"]
    recall = {"query": "database migration rollback checklist", "session_id": "r"}
    assert "Rollback" in call("recall", "open", **recall)["result"]
    assert call("recall", "strict", **recall)["result"] == "ncp_skill:no_results"
