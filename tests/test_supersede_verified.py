"""An unverified write must not replace a human-verified chunk."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from ncp.mcp.server import _handle_request, make_handlers
from ncp.stores.sqlite import SQLiteStore
from ncp.types import SubconsciousChunk

_TUESDAY = "Deploys for the billing service happen on Tuesday."
_MONDAY = "Deploys for the billing service happen on Monday."


def _call(handlers: object, name: str, arguments: dict) -> dict:
    request = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": arguments}}
    response = json.loads(_handle_request(request, handlers))
    return json.loads(response["result"]["content"][0]["text"])


def _write(handlers: object, chunk_id: str, src: str, content: str, **extra: object) -> dict:
    return _call(handlers, "ncp_write_memory", {
        "chunk_id": chunk_id, "layer": "semantic", "src": src, "content": content,
        "written_by": "agent_a", "pipeline_id": "p1", **extra,
    })


def _context(handlers: object) -> str:
    return _call(handlers, "ncp_get_context", {
        "pipeline_id": "p1", "agent_id": "reader", "role": "worker",
        "task": "billing_deploys", "slot": "s", "intent": "answer",
    })["context"]


@pytest.mark.parametrize("via_edge", [False, True])
def test_unverified_write_cannot_replace_verified_chunk(tmp_path: Path, via_edge: bool) -> None:
    store = SQLiteStore(tmp_path / "s.db")
    handlers = make_handlers(store)
    _write(handlers, "human", "user_verified", _TUESDAY)
    claim = {"edges": [{"dst": "human", "type": "supersedes"}]} if via_edge else {"supersedes": "human"}

    result = _write(handlers, "guess", "agent_inferred", _MONDAY, **claim)

    assert result["written"] is True
    assert result["supersede_refused"] == ["human"]
    assert result.get("superseded", False) is False
    assert any(
        edge.edge_type == "contradicts" and edge.dst_chunk_id == "human"
        for edge in store.get_chunk_edges(["guess"])
    )
    context = _context(handlers)
    assert _TUESDAY in context
    assert _MONDAY in context


def test_verified_write_replaces_verified_chunk(tmp_path: Path) -> None:
    handlers = make_handlers(SQLiteStore(tmp_path / "s.db"))
    _write(handlers, "old", "user_verified", _TUESDAY)

    result = _write(handlers, "new", "user_verified", _MONDAY, supersedes="old")

    assert result["superseded"] is True
    assert "supersede_refused" not in result
    context = _context(handlers)
    assert _MONDAY in context
    assert _TUESDAY not in context


def test_explicit_human_override_replaces_verified_chunk(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "s.db")
    for chunk_id, src, content in (("old", "user_verified", _TUESDAY), ("new", "synthesis", _MONDAY)):
        store.write(SubconsciousChunk(
            chunk_id=chunk_id, layer="semantic", src=src, content=content, pipeline_id="p1",
        ))

    assert store.supersede("old", "new") is False
    assert store.supersede("old", "new", override_verified=True) is True
