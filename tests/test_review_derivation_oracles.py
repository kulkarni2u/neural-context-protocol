"""Regressions for derivation clamping, existence oracles and fetch budgets.

Store behaviour runs against SQLite always, and against PgvectorStore and
AsyncPgvectorStore when NCP_RUN_PGVECTOR_INTEGRATION=1.
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from ncp.mcp.server import make_handlers
from ncp.principals import Principal, ToolAuthorizer
from ncp.provenance import explain_chunk
from ncp.stores.calibration import FeedbackRow, compute_feedback_updates
from ncp.stores.redis_coordination import RedisCoordination
from ncp.stores.sqlite import SQLiteStore
from ncp.types import ChunkEdge, SubconsciousChunk

LIVE = os.getenv("NCP_RUN_PGVECTOR_INTEGRATION") == "1"
BODY = "the deploy pipeline uses blue green rollout strategy for service alpha in production"


def _chunk(chunk_id: str, **kwargs: Any) -> SubconsciousChunk:
    base: dict[str, Any] = {
        "chunk_id": chunk_id,
        "layer": "semantic",
        "content": f"unique body {chunk_id} {uuid.uuid4().hex}",
        "src": "tool_result",
        "written_by": "bob",
        "pipeline_id": "p1",
        "base_trust": 0.9,
    }
    base.update(kwargs)
    return SubconsciousChunk(**base)


class _Backend:
    """The same synchronous calls over each of the three stores."""

    def __init__(self, store: Any, runner: asyncio.Runner | None = None) -> None:
        self.store = store
        self._runner = runner

    def _call(self, name: str, *args: Any, **kwargs: Any) -> Any:
        if self._runner is None:
            return getattr(self.store, name)(*args, **kwargs)
        return self._runner.run(getattr(self.store, f"async_{name}")(*args, **kwargs))

    def write(self, chunk: SubconsciousChunk) -> None:
        assert self._call("write", chunk, allow_duplicate=True)

    def add_edge(self, src: str, dst: str, edge_type: str = "derived_from") -> None:
        edge = ChunkEdge(src_chunk_id=src, dst_chunk_id=dst, edge_type=edge_type, created_by="t")
        assert self._call("add_chunk_edges", [edge]) == 1

    def consolidate(self, **kwargs: Any) -> Any:
        return self._call("consolidate", **kwargs)

    def get(self, chunk_id: str) -> SubconsciousChunk:
        return self._call("get_chunks_by_ids", [chunk_id])[0]

    def edges_from(self, chunk_id: str) -> set[tuple[str, str]]:
        edges = self._call("get_chunk_edges", [chunk_id], direction="out")
        return {(e.edge_type, e.dst_chunk_id) for e in edges}


@pytest.fixture(params=["sqlite", "pgvector", "pgvector_async"])
def backend(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[_Backend]:
    if request.param == "sqlite":
        yield _Backend(SQLiteStore(tmp_path / "ncp.db"))
        return
    if not LIVE:
        pytest.skip("set NCP_RUN_PGVECTOR_INTEGRATION=1 for live pgvector tests")
    import psycopg

    dsn = os.getenv("NCP_PGVECTOR_DSN", "postgresql://postgres:postgres@127.0.0.1:5432/ncp")
    redis_url = os.getenv("NCP_REDIS_URL", "redis://127.0.0.1:6379/0")
    schema = f"ncp_review_{uuid.uuid4().hex[:10]}"
    from ncp.stores.pgvector import PgvectorStore

    sync_store = PgvectorStore(dsn, schema=schema, redis_url=redis_url)
    try:
        if request.param == "pgvector":
            yield _Backend(sync_store)
        else:
            from ncp.stores.pgvector_async import AsyncPgvectorStore

            with asyncio.Runner() as runner:
                store = AsyncPgvectorStore(dsn, schema=schema, redis_url=redis_url)
                try:
                    yield _Backend(store, runner)
                finally:
                    runner.run(store.close())
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


def test_later_write_never_demotes_user_verified_child(backend: _Backend) -> None:
    backend.write(_chunk("human", src="user_verified", scope="global", caused_by="ticket"))
    backend.write(_chunk("ticket", src="agent_inferred", base_trust=0.0, written_by="mallory"))
    backend.write(_chunk("low", src="agent_inferred", base_trust=0.1))
    backend.add_edge("human", "low")
    human = backend.get("human")
    assert (human.base_trust, human.scope) == (0.9, "global")


def test_clamp_terminates_on_cycles(backend: _Backend) -> None:
    backend.write(_chunk("a", scope="global", caused_by="seed"))
    backend.write(_chunk("b", scope="global", caused_by="a"))
    backend.add_edge("a", "b")  # a <-> b
    backend.write(_chunk("seed", base_trust=0.9))
    for chunk_id in ("a", "b"):
        assert backend.get(chunk_id).scope == "pipeline", chunk_id


def test_clamp_lowers_grandchildren(backend: _Backend) -> None:
    backend.write(_chunk("child", caused_by="parent"))
    backend.write(_chunk("grandchild", caused_by="child"))
    backend.write(_chunk("great"))
    backend.add_edge("great", "grandchild")
    backend.write(_chunk("parent", base_trust=0.2))
    for chunk_id in ("child", "grandchild", "great"):
        assert backend.get(chunk_id).base_trust == pytest.approx(0.2), chunk_id


def test_consolidation_repoints_derivation_edges_and_reclamps(backend: _Backend) -> None:
    backend.write(_chunk("keeper", content=BODY, src="user_verified", base_trust=0.5))
    backend.write(_chunk("loser", content=BODY + " today", base_trust=0.8))
    backend.write(_chunk("by_edge", layer="episodic", base_trust=0.8))
    backend.add_edge("by_edge", "loser")
    backend.write(_chunk("by_scalar", layer="procedural", base_trust=0.8, caused_by="loser"))

    report = backend.consolidate(pipeline_id="p1")

    assert [(m["kept"], m["merged"]) for m in report.merge_log] == [("keeper", ["loser"])]
    assert backend.edges_from("by_edge") == {("derived_from", "keeper")}
    assert backend.edges_from("by_scalar") == {("caused_by", "keeper")}
    for chunk_id in ("by_edge", "by_scalar"):
        assert backend.get(chunk_id).base_trust == pytest.approx(0.5), chunk_id


def test_tombstone_and_alias_of_hidden_pipeline_look_missing(backend: _Backend) -> None:
    if backend._runner is not None:
        pytest.skip("explain_chunk is synchronous")
    backend.write(_chunk("k1", content=BODY, pipeline_id="p2"))
    backend.write(_chunk("k2", content=BODY + " today", pipeline_id="p2"))
    merge = backend.consolidate(pipeline_id="p2").merge_log[0]
    loser, keeper = merge["merged"][0], merge["kept"]

    hidden = explain_chunk(backend.store, loser, visible_pipelines=["p1"]).to_dict()
    absent = explain_chunk(backend.store, "nope", visible_pipelines=["p1"]).to_dict()
    assert json.dumps(hidden).replace(loser, "ID") == json.dumps(absent).replace("nope", "ID")

    owner = explain_chunk(backend.store, loser, visible_pipelines=["p2"]).to_dict()
    assert owner["nodes"][0]["tombstoned"] is True
    assert owner["nodes"][0]["aliased_to"] == keeper


# -- MCP surface -------------------------------------------------------------


def _limited() -> Principal:
    return Principal(
        name="alice", agent_id="alice", pipelines=frozenset({"p1"}), capabilities=frozenset()
    )


def _mcp(tmp_path: Path) -> tuple[SQLiteStore, Any]:
    store = SQLiteStore(tmp_path / "ncp.db")
    handlers = make_handlers(store)
    auth = ToolAuthorizer(store)

    def call(tool: str, args: dict[str, Any]) -> Any:
        principal = _limited()
        checked = auth.check_call(principal, tool, args)
        return auth.filter_result(principal, tool, handlers[tool](checked))

    return store, call


def _normalized(value: object, *ids: str) -> str:
    text = json.dumps(value, sort_keys=True)
    for index, chunk_id in enumerate(ids):
        text = text.replace(chunk_id, f"<{index}>")
    return text


@pytest.mark.parametrize("field", ["evidence_id", "caused_by", "supersedes", "edges"])
def test_write_cannot_probe_hidden_chunk_ids(tmp_path: Path, field: str) -> None:
    store, call = _mcp(tmp_path)
    store.write(_chunk("secret_p2", pipeline_id="p2", base_trust=0.1))
    seen = []
    for own, target in (("own_a", "secret_p2"), ("own_b", "absent_xx")):
        args: dict[str, Any] = {
            "chunk_id": own, "content": f"note {own} {uuid.uuid4().hex}", "layer": "semantic",
            "src": "tool_result", "pipeline_id": "p1",
        }
        if field == "edges":
            args["edges"] = [
                {"dst": target, "type": kind}
                for kind in ("caused_by", "derived_from", "contradicts", "supersedes")
            ]
        else:
            args[field] = target
        written = call("ncp_write_memory", args)
        explained = call("ncp_explain_chunk", {"chunk_id": own})
        for node in explained["nodes"]:
            node.pop("written_by", None)
        seen.append(_normalized([written, explained], own, target))
    assert seen[0] == seen[1]
    # Nothing was written to the foreign chunk.
    assert store.get_chunk_edges(["secret_p2"], direction="both") == []
    secret = store.get_chunk_records_by_ids(["secret_p2"])["secret_p2"]["chunk"]
    assert (secret.superseded_by, secret.valid_to) == (None, None)


def test_post_turn_batch_cannot_probe_hidden_chunk_ids(tmp_path: Path) -> None:
    store, call = _mcp(tmp_path)
    store.write(_chunk("secret_p2", pipeline_id="p2", base_trust=0.1))
    call("ncp_post_turn", {
        "agent_id": "alice", "role": "build", "task": "t", "slot": "s", "intent": "i",
        "pipeline_id": "p1", "result_summary": "done",
        "memory_chunks": [{
            "chunk_id": "batch_child", "content": "derived note", "layer": "semantic",
            "src": "tool_result", "caused_by": "secret_p2", "base_trust": 0.7,
        }],
    })
    assert store.get_chunks_by_ids(["batch_child"])[0].base_trust == pytest.approx(0.7)


def test_credit_does_not_propagate_across_pipelines() -> None:
    rows = [
        FeedbackRow("child", 0.5, 3, caused_by="foreign", pipeline_id="p1"),
        FeedbackRow("foreign", 0.5, 0, pipeline_id="p2"),
    ]
    result = compute_feedback_updates(
        rows, feedback_weight=0.1, propagation_factor=0.5, dissent_weight=0.1
    )
    assert "foreign" not in {chunk_id for _, chunk_id in result.updates}


def test_identityless_fetch_budget_resets_after_agent_get_context(tmp_path: Path) -> None:
    handlers = make_handlers(SQLiteStore(tmp_path / "ncp.db"))
    for _turn in range(2):
        handlers["ncp_get_context"](
            {"agent_id": "a", "role": "r", "task": "t", "slot": "s", "intent": "i"}
        )
        for _ in range(3):
            handlers["ncp_fetch"]({"query": "zzz"})
        with pytest.raises(ValueError, match="limit reached"):
            handlers["ncp_fetch"]({"query": "zzz"})


@pytest.mark.parametrize("pipeline_id", [None, "p1"])
def test_redis_claim_without_pipeline_never_overwrites_it(pipeline_id: str | None) -> None:
    client = MagicMock()
    client.hincrby.return_value = 1
    client.hgetall.return_value = {"pipeline_id": "stored"}
    coordination = RedisCoordination("redis://unused", client_factory=lambda _url: client)
    _, effective = coordination.claim_fetch_slot("s", pipeline_id=pipeline_id)
    if pipeline_id is None:
        client.hset.assert_not_called()
        client.hsetnx.assert_called_once_with(coordination._fetch_key("s"), "pipeline_id", "")
        assert effective == "stored"
    else:
        assert effective == "p1"


@pytest.mark.parametrize("method", ["get_chunk_records_by_ids", "get_chunk_aliases_for"])
def test_async_store_sync_lookups_raise(method: str) -> None:
    pytest.importorskip("psycopg_pool")
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    store = AsyncPgvectorStore("postgresql://localhost/unused")
    with pytest.raises(NotImplementedError):
        getattr(store, method)(["a"])
