"""One protected deployment per backend: a real NCP store, a real sidecar, synthetic data.

``deployment`` is a factory: ``async with deployment(kind) as d``. The same
scenario runs on SQLite, sync pgvector and async pgvector; the PostgreSQL kinds
are live and skipped unless the variables in ``LIVE_REASON`` are set.
"""

from __future__ import annotations

import importlib.util
import json
import os
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from functools import partial
from pathlib import Path
from typing import Any
from uuid import uuid4

import anyio
import anyio.to_thread
import pytest

from ncp.config import load_config
from ncp.consistency import AsyncConsistency, ManualClock, Scope, Sidecar, StaticDirectory
from ncp.context_policy import AccessFilter
from ncp.principals import CAP_VERIFY, Principal
from ncp.stores.sqlite import SQLiteStore
from ncp.types import ChunkEdge, SubconsciousChunk

TEAM = "team"
PIPE = "pipe"
DSN = os.getenv("NCP_PGVECTOR_DSN")
REDIS_URL = os.getenv("NCP_REDIS_URL")
LIVE_REASON = "set NCP_RUN_PGVECTOR_INTEGRATION=1, NCP_PGVECTOR_DSN and NCP_REDIS_URL to run live pgvector tests"
LIVE = (
    os.getenv("NCP_RUN_PGVECTOR_INTEGRATION") == "1" and bool(DSN) and bool(REDIS_URL)
    and importlib.util.find_spec("psycopg") is not None and importlib.util.find_spec("redis") is not None
)


@pytest.fixture(params=["sqlite", "pgvector-sync", "pgvector-async"])
def kind(request: pytest.FixtureRequest) -> str:
    if request.param != "sqlite" and not LIVE:
        pytest.skip(LIVE_REASON)
    return request.param


class Deployment:
    """The store, its sidecar and the principals of one project."""

    def __init__(self, store: Any, folder: Path) -> None:
        self.store = store
        self.project = folder
        self.clock = ManualClock()
        self.state = Sidecar(folder / "state.db", clock=self.clock)
        self.directory = StaticDirectory()
        self.is_async = type(store).__name__.startswith("Async")
        self.grant("alice")
        self.grant("bob")
        self.grant("rita", reviewer=True)

    def grant(
        self, name: str, *, reviewer: bool = False, pipelines: tuple[str, ...] | None = (PIPE,),
        access_filter: AccessFilter | None = None,
    ) -> None:
        self.directory.grant(
            TEAM,
            Principal(name, name, None if pipelines is None else frozenset(pipelines),
                      frozenset({CAP_VERIFY}) if reviewer else frozenset()),
            access_filter=access_filter,
        )

    def scope(self, name: str = "alice", pipeline: str = PIPE) -> Scope:
        return Scope(TEAM, pipeline, name)

    async def raw(self, method: str, *args: Any, **kwargs: Any) -> Any:
        """A bare store call, as a caller that bypasses the integration makes it."""
        if self.is_async:
            return await getattr(self.store, f"async_{method}")(*args, **kwargs)
        return await anyio.to_thread.run_sync(partial(getattr(self.store, method), *args, **kwargs))

    async def do(self, name: str, method: str, *args: Any, pipeline: str = PIPE, **kwargs: Any) -> Any:
        """A call through the existing consistency wrapper."""
        guarded: Any = await AsyncConsistency.open(
            self.state.path, store=self.store, directory=self.directory, scope=self.scope(name, pipeline),
            clock=self.clock,
        )
        return await getattr(guarded, method)(*args, **kwargs)

    async def write(self, chunk_id: str, content: object = "", **fields: Any) -> str:
        text = content if isinstance(content, str) else json.dumps(content)
        chunk = SubconsciousChunk(**{
            "chunk_id": chunk_id, "layer": "semantic", "content": text or f"fact {chunk_id}",
            "src": "tool_result", "written_by": "seed", "pipeline_id": PIPE, "base_trust": 0.8,
            "verified": True, **fields,
        })
        assert await self.raw("write", chunk, allow_duplicate=True)
        return chunk_id

    def state_rows(self, sql: str, *values: Any) -> list[tuple[Any, ...]]:
        with self.state.read() as connection:
            return [tuple(row) for row in connection.execute(sql, values)]

    async def edge(self, src: str, dst: str, edge_type: str = "derived_from") -> None:
        await self.raw("add_chunk_edges", [ChunkEdge(src_chunk_id=src, dst_chunk_id=dst, edge_type=edge_type)])

    async def content(self, chunk_id: str) -> str:
        return (await self.raw("get_chunk_records_by_ids", [chunk_id]))[chunk_id]["chunk"].content

    async def quarantine(self, chunk_id: str, *, pipeline: str = PIPE, revision: int = 0) -> int:
        status = await self.do("rita", "transition", chunk_id, revision, "measured wrong", to="quarantined",
                               pipeline=pipeline)
        return status.revision

    async def release(self, chunk_id: str, revision: int) -> str:
        """Release with evidence gathered after the hold, as the wrapper requires."""
        token = (await self.do("rita", "source", chunk_id)).revision
        # Stores stamp rows with the wall clock; the manual clock started at or before it.
        proof = await self.write(f"proof_{chunk_id}_{revision}", "measured again", written_by="rita",
                                 source_refs=[token])
        await self.do("rita", "transition", chunk_id, revision, "measured again", proof, to="restored")
        return proof


@asynccontextmanager
async def open_deployment(kind: str, folder: Path) -> AsyncIterator[Deployment]:
    folder.mkdir(parents=True, exist_ok=True)
    if kind == "sqlite":
        yield Deployment(SQLiteStore(folder / "ncp.db"), folder)
        return
    import psycopg

    from ncp.stores.pgvector import PgvectorStore
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    assert DSN is not None and REDIS_URL is not None
    schema = f"ncp_int_{uuid4().hex[:8]}"
    options: dict[str, Any] = {
        "schema": schema, "table_prefix": "t_", "redis_url": REDIS_URL, "redis_stream": f"ncp:int:{schema}",
        "config": load_config(cwd=folder),
    }
    try:
        if kind == "pgvector-async":
            store = AsyncPgvectorStore(DSN, **options)
            await store.open()
            try:
                yield Deployment(store, folder)
            finally:
                await store.close()
        else:
            yield Deployment(PgvectorStore(DSN, **options), folder)
    finally:
        with psycopg.connect(DSN, autocommit=True) as connection:
            connection.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        import redis

        client = redis.Redis.from_url(REDIS_URL)
        for key in client.scan_iter(f"*{schema}*"):
            client.delete(key)
        client.close()


@pytest.fixture
def deployment(tmp_path: Path) -> Callable[[str], Any]:
    return lambda kind="sqlite", folder="": open_deployment(kind, tmp_path / (folder or kind))
