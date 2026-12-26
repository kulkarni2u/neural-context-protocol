"""Fixtures for the consistency overlay: synthetic data and temporary stores only."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from ncp.consistency import Consistency, ManualClock, Scope, Sidecar, StaticDirectory
from ncp.context_policy import AccessFilter
from ncp.principals import CAP_VERIFY, Principal
from ncp.stores.sqlite import SQLiteStore
from ncp.types import ChunkEdge, SubconsciousChunk

TEAM = "team"
PIPE = "pipe"
WEEK = 7 * 86400.0


@dataclass
class World:
    """One store, one sidecar, and a wrapper per principal."""

    store: Any
    state: Sidecar
    directory: StaticDirectory
    clock: ManualClock
    options: dict[str, Any] = field(default_factory=dict)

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

    def as_(self, name: str, pipeline: str = PIPE, **options: Any) -> Consistency:
        return Consistency(
            self.state, store=self.store, directory=self.directory, clock=self.clock,
            scope=Scope(TEAM, pipeline, name), **{**self.options, **options},
        )

    def write(self, chunk_id: str, content: object, **fields: Any) -> str:
        text = content if isinstance(content, str) else json.dumps(content)
        chunk = SubconsciousChunk(**{
            "chunk_id": chunk_id, "layer": "semantic", "content": text, "src": "tool_result",
            "written_by": "seed", "pipeline_id": PIPE, "base_trust": 0.8, **fields,
        })
        assert self.store.write(chunk, allow_duplicate=True)
        return chunk_id

    def replace(self, old: str, new: str, content: object, **fields: Any) -> str:
        self.write(new, content, supersedes=old, **fields)
        assert self.store.supersede(old, new)
        return new

    def edge(self, src: str, dst: str, edge_type: str = "derived_from", weight: float = 1.0) -> None:
        assert self.store.add_chunk_edges(
            [ChunkEdge(src_chunk_id=src, dst_chunk_id=dst, edge_type=edge_type, weight=weight)]
        ) == 1

    def revision(self, chunk_id: str) -> str:
        records = self.as_("alice").source(chunk_id)
        assert records.revision is not None
        return records.revision

    def evidence(self, chunk_id: str, *revisions: str, **fields: Any) -> str:
        return self.write(chunk_id, f"observation {chunk_id}", source_refs=list(revisions), **fields)

    def rows(self, table: str, where: str = "1=1", *params: Any) -> list[dict[str, Any]]:
        with self.state.read() as connection:
            return [dict(r) for r in connection.execute(f"SELECT * FROM {table} WHERE {where}", params)]


@pytest.fixture
def make_world(tmp_path: Path) -> Callable[..., World]:
    def build(store: Any = None, name: str = "state.db", **options: Any) -> World:
        clock = ManualClock()
        world = World(
            store or SQLiteStore(tmp_path / "ncp.db"), Sidecar(tmp_path / name, clock=clock),
            StaticDirectory(), clock, options,
        )
        for principal in ("alice", "bob"):
            world.grant(principal)
        world.grant("rita", reviewer=True)
        return world

    return build


@pytest.fixture
def world(make_world: Callable[..., World]) -> World:
    return make_world()
