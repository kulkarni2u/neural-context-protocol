"""Reading authoritative knowledge from an NCP store, with revisions.

NCP chunks have no revision number. A chunk changes in two ways: a new chunk
supersedes it, or its author rewrites the same ``chunk_id``. A *revision
token* covers both: ``<head chunk id>@<fingerprint of its meaning>``. Trust
recalibration and retrieval counters do not change a token.

The baseline edge direction is "src <type> dst": in ``child derived_from
parent`` the child is ``src``. A change therefore flows from ``dst`` to
``src``, i.e. to the edges found with ``direction="in"``.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

import anyio
import anyio.from_thread

from ncp.config import NCPConfig, load_config
from ncp.consistency.access import Scope
from ncp.consistency.errors import InvalidInput
from ncp.consistency.state import Sidecar, digest
from ncp.stores.graph import parse_supersedes_ids
from ncp.types import ChunkEdge, SubconsciousChunk, Whisper

MAX_LINEAGE = 64
_BATCH = 400
_TOKEN = re.compile(r"^\S+@[0-9a-f]{16}$")

Visible = Callable[[SubconsciousChunk], bool]


def revision_token(chunk: SubconsciousChunk) -> str:
    """Identity of this version of a chunk, equal on every store backend."""
    fingerprint = digest(
        "ncp-consistency-revision/1", chunk.chunk_id, chunk.content, chunk.src, chunk.chunk_type,
        chunk.pipeline_id, chunk.scope, sorted(chunk.conditions), chunk.valid_while,
    )
    return f"{chunk.chunk_id}@{fingerprint[:16]}"


def require_revision(value: object, name: str) -> str:
    if not isinstance(value, str) or len(value) > 512 or not _TOKEN.match(value):
        raise InvalidInput(f"{name} must be a revision token (<chunk_id>@<16 hex digits>)")
    return value


def token_head(token: str) -> str:
    return token.rpartition("@")[0]


@dataclass(frozen=True, slots=True)
class SourceState:
    """What a source id currently resolves to. ``chunk`` is None if unreadable.

    Missing, expired, tombstoned and not visible all look the same here.
    """

    source_id: str
    chunk: SubconsciousChunk | None = None
    revision: str | None = None
    # Every id on the version chain that was walked, the head last.
    chain: tuple[str, ...] = ()
    created_at: float = 0.0

    @property
    def available(self) -> bool:
        return self.chunk is not None


class SourceStore(Protocol):
    """The part of ``BaseStore`` this package uses."""

    def get_chunk_records_by_ids(self, ids: Sequence[str]) -> dict[str, dict[str, Any]]: ...
    def get_chunk_aliases_for(self, ids: Sequence[str]) -> dict[str, str]: ...
    def get_chunk_edges(self, chunk_ids: Sequence[str], **kwargs: Any) -> list[ChunkEdge]: ...
    def query(self, text: str, **kwargs: Any) -> list[SubconsciousChunk]: ...
    def write(self, chunk: SubconsciousChunk, *, allow_duplicate: bool = False) -> bool: ...
    def supersede(self, old_chunk_id: str, new_chunk_id: str) -> bool: ...
    def add_chunk_edges(self, edges: Sequence[ChunkEdge]) -> int: ...
    def peek_memo(self, signature: str) -> dict | None: ...
    def record_memo_hit(self, signature: str) -> None: ...
    def record_memo_miss(self) -> None: ...
    def get_whisper(self, whisper_id: str) -> Whisper | None: ...
    def emit_whisper(self, whisper: Whisper) -> None: ...
    def get_sidecar_witness(self, project: str) -> str | None: ...
    def swap_sidecar_witness(self, project: str, old: str | None, new: str | None) -> bool: ...
    def get_chunk_records_and_witness(
        self, ids: Sequence[str], project: str
    ) -> tuple[dict[str, dict[str, Any]], str | None]: ...


class AsyncStoreBridge:
    """Calls an async-native store from the worker threads of the async adapter.

    Each method runs ``async_<name>`` on the event loop that owns the store's
    connection pool, so one implementation of the rules serves all backends.
    Works only in threads started by ``anyio.to_thread.run_sync``.

    A cancelled request may break off any call but a swap of the witness record:
    the write it belongs to goes on in its thread, and has to know what is stored.
    """

    def __init__(self, store: Any) -> None:
        self._store = store
        self.config = getattr(store, "config", None)

    def __getattr__(self, name: str) -> Callable[..., Any]:
        if name.startswith("_"):
            raise AttributeError(name)
        method = getattr(self._store, f"async_{name}")

        def call(*args: Any, **kwargs: Any) -> Any:
            async def run() -> Any:
                with anyio.CancelScope(shield=name == "swap_sidecar_witness"):
                    return await method(*args, **kwargs)

            return anyio.from_thread.run(run)

        return call


class Sources:
    """Bounded, visibility-checked reads over a :class:`SourceStore`."""

    def __init__(self, store: Any, *, config: NCPConfig | None = None) -> None:
        self.store: SourceStore = store
        self.config: NCPConfig = config or getattr(store, "config", None) or load_config()

    # -- records ---------------------------------------------------------

    def records(self, ids: Iterable[str]) -> dict[str, dict[str, Any]]:
        unique = [i for i in dict.fromkeys(ids) if i]
        out: dict[str, dict[str, Any]] = {}
        for start in range(0, len(unique), _BATCH):
            out.update(self._fetch_records(unique[start:start + _BATCH]))
        return out

    def _fetch_records(self, ids: list[str]) -> dict[str, dict[str, Any]]:
        return self.store.get_chunk_records_by_ids(ids)

    def aliases(self, ids: Iterable[str]) -> dict[str, str]:
        unique = [i for i in dict.fromkeys(ids) if i]
        out: dict[str, str] = {}
        for start in range(0, len(unique), _BATCH):
            out.update(self.store.get_chunk_aliases_for(unique[start:start + _BATCH]))
        return out

    def held(self, state: Sidecar, scope: Scope) -> set[str]:
        """Held ids plus the chunks they have since been merged into."""
        held = state.held_ids(scope)
        if held:
            held.update(self.aliases(held).values())
        return held

    def copies(self, chunk: SubconsciousChunk) -> set[str]:
        """Every stored version of the same text: the originals it was filtered from and all their copies.

        Found through ``raw_ref`` as it is stored now, and recorded when a hold
        is placed: a copy that is merged or rewritten later stays held.
        """
        seen = {chunk.chunk_id}
        link = chunk.raw_ref
        while link and link not in seen and len(seen) < MAX_LINEAGE:
            seen.add(link)
            record = self.records([link]).get(link)
            original = None if record is None else record.get("chunk")
            link = original.raw_ref if original is not None else self.aliases([link]).get(link)
        find = getattr(self.store, "get_chunk_copies", None)
        frontier = set(seen)
        while find is not None and frontier:
            frontier = set(find(sorted(frontier))) - seen
            seen |= frontier
        return seen

    # -- current state ---------------------------------------------------

    def resolve(self, source_id: str, visible: Visible, *, now: float) -> SourceState:
        return self.resolve_many([source_id], visible, now=now)[source_id]

    def resolve_many(
        self, source_ids: Iterable[str], visible: Visible, *, now: float
    ) -> dict[str, SourceState]:
        """Follow aliases and supersession to the version that is current now.

        One batched read per hop. A hidden, tombstoned, inactive or cyclic
        chain resolves to an unavailable state.
        """
        position = {source_id: source_id for source_id in source_ids}
        chains: dict[str, list[str]] = {source_id: [source_id] for source_id in position}
        done: dict[str, SourceState] = {}
        for _ in range(MAX_LINEAGE):
            if not position:
                break
            records = self.records(position.values())
            observed_at = time.time()  # the store computes age_seconds from the wall clock
            gone = [cid for cid in position.values() if not _live(records.get(cid))]
            aliases = self.aliases(gone) if gone else {}
            for source_id, chunk_id in list(position.items()):
                chain = chains[source_id]
                record = records.get(chunk_id)
                following: str | None
                if not _live(record):
                    following = aliases.get(chunk_id)
                else:
                    chunk: SubconsciousChunk = record["chunk"]  # type: ignore[index]
                    if not visible(chunk):
                        following = None
                    elif chunk.superseded_by:
                        following = chunk.superseded_by
                    else:
                        del position[source_id]
                        done[source_id] = (
                            SourceState(
                                source_id, chunk, revision_token(chunk), tuple(chain),
                                self._read_at(chunk_id, observed_at) - chunk.age_seconds,
                            )
                            if _active(chunk, now)
                            else SourceState(source_id, chain=tuple(chain))
                        )
                        continue
                if following is None or following in chain:
                    del position[source_id]
                    done[source_id] = SourceState(source_id, chain=tuple(chain))
                else:
                    chain.append(following)
                    position[source_id] = following
        for source_id in position:
            done[source_id] = SourceState(source_id, chain=tuple(chains[source_id]))
        return done

    def _read_at(self, chunk_id: str, now: float) -> float:
        """When the store computed the age of this record."""
        return now

    def lineage(self, state: SourceState) -> frozenset[str]:
        """All known version ids of a source: the chain walked plus every predecessor."""
        seen = set(state.chain)
        frontier = sorted(seen)
        while frontier and len(seen) < MAX_LINEAGE:
            found: set[str] = set()
            for record in self.records(frontier).values():
                if record.get("chunk") is not None:
                    found.update(parse_supersedes_ids(record["chunk"].supersedes))
            edges = self.store.get_chunk_edges(
                frontier, edge_types=["supersedes"], direction="out", limit=MAX_LINEAGE
            )
            found.update(edge.dst_chunk_id for edge in edges)
            frontier = sorted(found - seen)[: MAX_LINEAGE - len(seen)]
            seen.update(frontier)
        return frozenset(seen)

    # -- graph -----------------------------------------------------------

    def edges_from_dependents(self, chunk_id: str, edge_types: Sequence[str], limit: int) -> list[ChunkEdge]:
        """Edges whose ``src`` depends on ``chunk_id`` (child -> parent, read backwards)."""
        return self.store.get_chunk_edges(
            [chunk_id], edge_types=list(edge_types), direction="in", limit=limit
        )

    def upstream(self, chunk_ids: Iterable[str], *, limit: int) -> tuple[set[str], bool]:
        """Sources that ``chunk_ids`` were derived from, transitively, and whether it was cut short."""
        seen = set(chunk_ids)
        frontier = sorted(seen)
        found: set[str] = set()
        while frontier:
            edges = self.store.get_chunk_edges(
                frontier, edge_types=["derived_from"], direction="out", limit=limit + 1
            )
            parents = sorted({edge.dst_chunk_id for edge in edges} - seen)
            room = limit - len(found)
            if len(edges) > limit or len(parents) > room:
                found.update(parents[:room])
                return found, True
            found.update(parents)
            seen.update(parents)
            frontier = parents
        return found, False


def is_held(chunk: SubconsciousChunk, held: set[str]) -> bool:
    """Held itself, or a filtered copy of a held original (``raw_ref``)."""
    return chunk.chunk_id in held or (chunk.raw_ref is not None and chunk.raw_ref in held)


def _live(record: dict[str, Any] | None) -> bool:
    return record is not None and record.get("chunk") is not None and not record.get("tombstoned")


def _active(chunk: SubconsciousChunk, now: float) -> bool:
    if chunk.expiry is not None and chunk.expiry <= now:
        return False
    if chunk.valid_from is not None and chunk.valid_from > now:
        return False
    return chunk.valid_to is None or chunk.valid_to > now


def read_value(chunk: SubconsciousChunk, path: str) -> object:
    """The scalar at dotted ``path`` in a JSON chunk. Raises ``LookupError`` if there is none."""
    try:
        value: Any = json.loads(chunk.content, parse_constant=_reject_constant)
    except ValueError as exc:
        raise LookupError("content is not JSON") from exc
    for part in path.split("."):
        if not isinstance(value, dict) or part not in value:
            raise LookupError("path not found")
        value = value[part]
    return value


def _reject_constant(name: str) -> None:
    raise ValueError(f"{name} is not a comparable value")
