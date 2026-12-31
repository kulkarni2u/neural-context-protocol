"""One turn's view of repository memory, on top of the guard that every protected read goes through.

The guard decides what the principal may read at all: access, policy, holds.
A :class:`View` narrows that to what holds in the revision of the task: a fact
of the repository only if a reviewer published it and nothing it rests on has
changed, and nothing that was made from a fact which no longer holds.
"""

from __future__ import annotations

import time
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence, Set
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any

from ncp.consistency.errors import AccessDenied, ConsistencyError
from ncp.context_policy import AccessFilter
from ncp.integration.reads import ProtectedStore, ReadInterrupted
from ncp.integration.visibility import ReadGuard, Resolution, VisibilityUnavailable
from ncp.lifecycle import records
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.matching import Match
from ncp.lifecycle.records import Item
from ncp.lifecycle.revisions import Edges, Git, unchanged
from ncp.stores.consolidation import is_near_duplicate
from ncp.types import SubconsciousChunk

# How far back a summary is followed to what it was made from. One that goes further is not shown.
_MAX_STEPS = 8
_MADE_FROM = ("derived_from", "caused_by")
APPLIES = "\napplies to: "


@dataclass(frozen=True, slots=True)
class Known:
    """What the ledger said at one moment."""

    facts: tuple[Item, ...]
    findings: tuple[Item, ...]
    published: Mapping[str, str]
    edges: Edges
    # Findings of other tasks that something here was made from, however far back.
    sources: tuple[Item, ...] = ()

    def reasons(self, revision: str, git: Git) -> dict[str, str | None]:
        """:meth:`why_not` for every item, and for a finding also if what it was made from does not hold."""
        found = {item.item_id: self.why_not(item, revision, git) for item in (*self.facts, *self.findings, *self.sources)}
        failing = [item_id for item_id, reason in found.items() if reason is not None]
        for item_id in records.spread(failing, [
                (f.item_id, f.derived_from) for f in (*self.findings, *self.sources) if f.derived_from]):
            found[item_id] = found[item_id] or "stale"
        return found

    def why_not(self, item: Item, revision: str, git: Git) -> str | None:
        """None if the item holds in ``revision``; otherwise the reason it is withheld."""
        if item.state != "live":
            return item.state
        if item.valid_until is not None and item.valid_until <= time.time():
            return "expired"
        if not item.paths:  # a private note about no file in particular
            return None
        same = unchanged(item.revision, revision, item.paths, git=git, edges=self.edges)
        return None if same else "stale" if same is False else "revision_uncertain"


@dataclass(slots=True)
class View:
    """What one turn may be shown, and why."""

    # Facts by id, the ones that hold and match the turn.
    matched: dict[str, Match] = field(default_factory=dict)
    # All facts and findings that hold, whether or not they match.
    holding: frozenset[str] = frozenset()
    # Those the ledger knows that do not.
    failing: frozenset[str] = frozenset()
    published: Mapping[str, str] = field(default_factory=dict)
    mandatory: tuple[str, ...] = ()
    withheld: Counter[str] = field(default_factory=Counter)
    # Facts that may be shown: matched, or asked for by id.
    shown_facts: frozenset[str] = frozenset()

    def allows(self, chunk: SubconsciousChunk) -> bool:
        if chunk.scope == "global":  # there may be others; no reviewer of this repository vouches for them
            return chunk.chunk_id in self.shown_facts
        return chunk.chunk_id not in self.failing


@dataclass(frozen=True, slots=True)
class LifecycleGuard(ReadGuard):
    """A read guard that also knows which facts hold. It can only take away from what the guard allows."""

    view: View = field(default_factory=View)

    def resolve(self, chunk_ids: Iterable[str], as_of: float | None = None) -> Resolution:
        found = ReadGuard.resolve(self, chunk_ids, as_of).only(self.view.allows)
        tainted = self._made_from_failing(found)
        return found.only(lambda chunk: chunk.chunk_id not in tainted) if tainted else found

    def store(self) -> LifecycleStore:
        return LifecycleStore(self)

    def _made_from_failing(self, found: Resolution) -> set[str]:
        """Chunks that were made, directly or not, from something that no longer holds."""
        if not self.view.failing or not found.records:
            return set()
        sources: dict[str, set[str]] = {}
        frontier = {record.chunk.chunk_id for record in found.records.values()}
        asked = set(frontier)
        for _ in range(_MAX_STEPS):
            edges = self.own_store.get_chunk_edges(sorted(frontier), edge_types=_MADE_FROM, direction="out", limit=None)
            for edge in edges:
                sources.setdefault(edge.src_chunk_id, set()).add(edge.dst_chunk_id)
            frontier = {edge.dst_chunk_id for edge in edges} - asked
            asked |= frontier
            if not frontier:
                break
        bad = set(self.view.failing) | frontier  # what is left was not looked at
        return bad | records.spread(bad, sources.items())


class LifecycleStore(ProtectedStore):
    """The guarded store, with the matching facts ahead of what the task's own pipeline has to say."""

    guard: LifecycleGuard

    def query(self, text: str, *, k: int = 4, pipeline_id: str | None = None, access_filter: AccessFilter | None = None,
              **options: Any) -> list[SubconsciousChunk]:
        view = self.guard.view
        options.pop("scope", None)
        own = ProtectedStore.query(self, text, k=k, pipeline_id=pipeline_id, access_filter=access_filter,
                                   scope="pipeline", **options)
        current = {i for i, record in self.guard.resolve(view.matched).records.items() if not record.stale}
        facts = [chunk.model_copy(update={"relevance": view.matched[chunk.chunk_id].score})
                 for chunk in self.get_chunks_by_ids(sorted(current), as_of=options.get("as_of"))
                 if access_filter is None or access_filter.allows_chunk(chunk)]
        facts.sort(key=lambda chunk: (-chunk.relevance, chunk.chunk_id))
        said = [chunk.content.partition(APPLIES)[0] for chunk in facts]
        shown = {chunk.chunk_id for chunk in facts}
        own = [chunk for chunk in own if view.published.get(chunk.chunk_id) not in shown
               and not any(is_near_duplicate(chunk.content, statement) for statement in said)]
        return [*facts, *own][:max(k, 0)]


def conflicting(store: Any, ids: Sequence[str], holding: Set[str]) -> set[str]:
    """Facts out of ``ids`` that contradict one that holds as well. NCP does not choose between two verified facts."""
    edges = store.get_chunk_edges(sorted(ids), edge_types=["contradicts"], direction="both", limit=None) if ids else []
    pairs = [{edge.src_chunk_id, edge.dst_chunk_id} for edge in edges]
    return {chunk_id for pair in pairs if pair <= holding for chunk_id in pair if chunk_id in ids}


def made_from(store: Any, ids: Iterable[str]) -> set[str]:
    """Everything that was made from one of ``ids``, directly or not."""
    seen = set(ids)
    frontier = set(seen)
    for _ in range(_MAX_STEPS):
        if not frontier:
            break
        edges = store.get_chunk_edges(sorted(frontier), edge_types=_MADE_FROM, direction="in", limit=None)
        frontier = {edge.src_chunk_id for edge in edges} - seen
        seen |= frontier
    return seen - set(ids)


def with_view(guard: ReadGuard, view: View) -> LifecycleGuard:
    return LifecycleGuard(guard.visibility, guard.scope, guard.access_filter, view)


def read_known(connection: Any, pipeline_id: str) -> Known:
    findings = records.findings(connection, pipeline_id)
    return Known(tuple(records.facts(connection)), tuple(findings), records.published_from(connection, pipeline_id),
                 records.changes(connection), tuple(records.foreign_sources(connection, findings)))


@contextmanager
def refusals() -> Iterator[None]:
    """NCP's refusals in the terms of the contract. They say nothing about what is protected."""
    try:
        yield
    except AccessDenied as exc:
        raise LifecycleError("access_denied") from exc
    except (VisibilityUnavailable, ReadInterrupted) as exc:
        raise LifecycleError("memory_unavailable") from exc
    except ConsistencyError as exc:
        raise LifecycleError("memory_unavailable") from exc
