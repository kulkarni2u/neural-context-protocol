"""The NCP store as one guarded caller may read it.

:class:`ProtectedStore` stands in for the store in context assembly, memo
lookup and streaming. Each read it offers returns only what the guard's
principal may read now; a store method that is not listed here does not exist
on it, so a reader that starts using a new one fails instead of leaking.

Writes go to the store unchanged. They follow NCP's own rules.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol

from ncp.consistency.errors import AccessDenied, ConsistencyError
from ncp.context_policy import AccessFilter
from ncp.insights.models import PolicyContextError
from ncp.insights.snapshot import _reference_head as reference_head
from ncp.integration.visibility import Resolution, intersect_filters
from ncp.stores.graph import parse_supersedes_ids
from ncp.types import ChunkEdge, ConsciousBlock, SubconsciousChunk, TurnRecord, Whisper

if TYPE_CHECKING:
    from ncp.integration.visibility import ReadGuard, TaskValidation

# How often a query is repeated because a result had to be dropped afterwards.
_MAX_REFILLS = 8
_MAX_WHISPERS = 200
_TURN_REF = "r:sub/"

_WRITES = frozenset({
    "acknowledge_whispers", "link_turn_chunks", "log_conscious", "log_cost", "log_drift_history", "log_turn_record",
    "record_memo", "record_memo_hit", "record_memo_miss", "write",
})
# Reads that name no chunk.
_NEUTRAL = frozenset({"config", "get_pipeline_goal_versions", "retrieval_fallback_count", "retrieval_policy"})


class ReadInterrupted(ConsistencyError):
    """What an answer rests on changed while it was made, so it is not returned or stored."""

    code = "read_interrupted"

    def __init__(self) -> None:
        super().__init__("the read could not be completed; try again")


class RevalidationRequired(ConsistencyError):
    """The named task has to be validated again before work that depends on it continues."""

    code = "revalidation_required"

    def __init__(self, validation: TaskValidation) -> None:
        self.validation = validation
        super().__init__(f"task contract is {validation.status.value}; validate the task again")


@dataclass(frozen=True, slots=True)
class _Excluding(AccessFilter):
    """An access filter that also leaves out held ids before ranking. Never leaves this module."""

    excluded: frozenset[str] = field(default=frozenset(), repr=False)

    def allows_chunk(self, chunk: SubconsciousChunk) -> bool:
        return (
            chunk.chunk_id not in self.excluded and AccessFilter.allows_chunk(self, chunk)
        )

    def sql_clauses(self, *, placeholder: str = "?", table_prefix: str = "") -> tuple[list[str], list[object]]:
        clauses, params = AccessFilter.sql_clauses(self, placeholder=placeholder, table_prefix=table_prefix)
        if self.excluded:
            ids = sorted(self.excluded)
            # One parameter however many ids there are.
            if placeholder == "?":
                among, value = "IN (SELECT value FROM json_each(?))", json.dumps(ids)
            else:
                among, value = "= ANY(%s)", ids  # type: ignore[assignment]
            clauses.append(f"NOT ({table_prefix}chunk_id {among})")
            params.append(value)
        return clauses, params


def scrub(chunk: SubconsciousChunk, readable: Resolution) -> SubconsciousChunk:
    """The chunk without references to anything the caller may not read."""

    def known(reference: str | None) -> bool:
        return reference is not None and readable.may_name(reference_head(reference))

    supersedes = parse_supersedes_ids(chunk.supersedes)
    kept = [item for item in supersedes if known(item)]
    return chunk.model_copy(update={
        "caused_by": chunk.caused_by if known(chunk.caused_by) else None,
        "evidence_id": chunk.evidence_id if known(chunk.evidence_id) else None,
        "raw_ref": chunk.raw_ref if known(chunk.raw_ref) else None,
        "superseded_by": chunk.superseded_by if known(chunk.superseded_by) else None,
        "supersedes": chunk.supersedes if kept == supersedes else (json.dumps(kept) if kept else None),
        "source_refs": [ref for ref in chunk.source_refs if known(ref)],
        "conditions": [
            condition for condition in chunk.conditions if ":" not in condition or known(condition.partition(":")[2])
        ],
    })


def chunk_references(chunk: SubconsciousChunk) -> list[str]:
    refs = [chunk.caused_by, chunk.evidence_id, chunk.raw_ref, chunk.superseded_by, *chunk.source_refs,
            *parse_supersedes_ids(chunk.supersedes)]
    refs.extend(c.partition(":")[2] for c in chunk.conditions if ":" in c)  # any of them could name a chunk
    return [reference_head(ref) for ref in refs if ref]


def whisper_references(whisper: Whisper) -> list[str]:
    """Chunk ids a whisper names in a field meant for them. Its text is not searched."""
    payload = whisper.payload
    results = payload.get("result_chunk_ids") if isinstance(payload, dict) else getattr(
        payload, "result_chunk_ids", None)
    refs = [whisper.ref, whisper.dissent_target, *(results if isinstance(results, list) else ())]
    return [reference_head(ref) for ref in refs if isinstance(ref, str) and ref and not ref.startswith(_TURN_REF)]


class Shown(Protocol):
    """What a context shows. ``ncp.assembler.AssemblyResult`` is one."""

    @property
    def chunks(self) -> list[SubconsciousChunk]: ...
    @property
    def whispers(self) -> list[Whisper]: ...
    @property
    def evidence_sources(self) -> dict[str, str]: ...


@dataclass(frozen=True, slots=True)
class ShownParts:
    chunks: list[SubconsciousChunk]
    whispers: list[Whisper]
    evidence_sources: dict[str, str]


class ProtectedStore:
    """See the module docstring. Built by :meth:`ReadGuard.store`; holds nothing between reads."""

    def __init__(self, guard: ReadGuard) -> None:
        self.guard = guard
        self._store: Any = guard.visibility.sources.store

    def __getattr__(self, name: str) -> Any:
        if name in _WRITES or name in _NEUTRAL:
            return getattr(self._store, name)
        raise AttributeError(f"{name} is not available through a read guard")

    # -- chunks ----------------------------------------------------------

    def query(self, text: str, *, k: int = 4, pipeline_id: str | None = None, access_filter: AccessFilter | None = None,
              **options: Any) -> list[SubconsciousChunk]:
        """``store.query``; what may not be read is left out before ranking, so ``k`` is still filled."""
        boundary = self.guard.boundary()
        self._require_pipeline(pipeline_id)
        allowed = intersect_filters(boundary.access_filter, access_filter) or AccessFilter()
        if allowed.pipelines == frozenset() or allowed.allowed_src == frozenset():
            return []
        excluded = frozenset(self.guard.held_ids())
        for _ in range(_MAX_REFILLS):
            found = self._store.query(
                text, k=k, pipeline_id=boundary.pipeline_id, access_filter=_Excluding(
                    allowed.pipelines, allowed.min_trust, allowed.require_verified, allowed.allowed_src, excluded),
                **options,
            )
            readable = self.guard.resolve(
                {i for c in found for i in (c.chunk_id, *chunk_references(c))}, options.get("as_of"))
            dropped = {c.chunk_id for c in found if c.chunk_id not in readable}
            if not dropped:
                break
            # A marker, or a copy made after the hold: the filter above cannot see those.
            excluded |= dropped
        return [scrub(c, readable) for c in found if c.chunk_id in readable]

    def get_chunks_by_ids(self, ids: Sequence[str], *, as_of: float | None = None) -> list[SubconsciousChunk]:
        found: list[SubconsciousChunk] = self._store.get_chunks_by_ids(ids, as_of=as_of)
        readable = self.guard.resolve({i for c in found for i in (c.chunk_id, *chunk_references(c))}, as_of)
        return [scrub(c, readable) for c in found if c.chunk_id in readable]

    def get_chunk_edges(self, chunk_ids: Sequence[str], **options: Any) -> list[ChunkEdge]:
        edges: list[ChunkEdge] = self._store.get_chunk_edges(chunk_ids, **options)
        readable = self.guard.resolve({i for e in edges for i in (e.src_chunk_id, e.dst_chunk_id)})
        return [e for e in edges if e.src_chunk_id in readable and e.dst_chunk_id in readable]

    # -- earlier turns ---------------------------------------------------

    def resolve_recent_ref(self, ref: str) -> TurnRecord | None:
        """An earlier turn's result, if it is from this pipeline and everything it rests on may be read.

        Its text may repeat its sources. A turn that names no source cannot be
        checked and is left out too.
        """
        record: TurnRecord | None = self._store.resolve_recent_ref(ref)
        if record is None or record.pipeline_id != self.guard.scope.pipeline_id:
            return None
        return record if self._turns_readable([record.turn_id]) else None

    def turn_sources(self, turn_ids: Iterable[str]) -> list[str] | None:
        """Ids of the chunks these turns read or wrote, or None if one of them names none."""
        wanted = list(dict.fromkeys(turn_ids))
        linked = self._store.get_turn_chunks(wanted) if wanted else {}
        if any(not linked.get(turn_id) for turn_id in wanted):
            return None
        return list(dict.fromkeys(chunk_id for turn_id in wanted for chunk_id in linked[turn_id]))

    def _turns_readable(self, turn_ids: Iterable[str]) -> bool:
        sources = self.turn_sources(turn_ids)
        if sources is None:
            return False
        readable = self.guard.resolve(sources)
        return all(source in readable for source in sources)

    # -- whispers --------------------------------------------------------

    def peek_whispers(self, *, agent_id: str, pipeline_id: str | None = None, max_items: int = 3,
                      **options: Any) -> list[Whisper]:
        """Pending whispers, without those that name a chunk the caller may not read. They stay queued."""
        self._require_agent(agent_id)
        self._require_pipeline(pipeline_id)
        wanted = max_items
        while True:
            found: list[Whisper] = self._store.peek_whispers(
                agent_id=agent_id, pipeline_id=self.guard.scope.pipeline_id, max_items=wanted, **options)
            kept = [w for w in found if self._whisper_readable(w)]
            if len(kept) >= max_items or len(found) < wanted or wanted >= _MAX_WHISPERS:
                return kept[:max_items]
            wanted = min(_MAX_WHISPERS, wanted * 4)

    def _whisper_readable(self, whisper: Whisper) -> bool:
        if whisper.ref and whisper.ref.startswith(_TURN_REF):
            if self.resolve_recent_ref(whisper.ref) is None:
                return False
        named = whisper_references(whisper)
        readable = self.guard.resolve(named)
        return all(readable.may_name(reference) for reference in named)

    # -- memos -----------------------------------------------------------

    def peek_memo(self, signature: str) -> dict[str, Any] | None:
        """A memo that lists its sources, every one of them readable, current and not merged away."""
        memo: dict[str, Any] | None = self._store.peek_memo(signature)
        if memo is None:
            return None
        sources = memo.get("chunk_ids")
        if isinstance(sources, str):
            try:
                sources = json.loads(sources)
            except ValueError:
                return None
        if not isinstance(sources, list) or not sources or not all(isinstance(s, str) and s for s in sources):
            return None
        records = self.guard.resolve(sources).records
        for source in sources:
            record = records.get(source)
            if record is None or record.stale or record.chunk.chunk_id != source:
                return None
        return memo

    # -- one answer ------------------------------------------------------

    def check_agent(self, agent: ConsciousBlock) -> ConsciousBlock:
        """The agent block in the guard's pipeline. It cannot choose another identity or pipeline."""
        self._require_agent(agent.agent_id)
        if agent.pipeline_id is None:
            return agent.model_copy(update={"pipeline_id": self.guard.scope.pipeline_id})
        self._require_pipeline(agent.pipeline_id)
        return agent

    def sources_of(self, shown: Shown) -> list[str] | None:
        """Every stored chunk an answer to this context can rest on; None if that is not known."""
        turns = [c.chunk_id.removeprefix("recent_") for c in shown.chunks
                 if shown.evidence_sources.get(c.chunk_id) == "recent_ref"]
        earlier = self.turn_sources(turns)
        if earlier is None:
            return None
        from ncp.assembler import stored_evidence_ids

        named = [ref for whisper in shown.whispers for ref in whisper_references(whisper)]
        known = self.guard.resolve(named)
        stored = stored_evidence_ids(shown.chunks, shown.evidence_sources)
        return list(dict.fromkeys([*stored, *earlier, *(i for i in named if i in known)]))

    def still_readable(self, shown: Shown) -> bool:
        """Whether everything in an assembled context may still be read."""
        sources = self.sources_of(shown)
        if sources is None:
            return False
        readable = self.guard.resolve(sources)
        return all(source in readable for source in sources) and all(
            self._whisper_readable(whisper) for whisper in shown.whispers)

    def _require_agent(self, agent_id: str) -> None:
        own = self.guard.agent_id()
        if own is not None and agent_id != own:
            raise AccessDenied("agent_id does not match the guard")

    def _require_pipeline(self, pipeline_id: str | None) -> None:
        if pipeline_id is not None and pipeline_id != self.guard.scope.pipeline_id:
            raise PolicyContextError("pipeline_id does not match the guard")


class Emission:
    """Whether an answer may go on being delivered.

    ``check`` is cheap and runs before each piece: it compares the principal's
    grant and the set of held ids. Only if one of them changed are the sources
    of the answer resolved again. ``finish`` always does.
    """

    def __init__(self, store: ProtectedStore, shown: Shown) -> None:
        self._store = store
        self._shown = shown
        self._seen = store.guard.state()
        self.finish()

    def check(self) -> None:
        now = self._store.guard.state()
        if now != self._seen:
            self.finish()
            self._seen = now

    def finish(self) -> None:
        if not self._store.still_readable(self._shown):
            raise ReadInterrupted()
