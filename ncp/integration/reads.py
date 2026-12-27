"""The NCP store as one guarded caller may read it.

:class:`ProtectedStore` stands in for the store in context assembly, memo
lookup and streaming. Each read it offers returns only what the guard's
principal may read now; a store method that is not listed here does not exist
on it, so a reader that starts using a new one fails instead of leaking.

Writes go to the store and follow NCP's own rules, except that a chunk the
caller may not read does not make a new one a duplicate.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol

from ncp.consistency.errors import AccessDenied, ConsistencyError
from ncp.consistency.sources import revision_token
from ncp.consistency.state import digest
from ncp.context_policy import AccessFilter
from ncp.insights.models import PolicyContextError
from ncp.insights.snapshot import _reference_head as reference_head
from ncp.integration.checks import basis_as_remembered, hold_changes, still_supported
from ncp.integration.visibility import Resolution, VisibleRecord, intersect_filters
from ncp.stores.consolidation import is_near_duplicate
from ncp.stores.graph import parse_supersedes_ids
from ncp.types import ChunkEdge, ConsciousBlock, SubconsciousChunk, TurnRecord, Whisper

if TYPE_CHECKING:
    from ncp.integration.visibility import ReadGuard, TaskValidation

# How many results a query asks for at most while it looks for ones to leave out.
_MAX_PROBE = 1000
# Similar chunks compared with one that was refused as a duplicate.
_DUPLICATES = 20
_TURN_REF = "r:sub/"

_WRITES = frozenset({
    "acknowledge_whispers", "link_turn_chunks", "link_turn_sources", "log_conscious", "log_cost",
    "add_chunk_edges", "log_drift_history", "log_turn_record", "record_memo", "record_memo_hit", "record_memo_miss",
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


def whisper_references(whisper: Whisper) -> tuple[list[str], list[str]]:
    """Ids of the chunks and of the turns a whisper names in a field meant for them. Its text is not searched."""
    payload: Any = whisper.payload  # always text; a result is a JSON object
    try:
        payload = json.loads(payload) if isinstance(payload, str) and payload.lstrip().startswith("{") else {}
    except ValueError:
        payload = {}
    results, turn_id = payload.get("result_chunk_ids"), payload.get("turn_id")
    refs = [r for r in (whisper.ref, whisper.dissent_target, *(results if isinstance(results, list) else ()))
            if isinstance(r, str) and r]
    turns = [r.removeprefix(_TURN_REF) for r in refs if r.startswith(_TURN_REF)]
    if isinstance(turn_id, str) and turn_id:
        turns.append(turn_id.removeprefix(_TURN_REF))
    return [reference_head(r) for r in refs if not r.startswith(_TURN_REF)], turns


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


@dataclass(frozen=True, slots=True)
class Basis:
    """What an answer rests on: every stored chunk in its revision, and which of them were already outdated."""

    revisions: dict[str, str]
    stale: frozenset[str] = frozenset()

    def supported_by(self, now: Basis | None) -> bool:
        """Whether ``now`` still has the same revisions and none was superseded or expired since."""
        return now is not None and now.revisions == self.revisions and now.stale <= self.stale


class ProtectedStore:
    """See the module docstring. Built by :meth:`ReadGuard.store`.

    Between reads it only remembers which version of a chunk and of an earlier
    turn it returned, for :meth:`basis_of` and :meth:`record_sources`.
    :meth:`start_context` forgets that.
    """

    def __init__(self, guard: ReadGuard) -> None:
        self.guard = guard
        self._store: Any = guard.visibility.sources.store
        self.start_context()

    def start_context(self) -> None:
        self._returned: dict[str, set[tuple[str, bool]]] = {}
        self._returned_turns: dict[str, list[dict[str, str]]] = {}

    def _return(self, chunks: Iterable[SubconsciousChunk], readable: Resolution) -> list[SubconsciousChunk]:
        """The readable ones of ``chunks``, scrubbed; their version is the one in ``chunks``, not a later one."""
        kept = [c for c in chunks if c.chunk_id in readable]
        for chunk in kept:
            version = (_digits(revision_token(chunk)), readable.records[chunk.chunk_id].stale)
            self._returned.setdefault(chunk.chunk_id, set()).add(version)
        return [scrub(c, readable) for c in kept]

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
        asked, repeated = k, False
        while True:
            found = self._store.query(
                text, k=asked, pipeline_id=boundary.pipeline_id, access_filter=_Excluding(
                    allowed.pipelines, allowed.min_trust, allowed.require_verified, allowed.allowed_src, excluded),
                # A step that only looks for what to leave out must not stop at a few chunks of one author.
                **(options if asked == k else {**options, "diversity_limit": asked}),
            )
            readable = self.guard.resolve(
                {i for c in found for i in (c.chunk_id, *chunk_references(c))}, options.get("as_of"))
            dropped = {c.chunk_id for c in found if c.chunk_id not in readable}
            if not dropped and asked == k:
                break
            # A marker, or a copy made after the hold: the filter above cannot see those. If there are
            # many, look for them in larger steps; the answer itself is always a query for ``k``.
            excluded |= dropped
            asked = max(k, min(asked * 4, _MAX_PROBE)) if dropped and repeated else k
            repeated = True
        return self._return(found, readable)

    def get_chunks_by_ids(self, ids: Sequence[str], *, as_of: float | None = None) -> list[SubconsciousChunk]:
        found: list[SubconsciousChunk] = self._store.get_chunks_by_ids(ids, as_of=as_of)
        readable = self.guard.resolve({i for c in found for i in (c.chunk_id, *chunk_references(c))}, as_of)
        return self._return(found, readable)

    def write(self, chunk: SubconsciousChunk, **options: Any) -> bool:
        """``store.write``, without treating the chunk as a duplicate of one the caller may not read.

        Refusing it would drop new evidence in favour of a chunk nobody sees,
        and tell the caller what a held text says.
        """
        if self._store.write(chunk, **options):
            return True
        corrected = parse_supersedes_ids(chunk.supersedes)
        similar = self.query(chunk.content, k=_DUPLICATES, pipeline_id=chunk.pipeline_id, layer=chunk.layer)
        if any(is_near_duplicate(chunk.content, c.content) for c in similar
               if c.zone == chunk.zone and c.chunk_id not in (chunk.chunk_id, *corrected)):
            return False
        written: bool = self._store.write(chunk, **{**options, "allow_duplicate": True})
        return written

    def get_chunk_edges(self, chunk_ids: Sequence[str], *, limit: int | None = 200, **options: Any) -> list[ChunkEdge]:
        """``store.get_chunk_edges``; edges that may not be read do not use up ``limit``."""
        edges: list[ChunkEdge] = self._store.get_chunk_edges(chunk_ids, limit=None, **options)
        readable = self.guard.resolve({i for e in edges for i in (e.src_chunk_id, e.dst_chunk_id)})
        return [e for e in edges if e.src_chunk_id in readable and e.dst_chunk_id in readable][:limit]

    # -- earlier turns ---------------------------------------------------

    def resolve_recent_ref(self, ref: str) -> TurnRecord | None:
        """An earlier turn's result, if it is from this pipeline and everything it rests on may be read.

        Its text may repeat its sources. So each has to be readable in the
        revision the turn saw, and neither superseded nor expired: a corrected
        chunk does not bring back a turn made from the old text. A turn
        without a complete list of sources cannot be checked and is left out
        too.
        """
        record: TurnRecord | None = self._store.resolve_recent_ref(ref)
        if record is None or record.pipeline_id != self.guard.scope.pipeline_id:
            return None
        sources = self._sources_as_recorded([record.turn_id])
        if sources is None or self._turn_sources(sources) is None:
            return None
        # Text and sources are two reads. If the turn was posted again in between, they do not belong together.
        if self._store.resolve_recent_ref(ref) != record:
            return None
        self._returned_turns.setdefault(record.turn_id, []).append(sources[record.turn_id])
        return record

    def recent_turns(self, *, pipeline_id: str | None, limit: int = 20) -> list[TurnRecord]:
        """``store.recent_turns``, oldest first, without turns that may not be read.

        Those do not use up ``limit``, but only the newest ``8 * limit`` turns,
        and at least 64, are looked at.
        """
        self._require_pipeline(pipeline_id)
        for asked in (limit, max(8 * limit, 64)):
            found: list[TurnRecord] = self._store.recent_turns(pipeline_id=self.guard.scope.pipeline_id, limit=asked)
            recorded = self._store.get_turn_sources([record.turn_id for record in found]) if found else {}
            # All at once first, so that hidden turns cost little.
            readable = self.guard.resolve({i for sources in recorded.values() for i in sources})
            kept: list[TurnRecord] = []
            for record in reversed(found):
                sources = recorded.get(record.turn_id)
                if len(kept) < limit and sources and _unchanged(sources, readable) and (
                        self.resolve_recent_ref(_TURN_REF + record.turn_id) == record):
                    kept.insert(0, record)
            if len(kept) >= limit or len(found) < asked:
                break
        return kept

    def record_sources(self, turn_id: str, sources: Mapping[str, str], *, retrieved: Iterable[str] = (),
                       wrote: Iterable[str] = ()) -> bool:
        """Record what a turn rests on: ``sources``, the ids it ``retrieved`` besides, and those it ``wrote``.

        What it retrieved counts in the version this store returned, which may
        not be the present one. If that is not known, or there were several,
        nothing is recorded and the turn stays unreadable. The same if
        something it wrote cannot be read. False then, or if there is nothing to record.
        """
        revisions = dict(sources)
        for chunk_id in retrieved:
            seen = {revision for revision, _ in self._returned.get(chunk_id, ())}
            if chunk_id in sources:
                seen.add(sources[chunk_id])
            if len(seen) != 1:
                return False
            revisions[chunk_id] = seen.pop()
        written = [chunk_id for chunk_id in wrote if chunk_id not in revisions]
        try:
            readable = self.guard.resolve(written)
        except ConsistencyError:
            return False  # The answer has been checked and is delivered. Later turns cannot use it.
        if not all(chunk_id in readable for chunk_id in written):
            return False
        revisions.update((chunk_id, _revision(readable, chunk_id)) for chunk_id in written)
        self._store.link_turn_sources(turn_id, revisions)
        return bool(revisions)

    def recorded_sources(self, turn_id: str) -> dict[str, str] | None:
        """What ``record_sources`` recorded, if all of it can still be read in that revision."""
        sources = self._sources_as_recorded([turn_id])
        return None if sources is None or self._turn_sources(sources) is None else sources[turn_id]

    def sources_of_chunks(self, chunks: Iterable[SubconsciousChunk]) -> dict[str, str]:
        """``{chunk_id: revision}`` of chunks about to be shown.

        Raises :class:`ReadInterrupted` if one was held or rewritten since it was read.
        """
        shown = {chunk.chunk_id: chunk.content for chunk in chunks}
        readable = self.guard.resolve(shown)
        if any(i not in readable or readable.records[i].chunk.content != text for i, text in shown.items()):
            raise ReadInterrupted()
        return {i: _revision(readable, i) for i in shown}

    def _sources_as_recorded(self, turn_ids: Iterable[str]) -> dict[str, dict[str, str]] | None:
        """``{turn_id: {chunk_id: revision}}``; None if the list of one is missing or incomplete."""
        wanted = list(dict.fromkeys(turn_ids))
        recorded: dict[str, dict[str, str]] = self._store.get_turn_sources(wanted) if wanted else {}
        return recorded if all(recorded.get(turn_id) for turn_id in wanted) else None

    def _turn_sources(
        self, recorded: Mapping[str, Mapping[str, str]], as_of: float | None = None,
    ) -> dict[str, VisibleRecord] | None:
        """All chunks these turns rest on; None if one is changed, outdated or hidden."""
        readable = self.guard.resolve({chunk_id for sources in recorded.values() for chunk_id in sources}, as_of)
        if not all(_unchanged(sources, readable) for sources in recorded.values()):
            return None
        return dict(readable.records)

    # -- whispers --------------------------------------------------------

    def peek_whispers(self, *, agent_id: str, pipeline_id: str | None = None, max_items: int = 3,
                      **options: Any) -> list[Whisper]:
        """Pending whispers, without those that name a chunk or turn the caller may not read. They stay queued."""
        self._require_agent(agent_id)
        self._require_pipeline(pipeline_id)
        wanted = max_items
        verdicts: dict[str, bool] = {}
        while True:
            found: list[Whisper] = self._store.peek_whispers(
                agent_id=agent_id, pipeline_id=self.guard.scope.pipeline_id, max_items=wanted, **options)
            self._judge([w for w in found if w.whisper_id not in verdicts], verdicts)
            kept = [w for w in found if verdicts[w.whisper_id]]
            if len(kept) >= max_items or len(found) < wanted:
                return kept[:max_items]
            wanted *= 4

    def _judge(self, whispers: Sequence[Whisper], verdicts: dict[str, bool]) -> None:
        """Add whether each whisper names only what may be read."""
        references = {w.whisper_id: whisper_references(w) for w in whispers}
        readable = self.guard.resolve({chunk_id for named, _ in references.values() for chunk_id in named})
        turns = {t: self.resolve_recent_ref(_TURN_REF + t) is not None for t in dict.fromkeys(
            t for _, named_turns in references.values() for t in named_turns)}
        for whisper_id, (named, named_turns) in references.items():
            verdicts[whisper_id] = all(map(readable.may_name, named)) and all(turns[t] for t in named_turns)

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

    def record_sourced_memo(self, signature: str, task: str, sources: Mapping[str, str], result_summary: str | None,
                            output_tokens_est: int | None = None) -> str | None:
        """A memo with the revision of each source, for a signature that does not name them itself.

        Answer, sources and revisions are one row. So a replacement is stored
        as a whole or not at all, a reader gets one version of it, and a
        verification ends when any of them changes. Returns that version, for
        :meth:`verify_sourced_memo`, or None if nothing was recorded.
        """
        if not sources:
            return None
        stored = _encode_sources(sources)
        recorded = self._store.record_memo(signature, task, stored, result_summary, output_tokens_est)
        return _memo_version(result_summary, stored) if recorded else None

    def verify_sourced_memo(self, signature: str, version: str, outcome: float) -> bool:
        """Mark the answer verified that has this ``version``; not one that replaced it, and not one held or outdated."""
        found = self.peek_sourced_memo(signature)
        if found is None or found[0]["version"] != version:
            return False
        # The store compares again while it writes: a replacement may come in between.
        updated: bool = self._store.update_memo_outcome(
            signature, outcome, verified=True, only_if=(found[0]["result_summary"], _encode_sources(found[1])))
        return updated

    def peek_sourced_memo(self, signature: str) -> tuple[dict[str, Any], dict[str, str]] | None:
        """``(memo, {chunk_id: revision})`` if every source is readable, current and still in that revision.

        The memo has a ``version``, for :meth:`verify_sourced_memo`.
        """
        memo: dict[str, Any] | None = self._store.peek_memo(signature)
        sources = None if memo is None else _decode_sources(memo.get("chunk_ids"))
        if memo is None or not sources:
            return None
        records = self.guard.resolve(sources).records
        for chunk_id, revision in sources.items():
            record = records.get(chunk_id)
            if record is None or record.stale or record.revision != f"{chunk_id}@{revision}":
                return None
        version = _memo_version(memo.get("result_summary"), _encode_sources(sources))
        return {**memo, "chunk_ids": json.dumps(list(sources)), "version": version}, sources

    # -- one answer ------------------------------------------------------

    def check_agent(self, agent: ConsciousBlock) -> ConsciousBlock:
        """The agent block in the guard's pipeline. It cannot choose another identity or pipeline."""
        self._require_agent(agent.agent_id)
        if agent.pipeline_id is None:
            return agent.model_copy(update={"pipeline_id": self.guard.scope.pipeline_id})
        self._require_pipeline(agent.pipeline_id)
        return agent

    def basis_of(self, shown: Shown, as_of: float | None = None) -> Basis | None:
        """Every stored chunk an answer to this context can rest on.

        None if anything the context shows may not be read any more, or has
        become another version than the one this store returned for it.
        ``as_of`` is the time the context was assembled for.
        """
        from ncp.assembler import stored_evidence_ids

        turns = [c.chunk_id.removeprefix("recent_") for c in shown.chunks
                 if shown.evidence_sources.get(c.chunk_id) == "recent_ref"]
        named: list[str] = []
        for whisper in shown.whispers:
            chunk_ids, turn_ids = whisper_references(whisper)
            named += chunk_ids
            turns += turn_ids
        recorded = self._sources_as_recorded(turns)
        if recorded is None or any(
                recorded[t] != seen for t in recorded for seen in self._returned_turns.get(t, ())):
            return None
        earlier = self._turn_sources(recorded, as_of)
        stored = stored_evidence_ids(shown.chunks, shown.evidence_sources)
        readable = self.guard.resolve([*stored, *named], as_of)
        if earlier is None or any(i not in readable for i in stored) or any(not readable.may_name(i) for i in named):
            return None
        for chunk_id in stored:
            revision, stale = _revision(readable, chunk_id), readable.records[chunk_id].stale
            if any(seen != revision or (stale and not was_stale)
                   for seen, was_stale in self._returned.get(chunk_id, ())):
                return None
        records = {**readable.records, **earlier}
        return Basis({i: _digits(r.revision) for i, r in records.items()},
                     frozenset(i for i, r in records.items() if r.stale))

    def readable_ids(self, chunk_ids: Iterable[str]) -> set[str]:
        return set(self.guard.resolve(chunk_ids).records)

    def _require_agent(self, agent_id: str) -> None:
        if agent_id != self.guard.agent_id():
            raise AccessDenied("agent_id does not match the guard")

    def _require_pipeline(self, pipeline_id: str | None) -> None:
        if pipeline_id is not None and pipeline_id != self.guard.scope.pipeline_id:
            raise PolicyContextError("pipeline_id does not match the guard")


def _encode_sources(revisions: Mapping[str, str]) -> list[str]:
    """Each id, by which a deletion finds the memo, followed by its revision token."""
    return [part for chunk_id in sorted(revisions) for part in (chunk_id, f"{chunk_id}@{revisions[chunk_id]}")]


def _memo_version(result_summary: str | None, stored: list[str]) -> str:
    return digest("sourced-memo/1", result_summary, stored)[:32]


def _decode_sources(stored: object) -> dict[str, str] | None:
    try:
        parts = json.loads(stored) if isinstance(stored, str) else stored
    except ValueError:
        return None
    if not isinstance(parts, list) or not all(isinstance(part, str) for part in parts):
        return None
    sources = {chunk_id: _digits(token) for chunk_id, token in zip(parts[::2], parts[1::2])}
    return sources if _encode_sources(sources) == parts else None


def _digits(revision: str) -> str:
    return revision.rpartition("@")[2]


def _unchanged(sources: Mapping[str, str], readable: Resolution) -> bool:
    """Whether each source can be read in this revision, and was not superseded and did not expire."""
    return all(chunk_id in readable and not readable.records[chunk_id].stale and _revision(readable, chunk_id) == revision
               for chunk_id, revision in sources.items())


def _revision(readable: Resolution, chunk_id: str) -> str:
    return _digits(readable.records[chunk_id].revision)


class Emission:
    """Whether an answer may go on being delivered.

    ``check`` runs before each piece and once more before the answer is kept.
    It reads everything the answer rests on again: grant, holds, every source,
    and the task's contract. Nothing less would do. No counter covers all
    writers of a store, and an expiry is written by nobody. Each fact is read
    once per check (``ncp.integration.checks``), unless the guard is ``strict``.
    """

    def __init__(self, store: ProtectedStore, shown: Shown, basis: Basis | None = None, *,
                 as_of: float | None = None, task_id: str | None = None) -> None:
        self._store = store
        self._shown = shown
        self._as_of = as_of
        self._task_id = task_id
        self._basis = store.basis_of(shown, as_of) if basis is None else basis
        self.check()

    def check(self) -> None:
        if self._basis is None:
            raise ReadInterrupted()
        supported = None if self._store.guard.visibility.strict else still_supported(
            self._store, self._shown, self._basis, as_of=self._as_of, task_id=self._task_id)
        if supported is None:
            self._check_strictly()
        elif not supported:
            raise ReadInterrupted()

    def _check_strictly(self) -> None:
        assert self._basis is not None
        now, seen = basis_as_remembered(self._store, self._shown, self._basis, self._as_of)
        if not self._basis.supported_by(now):
            if self._task_id is not None:
                hold_changes(self._store, self._task_id, seen)
            raise ReadInterrupted()
        if self._task_id is not None and self._store.guard.validate(self._task_id).requires_revalidation:
            raise ReadInterrupted()
