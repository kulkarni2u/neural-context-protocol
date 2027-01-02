"""Base store contracts."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping, Sequence
from contextlib import AbstractContextManager
from functools import partial
import time
from typing import Any

import anyio

from ncp.stores.policy_common import PolicyTables
from ncp.types import (
    CalibrationReport,
    ChunkEdge,
    ConsolidationReport,
    ConsciousBlock,
    NCPResponse,
    DecisionRecord,
    ImprovementAttempt,
    ImprovementProblem,
    OutcomeRecord,
    OutcomeStats,
    SubconsciousChunk,
    TaskOpResult,
    TaskRecord,
    TaskStatus,
    TurnRecord,
    Whisper,
)


TURN_CHUNK_RELATIONS: frozenset[str] = frozenset({"wrote", "retrieved"})


def _validate_turn_chunk_relation(relation: str) -> str:
    if relation not in TURN_CHUNK_RELATIONS:
        raise ValueError(
            f"invalid turn-chunk relation {relation!r}; expected one of {sorted(TURN_CHUNK_RELATIONS)}"
        )
    return relation


# A turn's complete sources are kept next to its links, one row each, with relation
# "source:<how many>:<revision>". If one is deleted later, the others no longer add up.
SOURCE_RELATION = "source:"


def turn_source_rows(revisions: Mapping[str, str]) -> list[tuple[str, str]]:
    """``(chunk_id, relation)`` rows for all sources of one turn."""
    return [(chunk_id, f"{SOURCE_RELATION}{len(revisions)}:{revision}") for chunk_id, revision in revisions.items()]


def complete_turn_sources(rows: Iterable[tuple[str, str, str]]) -> dict[str, dict[str, str]]:
    """``{turn_id: {chunk_id: revision}}`` from ``(turn_id, chunk_id, relation)``, only where no row is missing."""
    found: dict[str, dict[str, str]] = {}
    counts: dict[str, set[str]] = {}
    for turn_id, chunk_id, relation in rows:
        count, _, revision = relation.removeprefix(SOURCE_RELATION).partition(":")
        found.setdefault(turn_id, {})[chunk_id] = revision
        counts.setdefault(turn_id, set()).add(count)
    return {turn_id: sources for turn_id, sources in found.items() if counts[turn_id] == {str(len(sources))}}


def merge_outcome_chunk_rows(*row_groups: Sequence[object]) -> list[str]:
    """Normalize turn-resolution rows into an ordered, de-duplicated chunk-id list.

    Each group is a sequence of rows from a ``SELECT chunk_id ...`` query, in
    priority order (explicit ``turn_chunks`` links first, then the legacy
    ``caused_by``/``conscious_hash`` match).  Rows may be mappings (async
    psycopg dict rows, ``sqlite3.Row``) or positional tuples (sync psycopg),
    so every backend resolves a turn to the same ids in the same order.
    """
    merged: dict[str, None] = {}
    for rows in row_groups:
        for row in rows:
            if isinstance(row, (tuple, list)):
                value = row[0]
            else:
                value = row["chunk_id"]  # type: ignore[index]
            if value:
                merged.setdefault(str(value), None)
    return list(merged)


DEFAULT_MAX_WORKING_CHUNKS = 500
DEFAULT_GC_THRESHOLD = 400


def resolve_gc_limits(
    max_working_chunks: int | None,
    gc_threshold: int | None,
    config: Any | None,
) -> tuple[int, int]:
    """Resolve a store's hard-GC ``(max_working_chunks, gc_threshold)``.

    An explicit constructor argument wins; otherwise the ``[pipeline]``
    values of the ``config`` passed to the store (not one loaded from disk);
    otherwise the 500/400 defaults. ``gc_threshold`` is clamped to
    ``[0, max_working_chunks]`` so an inverted pair can never turn an
    overflow into a non-positive eviction count.
    """
    if max_working_chunks is None:
        max_working_chunks = int(
            getattr(config, "pipeline_max_working_chunks", DEFAULT_MAX_WORKING_CHUNKS)
        )
    if gc_threshold is None:
        gc_threshold = int(getattr(config, "pipeline_gc_threshold", DEFAULT_GC_THRESHOLD))
    max_working_chunks = max(1, int(max_working_chunks))
    return max_working_chunks, min(max(0, int(gc_threshold)), max_working_chunks)


def _vacuum_cutoff(older_than_seconds: float) -> float:
    """Validate ``vacuum``'s age argument and return the absolute cutoff."""
    seconds = float(older_than_seconds)
    if not seconds >= 0.0:  # also rejects NaN
        raise ValueError(f"older_than_seconds must be >= 0, got {older_than_seconds!r}")
    return time.time() - seconds


# A tombstone written by ``forget`` never expires (``_soft_gc`` only reaps rows
# whose ``expires_at`` has passed) and is recognised by this sentinel.
FORGET_TOMBSTONE_EXPIRES_AT = 253402300799.0  # 9999-12-31T23:59:59Z


def _forget_selector(
    chunk_ids: Sequence[str] | None,
    written_by: str | None,
    pipeline_id: str | None,
) -> tuple[list[str], str | None, str | None]:
    """Validate ``forget``'s selectors: at least one, all of them ANDed."""
    ids = list(dict.fromkeys(str(c) for c in (chunk_ids or ()) if str(c)))
    if not ids and written_by is None and pipeline_id is None:
        raise ValueError("forget needs at least one of chunk_ids, written_by or pipeline_id")
    return ids, written_by, pipeline_id


class NCPStoreError(RuntimeError):
    """Base class for store-related failures."""


class NCPStoreUnavailableError(NCPStoreError):
    """Raised when the configured store cannot be opened or used."""


class BaseStore(ABC):
    """Abstract persistence surface for NCP runtime state.

    Every method listed here is implemented by both SQLiteStore and
    PgvectorStore.  Subclasses must implement all abstract methods.
    """

    # ------------------------------------------------------------------
    # Chunk persistence

    @abstractmethod
    def write(self, chunk: SubconsciousChunk, *, allow_duplicate: bool = False) -> bool:
        """Persist a chunk and return whether a new row was written.

        ``allow_duplicate`` (default False, preserving existing behavior)
        skips the content-similarity dedup guard. That guard exists to
        suppress noise (repeated tool spam), not to block a write whose
        caller already knows the near-identical content is intentional --
        e.g. CAP-C8's ``rollback_refinement`` (``ncp/refine.py``), which
        must be able to restore a procedure's exact prior content even
        though an older row with that same content still exists.
        """

    @abstractmethod
    def query(
        self,
        text: str,
        *,
        k: int = 4,
        min_score: float = 0.01,
        layer: str | None = None,
        pipeline_id: str | None = None,
        scope: str | None = None,
        zone: str = "working",
        retrieval_mode: str = "hybrid",
        embedding: list[float] | None = None,
        diversity_limit: int = 2,
        fallback_to_trust_recency: bool = False,
        as_of: float | None = None,
        allow_embedding: bool = True,
        access_filter: Any | None = None,
    ) -> list[SubconsciousChunk]:
        """Query stored chunks by text relevance.

        ``retrieval_mode`` controls the scoring strategy:
        - ``"hybrid"`` (default): BM25 + recency + trust weighted sum.
        - ``"trust_recency"``: recency + trust only; BM25 and the
          term-overlap filter are skipped.  Use this for non-BM25
          backends that perform their own similarity search.
        - ``"vector"``: cosine search using stored embeddings.
          Requires ``embedding`` to be provided or an embedding adapter
          configured.  Pgvector uses ANN; SQLite uses a brute-force scan.

        ``allow_embedding=False`` forbids automatic provider embedding calls;
        caller-supplied vectors remain usable. Defaults to True for normal retrieval.

        ``diversity_limit`` caps the number of results per author
        (``written_by``).  Default 2 preserves existing behavior.

        ``as_of`` (CAP-C5, epoch seconds): when ``None`` (default), returns
        the currently-valid view -- excludes chunks that are superseded or
        whose ``valid_to`` has passed. When given, returns the bi-temporal
        view as of that transaction time: only chunks recorded (written) by
        then, not superseded by a chunk recorded by then, and valid
        (``valid_from``/``valid_to``) at that instant.

        ``access_filter`` (P0-A): optional ``AccessFilter`` applied strictly
        before scoring, ranking, and truncation.
        """

    @abstractmethod
    def get_working_zone(
        self,
        *,
        pipeline_id: str | None = None,
        layer: str | None = None,
        as_of: float | None = None,
    ) -> Sequence[SubconsciousChunk]:
        """Return working-zone chunks, optionally filtered.

        See ``query`` for ``as_of`` (CAP-C5 bi-temporal view) semantics.
        """

    def get_chunks_by_ids(
        self, ids: Sequence[str], *, as_of: float | None = None
    ) -> list[SubconsciousChunk]:
        """Fetch live (non-tombstoned) chunks by exact ids, any order.

        Used for 1-hop edge expansion over chunk relationships
        (``caused_by``, etc.). Backends that do not implement this return
        an empty list, which disables edge expansion gracefully.

        See ``query`` for ``as_of`` (CAP-C5 bi-temporal view) semantics.
        """
        return []

    def get_chunk_copies(self, ids: Sequence[str]) -> list[str]:
        """Ids of the chunks whose ``raw_ref`` is one of ``ids``. Scans; not for hot paths."""
        return []

    async def async_get_chunk_copies(self, ids: Sequence[str]) -> list[str]:
        """Asynchronously find the chunks whose ``raw_ref`` is one of ``ids``."""
        return await anyio.to_thread.run_sync(self.get_chunk_copies, ids)

    def get_sidecar_witness(self, project: str) -> str | None:
        """The record kept here, outside the sidecar, of how far ``project``'s sidecar got."""
        raise NotImplementedError("get_sidecar_witness not implemented for this backend")

    def swap_sidecar_witness(self, project: str, old: str | None, new: str | None) -> bool:
        """Replace ``old`` (None: no record yet) with ``new``; True only if done, and then durably.

        ``new=None`` removes the record, which takes an ``old`` (else ``ValueError``).
        """
        raise NotImplementedError("swap_sidecar_witness not implemented for this backend")

    def policy_transaction(self, workspace_id: str, project_id: str) -> AbstractContextManager[PolicyTables]:
        """One transaction on the tables of :mod:`ncp.policy`, durable when it ends; nothing is kept if it raises.

        Only one at a time is open for a workspace and project, in any process and on any host.
        """
        raise NotImplementedError("policy proposals require the sqlite or synchronous pgvector store")

    async def async_get_sidecar_witness(self, project: str) -> str | None:
        return await anyio.to_thread.run_sync(self.get_sidecar_witness, project)

    async def async_swap_sidecar_witness(self, project: str, old: str | None, new: str | None) -> bool:
        return await anyio.to_thread.run_sync(self.swap_sidecar_witness, project, old, new)

    def get_chunk_records_and_witness(
        self, ids: Sequence[str], project: str
    ) -> tuple[dict[str, dict[str, Any]], str | None]:
        """``get_chunk_records_by_ids`` and ``get_sidecar_witness``, on one connection where the backend can."""
        return self.get_chunk_records_by_ids(ids), self.get_sidecar_witness(project)

    async def async_get_chunk_records_and_witness(
        self, ids: Sequence[str], project: str
    ) -> tuple[dict[str, dict[str, Any]], str | None]:
        return await anyio.to_thread.run_sync(self.get_chunk_records_and_witness, ids, project)

    def get_chunk_records_by_ids(self, ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        """Fetch raw chunk records by id without filtering expired/superseded/tombstoned.

        Returns ``{chunk_id: {"chunk": SubconsciousChunk | None, "tombstoned": bool}}``;
        the built-in stores add ``created_at`` for a chunk that exists.
        Used by read-only provenance walks (``explain_chunk``).
        """
        return {
            chunk.chunk_id: {"chunk": chunk, "tombstoned": False}
            for chunk in self.get_chunks_by_ids(ids)
        }

    def get_chunk_aliases_for(self, ids: Sequence[str]) -> dict[str, str]:
        """Return ``{loser_chunk_id: keeper_chunk_id}`` alias mappings involving ``ids``."""
        return {}

    async def async_get_chunks_by_ids(
        self, ids: Sequence[str], *, as_of: float | None = None
    ) -> list[SubconsciousChunk]:
        """Asynchronously fetch live chunks by exact ids using thread pool."""
        return await anyio.to_thread.run_sync(partial(self.get_chunks_by_ids, ids, as_of=as_of))

    def supersede(
        self,
        old_chunk_id: str,
        new_chunk_id: str,
        *,
        valid_to: float | None = None,
        override_verified: bool = False,
    ) -> bool:
        """CAP-C5: mark ``old_chunk_id`` as honestly replaced by ``new_chunk_id``.

        Sets ``old.superseded_by = new_chunk_id`` and ``old.valid_to =
        valid_to`` (the caller resolves ``valid_to`` to the new chunk's
        ``valid_from`` or "now"). The old chunk is never deleted -- this is
        the bi-temporal honesty story: supersession is recorded, not
        overwritten. Returns True if a row was found and updated. Backends
        that do not implement this return False.

        Returns False, changing nothing, when ``old`` is ``user_verified`` and
        ``new`` is not, unless ``override_verified`` is set for an explicit
        human action (``ncp refine apply``).
        """
        return False

    async def async_supersede(
        self,
        old_chunk_id: str,
        new_chunk_id: str,
        *,
        valid_to: float | None = None,
    ) -> bool:
        """Asynchronously mark a chunk as superseded."""
        return await anyio.to_thread.run_sync(
            partial(self.supersede, old_chunk_id, new_chunk_id, valid_to=valid_to)
        )

    def record_dissent(self, chunk_id: str, *, identity_id: str | None = None) -> bool:
        """Record that ``chunk_id`` was disputed (e.g. by a dissent whisper).

        Increments the chunk's dissent counter so feedback calibration can apply
        a trust penalty and propagate it along ``caused_by`` edges. Best-effort:
        backends that do not implement this return False.

        CAP-T5 (dissent integrity): when ``identity_id`` is supplied, backends
        dedup per (chunk_id, identity_id) -- a repeat dissent from the same
        identity against the same chunk is a no-op, not a fresh penalty -- and
        may additionally gate on the dissenter's reputation
        ([whispers].dissent_min_author_reputation, opt-in). ``identity_id=None``
        (the default) preserves the pre-CAP-T5 behavior: always increment, no
        dedup, for any existing direct caller that doesn't pass one.
        """
        return False

    def record_outcome(self, outcome: OutcomeRecord) -> bool:
        """Persist a task outcome for outcome-calibrated reputation (CAP-T3).

        Accepts an ``OutcomeRecord`` with either ``turn_id`` (will resolve to
        the chunks that turn wrote + retrieved) or ``chunk_ids``.  The outcome
        evidence feeds into calibration as the primary trust signal in place of
        retrieval counts.  Backends that do not implement this return False.

        Turn resolution: when only ``turn_id`` is given, the chunk set is the
        chunks explicitly linked to that turn via ``link_turn_chunks`` (both
        ``wrote`` and ``retrieved`` relations, written-first then by link
        time), UNIONed with any chunk whose legacy ``caused_by`` or
        ``conscious_hash`` equals the turn id, de-duplicated with a stable
        order.  ``Assembler.post_turn`` and ``ncp_post_turn`` create the links.
        """
        return False

    def link_turn_chunks(self, turn_id: str, chunk_ids: Sequence[str], *, relation: str) -> int:
        """Associate chunks with a turn so turn-based outcomes can resolve them.

        ``relation`` is ``'wrote'`` (the turn persisted the chunk) or
        ``'retrieved'`` (the chunk was served as context to the turn); any
        other value raises ``ValueError``.  Idempotent per
        (turn_id, chunk_id, relation).  Returns the number of new links
        created.  Backends that do not implement this return 0.
        """
        _validate_turn_chunk_relation(relation)
        return 0

    async def async_link_turn_chunks(self, turn_id: str, chunk_ids: Sequence[str], *, relation: str) -> int:
        """Asynchronously link chunks to a turn."""
        return await anyio.to_thread.run_sync(partial(self.link_turn_chunks, turn_id, chunk_ids, relation=relation))

    def link_turn_sources(self, turn_id: str, revisions: Mapping[str, str]) -> None:
        """Record everything a turn's text rests on: ``{chunk_id: revision}``, complete, in one step.

        It replaces what was recorded before, and so does ``log_turn_record``
        with nothing. Outcomes do not credit these rows; that is what
        ``link_turn_chunks`` is for.
        """

    async def async_link_turn_sources(self, turn_id: str, revisions: Mapping[str, str]) -> None:
        """Asynchronously record the sources of a turn."""
        await anyio.to_thread.run_sync(self.link_turn_sources, turn_id, revisions)

    def get_turn_sources(self, turn_ids: Sequence[str]) -> dict[str, dict[str, str]]:
        """What ``link_turn_sources`` recorded, per turn.

        A turn is missing if nothing was recorded, or if one of its sources
        was deleted since. Read that as "unknown", never as "no source".
        """
        return {}

    async def async_get_turn_sources(self, turn_ids: Sequence[str]) -> dict[str, dict[str, str]]:
        """Asynchronously read the recorded sources of turns."""
        return await anyio.to_thread.run_sync(self.get_turn_sources, turn_ids)

    async def async_record_outcome(self, outcome: OutcomeRecord) -> bool:
        """Asynchronously record a task outcome."""
        return await anyio.to_thread.run_sync(self.record_outcome, outcome)

    def get_outcome(self, outcome_id: str) -> OutcomeRecord | None:
        """Fetch an outcome by ID, including consumed outcomes, without a scan limit."""
        return None

    async def async_get_outcome(self, outcome_id: str) -> OutcomeRecord | None:
        return await anyio.to_thread.run_sync(self.get_outcome, outcome_id)

    def list_outcomes(
        self,
        *,
        chunk_ids: Sequence[str] | None = None,
        consumed: bool | None = None,
        limit: int = 200,
    ) -> list[OutcomeRecord]:
        """Return outcome records for read-only inspection (CAP-C8).

        Unlike the internal feedback-calibration loader, this never marks
        rows consumed. ``chunk_ids`` filters to outcomes whose
        ``OutcomeRecord.chunk_ids`` intersects the given set; ``None``
        (default) returns outcomes regardless of chunk linkage. Backends
        that do not implement this return an empty list.
        """
        return []

    async def async_list_outcomes(
        self,
        *,
        chunk_ids: Sequence[str] | None = None,
        consumed: bool | None = None,
        limit: int = 200,
    ) -> list[OutcomeRecord]:
        """Asynchronously list outcome records using thread pool."""
        fn = partial(self.list_outcomes, chunk_ids=chunk_ids, consumed=consumed, limit=limit)
        return await anyio.to_thread.run_sync(fn)

    # ------------------------------------------------------------------
    # Improvement records (v1.9.7): problems -> attempts, plus outcome stats.
    # Stored in tables (not chunks) so they are never decayed/consolidated.

    def upsert_improvement_problem(self, problem: ImprovementProblem) -> ImprovementProblem:
        """Insert the problem if its id is new; return the stored row (follows ``alias_of``)."""
        raise NotImplementedError("improvement records require the sqlite or pgvector store")

    def get_improvement_problem(self, problem_id: str) -> ImprovementProblem | None:
        """Fetch a problem by id, following ``alias_of`` to the surviving row."""
        raise NotImplementedError("improvement records require the sqlite or pgvector store")

    def list_improvement_problems(
        self,
        *,
        pipeline_id: str | None = None,
        scope: str | None = None,
        limit: int = 100,
    ) -> list[ImprovementProblem]:
        """List non-aliased problems ordered by ``opened_at``."""
        raise NotImplementedError("improvement records require the sqlite or pgvector store")

    def merge_improvement_problems(self, *, src_problem_id: str, dst_problem_id: str) -> None:
        """Alias ``src`` to ``dst`` and re-point ``src``'s attempts. Attempts are never deleted."""
        raise NotImplementedError("improvement records require the sqlite or pgvector store")

    def record_improvement_attempt(self, attempt: ImprovementAttempt) -> ImprovementAttempt:
        raise NotImplementedError("improvement records require the sqlite or pgvector store")

    def update_improvement_attempt(self, attempt_id: str, **fields: Any) -> ImprovementAttempt:
        """Update whitelisted fields of an attempt; unknown fields raise ``ValueError``."""
        raise NotImplementedError("improvement records require the sqlite or pgvector store")

    def get_improvement_attempt(self, attempt_id: str) -> ImprovementAttempt | None:
        """Fetch one attempt by id, or None."""
        raise NotImplementedError("improvement records require the sqlite or pgvector store")

    def list_improvement_attempts(
        self,
        *,
        problem_id: str | None = None,
        candidate_chunk_id: str | None = None,
        limit: int = 200,
    ) -> list[ImprovementAttempt]:
        """List attempts ordered by ``created_at``."""
        raise NotImplementedError("improvement records require the sqlite or pgvector store")

    def outcome_stats(
        self,
        *,
        chunk_ids: Sequence[str],
        model: str | None = None,
        exclude_chunk_ids: Sequence[str] = (),
        split: str | None = None,
    ) -> OutcomeStats:
        """Aggregate every outcome touching ``chunk_ids`` (optionally one ``model``).

        Outcomes that also credit any of ``exclude_chunk_ids`` are not counted;
        ``split`` keeps only outcomes tagged with that split.
        """
        raise NotImplementedError("improvement records require the sqlite or pgvector store")

    def has_success_outcome(
        self, *, pipeline_id: str | None = None, task: str, slot: str | None = None
    ) -> bool:
        """True when a successful outcome exists for the task/slot. Base store: False."""
        return False

    def has_any_outcome(self, *, pipeline_id: str | None = None) -> bool:
        """True when any outcome (success or failure) exists for the pipeline. Base store: False."""
        return False

    async def async_upsert_improvement_problem(self, problem: ImprovementProblem) -> ImprovementProblem:
        return await anyio.to_thread.run_sync(self.upsert_improvement_problem, problem)

    async def async_get_improvement_problem(self, problem_id: str) -> ImprovementProblem | None:
        return await anyio.to_thread.run_sync(self.get_improvement_problem, problem_id)

    async def async_list_improvement_problems(
        self, *, pipeline_id: str | None = None, scope: str | None = None, limit: int = 100
    ) -> list[ImprovementProblem]:
        fn = partial(self.list_improvement_problems, pipeline_id=pipeline_id, scope=scope, limit=limit)
        return await anyio.to_thread.run_sync(fn)

    async def async_merge_improvement_problems(
        self, *, src_problem_id: str, dst_problem_id: str
    ) -> None:
        fn = partial(
            self.merge_improvement_problems, src_problem_id=src_problem_id, dst_problem_id=dst_problem_id
        )
        await anyio.to_thread.run_sync(fn)

    async def async_record_improvement_attempt(self, attempt: ImprovementAttempt) -> ImprovementAttempt:
        return await anyio.to_thread.run_sync(self.record_improvement_attempt, attempt)

    async def async_update_improvement_attempt(
        self, attempt_id: str, **fields: Any
    ) -> ImprovementAttempt:
        fn = partial(self.update_improvement_attempt, attempt_id, **fields)
        return await anyio.to_thread.run_sync(fn)

    async def async_list_improvement_attempts(
        self,
        *,
        problem_id: str | None = None,
        candidate_chunk_id: str | None = None,
        limit: int = 200,
    ) -> list[ImprovementAttempt]:
        fn = partial(
            self.list_improvement_attempts,
            problem_id=problem_id,
            candidate_chunk_id=candidate_chunk_id,
            limit=limit,
        )
        return await anyio.to_thread.run_sync(fn)

    async def async_outcome_stats(
        self,
        *,
        chunk_ids: Sequence[str],
        model: str | None = None,
        exclude_chunk_ids: Sequence[str] = (),
        split: str | None = None,
    ) -> OutcomeStats:
        fn = partial(
            self.outcome_stats,
            chunk_ids=chunk_ids,
            model=model,
            exclude_chunk_ids=exclude_chunk_ids,
            split=split,
        )
        return await anyio.to_thread.run_sync(fn)

    async def async_has_any_outcome(self, *, pipeline_id: str | None = None) -> bool:
        return await anyio.to_thread.run_sync(partial(self.has_any_outcome, pipeline_id=pipeline_id))

    async def async_has_success_outcome(
        self, *, pipeline_id: str | None = None, task: str, slot: str | None = None
    ) -> bool:
        fn = partial(self.has_success_outcome, pipeline_id=pipeline_id, task=task, slot=slot)
        return await anyio.to_thread.run_sync(fn)

    # ------------------------------------------------------------------
    # Graph engineering: typed chunk_edges substrate

    def add_chunk_edges(self, edges: Sequence[ChunkEdge]) -> int:
        """Upsert typed edges between chunks. Returns the number of edges written.

        Idempotent on ``(src_chunk_id, dst_chunk_id, edge_type)``: re-adding
        an existing edge updates its ``weight``/``created_at``/``created_by``
        rather than duplicating it. Edges are a purely additive accelerator
        over the legacy ``caused_by``/``supersedes`` scalar columns, so
        backends that do not implement a typed edge graph return 0.
        """
        return 0

    def get_chunk_edges(
        self,
        chunk_ids: Sequence[str],
        *,
        edge_types: Sequence[str] | None = None,
        direction: str = "out",
        limit: int | None = 200,
    ) -> list[ChunkEdge]:
        """Return typed edges touching ``chunk_ids``.

        ``direction`` controls which endpoint must be in ``chunk_ids``:
        ``"out"`` (default) matches edges whose ``src_chunk_id`` is in the
        set, ``"in"`` matches ``dst_chunk_id``, ``"both"`` matches either.
        ``edge_types`` optionally restricts to a subset of the closed edge
        type set. ``limit`` caps the newest-first result (default 200);
        ``None`` means unlimited, for callers (e.g. calibration) that need
        the complete edge set. Backends that do not implement this return an
        empty list, which disables graph traversal gracefully.
        """
        return []

    def graph_data(
        self,
        *,
        pipeline_id: str | None = None,
        limit: int = 500,
        as_of: float | None = None,
    ) -> dict[str, object]:
        """Return structured node/edge data for graph export (``ncp graph``).

        Returns a dict with ``nodes`` (chunks, scoped to ``pipeline_id`` when
        given) and ``edges`` (typed ``chunk_edges`` rows plus legacy
        ``caused_by``/``supersedes`` column links for chunks that predate the
        edge table, deduplicated against real edge rows). Backends that do
        not implement this return empty nodes/edges.

        ``as_of`` (CAP-C5, epoch seconds): ``None`` (default) is the current
        behavior -- no bi-temporal filtering. When given, nodes are filtered
        to the same point-in-time visibility as the other ``as_of`` query
        paths (see ``query``), and edges recorded after ``as_of`` are
        excluded. Edges stay restricted to endpoints present in the node set.
        """
        return {"nodes": [], "edges": []}

    async def async_add_chunk_edges(self, edges: Sequence[ChunkEdge]) -> int:
        """Asynchronously upsert typed chunk edges using thread pool."""
        return await anyio.to_thread.run_sync(partial(self.add_chunk_edges, edges))

    async def async_get_chunk_edges(
        self,
        chunk_ids: Sequence[str],
        *,
        edge_types: Sequence[str] | None = None,
        direction: str = "out",
        limit: int | None = 200,
    ) -> list[ChunkEdge]:
        """Asynchronously fetch typed chunk edges using thread pool."""
        fn = partial(
            self.get_chunk_edges,
            chunk_ids,
            edge_types=edge_types,
            direction=direction,
            limit=limit,
        )
        return await anyio.to_thread.run_sync(fn)

    async def async_graph_data(
        self,
        *,
        pipeline_id: str | None = None,
        limit: int = 500,
        as_of: float | None = None,
    ) -> dict[str, object]:
        """Asynchronously build graph export data using thread pool."""
        fn = partial(self.graph_data, pipeline_id=pipeline_id, limit=limit, as_of=as_of)
        return await anyio.to_thread.run_sync(fn)

    # ------------------------------------------------------------------
    # CAP-C3: Memoization

    def record_memo(
        self,
        signature: str,
        task: str,
        chunk_ids: list[str],
        result_summary: str | None = None,
        output_tokens_est: int | None = None,
    ) -> bool:
        """Persist a work memo for CAP-C3 semantic memoization.

        ``output_tokens_est`` records how many output tokens a memo hit is
        estimated to save; when None, backends estimate it from the stored
        result via ``ncp.tokens.estimate_tokens``. Returns True on success.

        Re-recording an existing ``signature`` with the same
        ``result_summary`` and ``chunk_ids`` preserves ``created_at``,
        ``outcome`` and ``verified``, so recording the same work again does
        not lose its review state. Re-recording *different* content is a
        replacement: ``outcome``/``verified`` reset and ``created_at``
        restarts, so a verification of the old result never vouches for the
        new one and staleness is measured from the new result. ``hit_count``
        and ``last_hit_at`` are telemetry and are kept either way.

        Backends that do not implement this return False.
        """
        return False

    def lookup_memo(self, signature: str) -> dict | None:
        """Return a memo entry if found and not stale, or None.

        This unconditionally counts a hit whenever a fresh row is found — it
        has no notion of any downstream usability gating (e.g. outcome/verified
        thresholds applied by a caller). Callers that apply further validation
        before deciding whether a memo is actually *usable* should instead use
        ``peek_memo`` (no telemetry side effects) followed by an explicit
        ``record_memo_hit``/``record_memo_miss`` once that decision is made, so
        hit/miss telemetry only reflects memos actually returned to the caller.

        Backends that do not implement this return None.
        """
        return None

    def peek_memo(self, signature: str) -> dict | None:
        """Fetch a memo entry (applying staleness filtering) without touching telemetry.

        Returns None if the signature is unknown or the entry is stale. Does
        not increment hit_count/last_hit_at nor the miss counter — pair this
        with ``record_memo_hit``/``record_memo_miss`` so telemetry is only
        recorded once the caller has decided whether the memo is usable.
        Backends that do not implement this return None.
        """
        return None

    def record_memo_hit(self, signature: str) -> None:
        """Increment hit_count/last_hit_at for a memo actually returned as usable.

        Backends that do not implement memoization are no-ops.
        """
        return None

    def record_memo_miss(self) -> None:
        """Increment the S4.1 miss counter for a lookup that yielded no usable memo.

        Backends that do not implement memoization are no-ops.
        """
        return None

    def update_memo_outcome(
        self, signature: str, outcome: float, verified: bool = False, *,
        only_if: tuple[str | None, list[str]] | None = None,
    ) -> bool:
        """Update outcome and verified flag on an existing memo entry.

        With ``only_if``, ``(result_summary, chunk_ids)``, only while the entry
        still has exactly these: the comparison and the update are one
        statement.

        Returns True if the row was found and updated. Backends that do
        not implement this return False.
        """
        return False

    def memo_stats(self) -> dict[str, int]:
        """Aggregate memoization telemetry (S4.1).

        Returns ``hits`` (total per-entry hit_count), ``misses`` (lookups
        that returned None), ``entry_count``, and ``estimated_tokens_saved``
        — an estimate computed as SUM(hit_count * output_tokens_est).
        Backends that do not implement memoization return zeros.
        """
        return {"hits": 0, "misses": 0, "entry_count": 0, "estimated_tokens_saved": 0}

    async def async_memo_stats(self) -> dict[str, int]:
        """Asynchronously fetch aggregate memoization telemetry."""
        return await anyio.to_thread.run_sync(self.memo_stats)

    async def async_record_memo(
        self,
        signature: str,
        task: str,
        chunk_ids: list[str],
        result_summary: str | None = None,
        output_tokens_est: int | None = None,
    ) -> bool:
        """Asynchronously record a work memo."""
        return await anyio.to_thread.run_sync(
            self.record_memo, signature, task, chunk_ids, result_summary, output_tokens_est
        )

    async def async_lookup_memo(self, signature: str) -> dict | None:
        """Asynchronously look up a memo by signature."""
        return await anyio.to_thread.run_sync(self.lookup_memo, signature)

    async def async_peek_memo(self, signature: str) -> dict | None:
        """Asynchronously fetch a memo without touching hit/miss telemetry."""
        return await anyio.to_thread.run_sync(self.peek_memo, signature)

    async def async_record_memo_hit(self, signature: str) -> None:
        """Asynchronously mark a memo as a counted hit."""
        await anyio.to_thread.run_sync(self.record_memo_hit, signature)

    async def async_record_memo_miss(self) -> None:
        """Asynchronously increment the miss counter."""
        await anyio.to_thread.run_sync(self.record_memo_miss)

    async def async_update_memo_outcome(
        self, signature: str, outcome: float, verified: bool = False, *,
        only_if: tuple[str | None, list[str]] | None = None,
    ) -> bool:
        """Asynchronously update memo outcome."""
        return await anyio.to_thread.run_sync(
            partial(self.update_memo_outcome, signature, outcome, verified, only_if=only_if))

    # ------------------------------------------------------------------
    # Whisper queue

    @abstractmethod
    def emit_whisper(self, whisper: Whisper) -> None:
        """Persist a whisper for later drain."""

    @abstractmethod
    def drain_whispers(
        self,
        *,
        agent_id: str,
        pipeline_id: str | None = None,
        max_items: int = 3,
        min_confidence: float = 0.60,
    ) -> list[Whisper]:
        """Drain queued whispers for an agent."""

    @abstractmethod
    def peek_whispers(
        self,
        *,
        agent_id: str,
        pipeline_id: str | None = None,
        max_items: int = 3,
        min_confidence: float = 0.60,
        task_ids: Sequence[str] | None = None,
        whisper_types: Sequence[str] | None = None,
    ) -> list[Whisper]:
        """Return eligible whispers without consuming them; filter before the limit."""

    @abstractmethod
    def acknowledge_whispers(self, whisper_ids: Sequence[str], *, agent_id: str | None = None) -> int:
        """Delete already-processed whispers by id. Returns count acknowledged.

        With ``agent_id`` set, a targeted whisper is deleted only when
        ``agent_id`` is its target or its sender (other ids are skipped and
        not counted), and a broadcast is marked delivered for that agent only.
        ``agent_id=None`` deletes targeted whispers unchecked and skips
        broadcasts.
        """

    @abstractmethod
    def whisper_pending(self, whisper_id: str) -> bool:
        """Return True if the whisper is still queued and not yet expired."""

    def get_whisper(self, whisper_id: str) -> Whisper | None:
        """Return a still-queued whisper by id, or None.

        Used to resolve reply threads. Backends without lookup support return
        None, which makes a reply fall back to ``thread_id = in_reply_to``.
        """
        return None

    # ------------------------------------------------------------------
    # Turn / cost / conscious logging

    @abstractmethod
    def log_turn_record(self, record: TurnRecord) -> None:
        """Persist a turn record for recent-ref resolution."""

    @abstractmethod
    def resolve_recent_ref(self, ref: str) -> TurnRecord | None:
        """Resolve a recent ref like ``r:sub/<turn_id>``."""

    def recent_turns(self, *, pipeline_id: str | None, limit: int = 20) -> list[TurnRecord]:
        """CAP-T5: return up to ``limit`` recent turn records, oldest-first.

        Backs computed drift (``ncp/drift.py``). Default no-op implementation
        for stores that have not opted in -- computed drift then correctly
        degrades to ``0.0`` (no observable history) rather than erroring.
        """
        return []

    @abstractmethod
    def log_conscious(self, conscious: ConsciousBlock, *, snapshot_hash: str) -> None:
        """Persist a conscious-block snapshot for audit and goal-version tracking."""

    def load_latest_conscious(self, *, pipeline_id: str | None, agent_id: str) -> ConsciousBlock | None:
        """Return the latest conscious snapshot for an agent in a pipeline, if present."""
        return None

    @abstractmethod
    def log_cost(self, *, agent_id: str, response: NCPResponse) -> None:
        """Persist cost telemetry for one turn."""

    @abstractmethod
    def log_cost_raw(
        self,
        *,
        agent_id: str,
        model: str,
        input_tokens: int,
        output_tokens: int,
        cost_usd: float,
        pipeline_id: str | None = None,
        turn_id: str,
        latency_ms: int = 0,
    ) -> None:
        """Persist raw cost telemetry without a full NCPResponse."""

    def log_drift_history(self, *, session_id: str, turn: int, drift_score: float) -> None:
        """Persist a drift sensor reading for time-series tracking."""

    @abstractmethod
    def get_pipeline_goal_versions(
        self,
        *,
        pipeline_id: str,
        current_agent: str | None = None,
    ) -> dict[str, int]:
        """Return latest goal_version for each agent in a pipeline."""

    @abstractmethod
    def consolidate(
        self,
        *,
        pipeline_id: str | None = None,
        dry_run: bool = False,
        similarity_threshold: float = 0.65,
        trust_floor: float = 0.10,
    ) -> ConsolidationReport:
        """Merge redundant chunks and tombstone noise. Returns a report of what changed.

        Version-chain rule: only *current* chunks (``superseded_by IS NULL`` and
        ``valid_to`` unset or in the future) are merge candidates. Historical
        versions are never keeper or loser (counted in ``report.skipped``) so
        ``supersede`` history is never deleted. When a current chunk is merged
        away, historical chunks whose ``superseded_by`` pointed at it are
        repointed to the keeper in the same transaction.
        """

    @abstractmethod
    def calibrate(
        self,
        *,
        pipeline_id: str | None = None,
        chunk_id: str | None = None,
        trust: float | None = None,
        dry_run: bool = False,
        decay_factor: float = 0.85,
        recency_half_life_seconds: float = 14400,
        feedback_mode: bool = False,
        feedback_weight: float = 0.15,
        propagation_factor: float = 0.5,
        dissent_weight: float = 0.2,
        propagation_max_hops: int = 1,
        outcome_step: float = 1.0,
    ) -> CalibrationReport:
        """Re-score base_trust on existing chunks.

        Modes:
        - Manual override: provide chunk_id + trust to set a specific chunk's base_trust.
        - Batch decay: provide pipeline_id to apply decay to eligible chunks (age >
          recency_half_life_seconds, base_trust > 0.5, generation == 0). Chunks with
          src == "user_verified" are always protected.
        - Feedback: apply a net trust delta per chunk (retrieval boost minus dissent
          penalty) and propagate a fraction (``propagation_factor``) of it up to
          ``propagation_max_hops`` hops along ``caused_by`` ancestry (default 1
          hop, matching legacy behavior).
        """

    def record_decision_record(self, decision: "DecisionRecord") -> bool:
        """Persist a typed ``DecisionRecord``. Returns True when a row landed.

        Distinct from the legacy ``ncp_record_decision`` MCP tool, which writes
        a rationale-shaped ``reasoning_trace`` chunk; that path still works and
        now additionally adapts into a DecisionRecord.
        """
        raise NotImplementedError("record_decision_record not implemented for this backend")

    def get_decision(self, decision_id: str) -> "DecisionRecord | None":
        """Fetch one decision by id, or None when it is not in this store."""
        raise NotImplementedError("get_decision not implemented for this backend")

    def query_decisions(
        self,
        *,
        schema_id: str | None = None,
        slot: str | None = None,
        state_hash: str | None = None,
        pipeline_id: str | None = None,
        backend: str | None = None,
        min_confidence: float = 0.0,
        k: int = 5,
    ) -> list["DecisionRecord"]:
        """Precedent lookup over typed decisions.

        Ranking contract: exact ``state_hash`` matches first, then same
        ``schema_id`` + ``slot`` by recency and confidence. Rationale text is
        never the ranker -- it is optional commentary, not the match key.
        """
        raise NotImplementedError("query_decisions not implemented for this backend")

    def link_decision_outcome(self, decision_id: str, outcome_id: str) -> bool:
        """Attach an outcome id to an existing decision. False when unknown."""
        raise NotImplementedError("link_decision_outcome not implemented for this backend")

    async def async_record_decision_record(self, decision: "DecisionRecord") -> bool:
        """Asynchronously persist a typed decision using thread pool."""
        return await anyio.to_thread.run_sync(self.record_decision_record, decision)

    async def async_get_decision(self, decision_id: str) -> "DecisionRecord | None":
        """Asynchronously fetch one decision using thread pool."""
        return await anyio.to_thread.run_sync(self.get_decision, decision_id)

    async def async_query_decisions(
        self,
        *,
        schema_id: str | None = None,
        slot: str | None = None,
        state_hash: str | None = None,
        pipeline_id: str | None = None,
        backend: str | None = None,
        min_confidence: float = 0.0,
        k: int = 5,
    ) -> list["DecisionRecord"]:
        """Asynchronously query precedent decisions using thread pool."""
        fn = partial(
            self.query_decisions,
            schema_id=schema_id,
            slot=slot,
            state_hash=state_hash,
            pipeline_id=pipeline_id,
            backend=backend,
            min_confidence=min_confidence,
            k=k,
        )
        return await anyio.to_thread.run_sync(fn)

    async def async_link_decision_outcome(self, decision_id: str, outcome_id: str) -> bool:
        """Asynchronously attach an outcome id to a decision using thread pool."""
        fn = partial(self.link_decision_outcome, decision_id, outcome_id)
        return await anyio.to_thread.run_sync(fn)

    # ------------------------------------------------------------------
    # Retention for append-only tables

    def vacuum(self, older_than_seconds: float, dry_run: bool = False) -> dict[str, int]:
        """Delete rows older than ``older_than_seconds`` from append-only tables.

        Covers ``conscious_log`` (always keeping the newest row per agent and
        pipeline), ``cost_log``, ``embedding_cost_log``, ``drift_history``,
        ``turn_chunks``, ``outcomes`` (consumed only),
        ``outcome_applications`` (not those of unconsumed outcomes),
        ``dissent_log`` (only rows whose chunk is gone) and terminal
        ``tasks`` (not a parent of a live task). Also removes ``chunk_edges``
        and ``turn_chunks`` rows pointing at chunks that no longer exist,
        regardless of age. Returns the per-table row count, keyed by table
        name; with ``dry_run=True`` returns the same counts without deleting.

        Never called automatically. Trimming ``cost_log`` lowers the spend
        the per-pipeline budget governor reads.
        """
        raise NotImplementedError(f"vacuum is not implemented for {type(self).__name__}")

    # ------------------------------------------------------------------
    # Operator-requested deletion

    def forget_candidates(
        self,
        *,
        chunk_ids: Sequence[str] = (),
        written_by: str | None = None,
        pipeline_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """List what ``forget`` with the same selectors would delete.

        One dict per chunk (``chunk_id``, ``kind`` of ``"chunk"`` or
        ``"raw_ref"``, ``pipeline_id``, ``scope``, ``layer``, ``src``,
        ``written_by``, ``preview``). Read-only.
        """
        raise NotImplementedError(f"forget is not implemented for {type(self).__name__}")

    def forget(
        self,
        *,
        chunk_ids: Sequence[str] = (),
        written_by: str | None = None,
        pipeline_id: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, int]:
        """Permanently delete the selected chunks on an operator's request.

        Selectors are ANDed and at least one is required: ``chunk_ids``
        (exact ids), ``written_by`` (author) and ``pipeline_id``. A
        ``pipeline_id`` selector never matches ``scope='global'`` chunks.
        ``user_verified`` chunks are deleted when selected: an explicit
        operator request outranks eviction protection.

        Deletes the chunks, their ``raw_ref`` backup chunks (the original text
        a noise-filtered chunk was derived from, when it belongs to the same
        pipeline), their ``chunk_edges``, ``turn_chunks``, ``chunk_aliases``,
        ``outcome_applications``, ``dissent_log`` and ``memo_entries`` rows and
        any full-text index rows, and leaves a non-expiring tombstone for each
        id so the deletion is auditable and a later write of the same
        ``chunk_id`` is refused. Returns the row count per table (plus
        ``raw_ref_chunks`` and ``tombstones``); ``dry_run=True`` counts without
        deleting. Never called automatically.
        """
        raise NotImplementedError(f"forget is not implemented for {type(self).__name__}")

    # ------------------------------------------------------------------
    # Task ledger (coordination primitives C, spec section 5)
    #
    # Non-abstract defaults so backends and fakes that predate the ledger keep
    # working. Real backends override all of them. ``now`` is injectable so
    # lease expiry can be tested without sleeping. Owner mutations return a
    # ``TaskOpResult`` (``ok=False, reason="lease_lost"`` for a stale token)
    # rather than raising.

    def create_task(self, task: TaskRecord) -> tuple[TaskRecord, bool]:
        """Insert an open task. Returns ``(task, created)``; an existing
        ``(pipeline_id, dedupe_key)`` returns the existing task and ``False``."""
        raise NCPStoreError("task ledger not supported")

    def claim_task(
        self,
        *,
        agent_id: str,
        task_id: str | None = None,
        pipeline_id: str | None = None,
        slot: str | None = None,
        lease_seconds: float = 300.0,
        now: float | None = None,
    ) -> TaskRecord | None:
        """Atomically claim one open task (by id, or the oldest open one for
        ``pipeline_id``/``slot``). Returns the claimed task including its fresh
        ``lease_token``, or ``None`` when nothing could be claimed."""
        raise NCPStoreError("task ledger not supported")

    def heartbeat_task(
        self,
        task_id: str,
        lease_token: str,
        *,
        lease_seconds: float = 300.0,
        checkpoint_chunk_id: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        """Extend the lease (and optionally record a checkpoint chunk id)."""
        raise NCPStoreError("task ledger not supported")

    def release_task(
        self,
        task_id: str,
        lease_token: str,
        *,
        error: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        """Return a claimed task to ``open``; the attempt still counts."""
        raise NCPStoreError("task ledger not supported")

    def complete_task(
        self,
        task_id: str,
        lease_token: str,
        *,
        status: TaskStatus,
        summary: str | None = None,
        result_chunk_ids: Sequence[str] | None = None,
        turn_id: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        """Terminal transition to ``done`` or ``failed`` (summary kept as
        ``error`` only for ``failed``)."""
        raise NCPStoreError("task ledger not supported")

    def cancel_task(
        self,
        task_id: str,
        agent_id: str,
        *,
        reason: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        """Cancel an ``open`` or ``claimed`` task; only ``created_by`` may."""
        raise NCPStoreError("task ledger not supported")

    def get_task(self, task_id: str, *, now: float | None = None) -> TaskRecord | None:
        """Fetch one task after lazy lease expiry."""
        raise NCPStoreError("task ledger not supported")

    def list_tasks(
        self,
        *,
        pipeline_id: str | None = None,
        status: TaskStatus | None = None,
        slot: str | None = None,
        owner: str | None = None,
        limit: int = 50,
        now: float | None = None,
    ) -> list[TaskRecord]:
        """Bounded list (``limit`` <= 50), oldest first, after lazy expiry."""
        raise NCPStoreError("task ledger not supported")

    def expire_task_leases(
        self,
        pipeline_id: str | None = None,
        now: float | None = None,
    ) -> list[TaskRecord]:
        """Move expired claims back to ``open`` (or ``failed`` with
        ``error="lease_expired"`` at ``max_attempts``). Returns the rows it
        transitioned, in their new state."""
        raise NCPStoreError("task ledger not supported")

    async def async_create_task(self, task: TaskRecord) -> tuple[TaskRecord, bool]:
        return await anyio.to_thread.run_sync(self.create_task, task)

    async def async_claim_task(
        self,
        *,
        agent_id: str,
        task_id: str | None = None,
        pipeline_id: str | None = None,
        slot: str | None = None,
        lease_seconds: float = 300.0,
        now: float | None = None,
    ) -> TaskRecord | None:
        return await anyio.to_thread.run_sync(
            partial(
                self.claim_task,
                agent_id=agent_id,
                task_id=task_id,
                pipeline_id=pipeline_id,
                slot=slot,
                lease_seconds=lease_seconds,
                now=now,
            )
        )

    async def async_heartbeat_task(
        self,
        task_id: str,
        lease_token: str,
        *,
        lease_seconds: float = 300.0,
        checkpoint_chunk_id: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        return await anyio.to_thread.run_sync(
            partial(
                self.heartbeat_task,
                task_id,
                lease_token,
                lease_seconds=lease_seconds,
                checkpoint_chunk_id=checkpoint_chunk_id,
                now=now,
            )
        )

    async def async_release_task(
        self,
        task_id: str,
        lease_token: str,
        *,
        error: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        return await anyio.to_thread.run_sync(
            partial(self.release_task, task_id, lease_token, error=error, now=now)
        )

    async def async_complete_task(
        self,
        task_id: str,
        lease_token: str,
        *,
        status: TaskStatus,
        summary: str | None = None,
        result_chunk_ids: Sequence[str] | None = None,
        turn_id: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        return await anyio.to_thread.run_sync(
            partial(
                self.complete_task,
                task_id,
                lease_token,
                status=status,
                summary=summary,
                result_chunk_ids=result_chunk_ids,
                turn_id=turn_id,
                now=now,
            )
        )

    async def async_cancel_task(
        self,
        task_id: str,
        agent_id: str,
        *,
        reason: str | None = None,
        now: float | None = None,
    ) -> TaskOpResult:
        return await anyio.to_thread.run_sync(
            partial(self.cancel_task, task_id, agent_id, reason=reason, now=now)
        )

    async def async_get_task(self, task_id: str, *, now: float | None = None) -> TaskRecord | None:
        return await anyio.to_thread.run_sync(partial(self.get_task, task_id, now=now))

    async def async_list_tasks(
        self,
        *,
        pipeline_id: str | None = None,
        status: TaskStatus | None = None,
        slot: str | None = None,
        owner: str | None = None,
        limit: int = 50,
        now: float | None = None,
    ) -> list[TaskRecord]:
        return await anyio.to_thread.run_sync(
            partial(
                self.list_tasks,
                pipeline_id=pipeline_id,
                status=status,
                slot=slot,
                owner=owner,
                limit=limit,
                now=now,
            )
        )

    async def async_expire_task_leases(
        self, pipeline_id: str | None = None, now: float | None = None
    ) -> list[TaskRecord]:
        return await anyio.to_thread.run_sync(partial(self.expire_task_leases, pipeline_id, now))

    def query_precedents(
        self,
        query: str,
        *,
        pipeline_id: str | None = None,
        k: int = 5,
        tags: list[str] | None = None,
        outcome: str | None = None,
    ) -> list[dict[str, object]]:
        """Query past decision traces by relevance, optionally filtered by tags and outcome.

        Returns a list of dicts with: chunk_id, decision, rationale, alternatives,
        outcome, evidence_refs, tags, base_trust, created_at, caused_by,
        retrieval_count, dissent_count.
        """
        raise NotImplementedError("query_precedents not implemented for this backend")

    def list_chunks(
        self,
        *,
        pipeline_id: str | None = None,
        layer: str | None = None,
        zone: str | None = None,
        src: str | None = None,
        written_by: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> dict[str, object]:
        """Return ``{"chunks": [dict, ...], "total": int}`` for UI inspection.

        Each chunk dict includes (among others) ``generation`` and
        ``source_refs`` -- CAP-C8's procedure-chain walk (``ncp/refine.py``)
        relies on both being present to locate a procedure's chain when the
        bitemporal-filtered ``get_chunks_by_ids`` view has already hidden a
        superseded link. Backends that do not implement this return an empty
        page.
        """
        return {"chunks": [], "total": 0}

    def list_whispers(
        self,
        *,
        pipeline_id: str | None = None,
        target: str | None = None,
        include_expired: bool = False,
        limit: int = 100,
    ) -> list[dict]:
        """Return whisper rows for UI inspection, newest first.

        Backends that do not implement this return an empty list.
        """
        return []

    def list_turns(self, *, pipeline_id: str | None = None, limit: int = 50) -> list[TurnRecord]:
        """Return recent turn records for UI inspection, oldest-first.

        Unlike ``recent_turns`` (where ``pipeline_id=None`` means turns
        recorded without a pipeline), ``None`` here means all pipelines.
        Backends that do not implement this return an empty list.
        """
        return []

    def trust_drift_data(
        self,
        *,
        pipeline_id: str | None = None,
        top_k: int = 10,
    ) -> dict[str, object]:
        """Return structured trust-drift observability data.

        Returns a dict with:
        - trust_distribution: list of {band, count, avg_trust}
        - rising: top_k chunks ordered by retrieval_count DESC
        - falling: top_k chunks ordered by dissent_count DESC
        - feedback_summary: {total_chunks, with_retrievals, with_dissents,
          net_positive, net_negative, untouched}
        - drift_timeline: recent drift_history readings (if available)
        """
        raise NotImplementedError("trust_drift_data not implemented for this backend")

    @abstractmethod
    def viz_data(self, *, pipeline_id: str | None = None) -> dict[str, object]:
        """Return structured data for the operator viz view.

        Returns a dict with these exact top-level keys:
        - chunk_distribution: list of {layer, zone, count}
        - age_brackets: list of {bracket, count, avg_trust, top_layer}
        - top_chunks: list of top 5 chunks by base_trust DESC
        - pipeline_summary: list of {pipeline_id, chunk_count, last_activity}
        - whisper_queue: {total, by_type: {type: count}}
        """

    def overview_rows(
        self,
        *,
        pipelines: Sequence[str] | None = None,
        pipeline_prefix: str | None = None,
        since: float | None = None,
        viewer: str | None = None,
        now: float | None = None,
        include_tasks: bool = True,
        stale_open_seconds: float = 1800.0,
    ) -> list[dict[str, Any]]:
        """Per-pipeline raw facts for the cross-pipeline overview (read-only).

        ``since`` is a window in seconds: only pipelines whose newest
        chunk/whisper/turn/task activity is within it are returned. Rows with
        a null ``pipeline_id`` are ignored. ``viewer``'s inbox is peeked, never
        drained or acknowledged. Task fields are omitted when ``include_tasks``
        is false or the ledger is unsupported. See ``ncp.stores.overview_facts``
        for the row shape.

        This default composes public methods and works on every backend, less
        efficiently and with the caveats documented on
        ``generic_overview_rows``. SQLite overrides it with grouped SQL.
        """
        from ncp.stores.overview_facts import generic_overview_rows

        return generic_overview_rows(
            self,
            pipelines=pipelines,
            pipeline_prefix=pipeline_prefix,
            since=since,
            viewer=viewer,
            now=now,
            include_tasks=include_tasks,
            stale_open_seconds=stale_open_seconds,
        )

    async def async_overview_rows(self, **kwargs: Any) -> list[dict[str, Any]]:
        """Async counterpart of :meth:`overview_rows` (thread-pool by default)."""
        return await anyio.to_thread.run_sync(partial(self.overview_rows, **kwargs))

    # ------------------------------------------------------------------
    # Async Counterpart Surface

    async def async_write(self, chunk: SubconsciousChunk, *, allow_duplicate: bool = False) -> bool:
        """Asynchronously persist a chunk using thread pool."""
        return await anyio.to_thread.run_sync(partial(self.write, chunk, allow_duplicate=allow_duplicate))

    async def async_query(
        self,
        text: str,
        *,
        k: int = 4,
        min_score: float = 0.01,
        layer: str | None = None,
        pipeline_id: str | None = None,
        scope: str | None = None,
        zone: str = "working",
        retrieval_mode: str = "hybrid",
        embedding: list[float] | None = None,
        diversity_limit: int = 2,
        as_of: float | None = None,
        allow_embedding: bool = True,
        access_filter: Any | None = None,
    ) -> list[SubconsciousChunk]:
        """Asynchronously query stored chunks by text relevance using thread pool."""
        fn = partial(
            self.query,
            text,
            k=k,
            min_score=min_score,
            layer=layer,
            pipeline_id=pipeline_id,
            scope=scope,
            zone=zone,
            retrieval_mode=retrieval_mode,
            embedding=embedding,
            diversity_limit=diversity_limit,
            allow_embedding=allow_embedding,
            as_of=as_of,
        )
        # Only when set: third-party ``query`` overrides predate ``access_filter``.
        if access_filter is not None:
            fn.keywords["access_filter"] = access_filter
        return await anyio.to_thread.run_sync(fn)

    async def async_emit_whisper(self, whisper: Whisper) -> None:
        """Asynchronously persist a whisper using thread pool."""
        await anyio.to_thread.run_sync(self.emit_whisper, whisper)

    async def async_get_whisper(self, whisper_id: str) -> Whisper | None:
        """Asynchronously look up a queued whisper using thread pool."""
        return await anyio.to_thread.run_sync(self.get_whisper, whisper_id)

    async def async_record_dissent(self, chunk_id: str, *, identity_id: str | None = None) -> bool:
        """Asynchronously record a dissent against a chunk using thread pool."""
        return await anyio.to_thread.run_sync(
            partial(self.record_dissent, chunk_id, identity_id=identity_id)
        )

    async def async_drain_whispers(
        self,
        *,
        agent_id: str,
        pipeline_id: str | None = None,
        max_items: int = 3,
        min_confidence: float = 0.60,
    ) -> list[Whisper]:
        """Asynchronously drain queued whispers using thread pool."""
        fn = partial(
            self.drain_whispers,
            agent_id=agent_id,
            pipeline_id=pipeline_id,
            max_items=max_items,
            min_confidence=min_confidence,
        )
        return await anyio.to_thread.run_sync(fn)

    async def async_peek_whispers(
        self,
        *,
        agent_id: str,
        pipeline_id: str | None = None,
        max_items: int = 3,
        min_confidence: float = 0.60,
        task_ids: Sequence[str] | None = None,
        whisper_types: Sequence[str] | None = None,
    ) -> list[Whisper]:
        """Asynchronously return eligible whispers without consuming them."""
        fn = partial(
            self.peek_whispers,
            agent_id=agent_id,
            pipeline_id=pipeline_id,
            max_items=max_items,
            min_confidence=min_confidence,
            task_ids=task_ids,
            whisper_types=whisper_types,
        )
        return await anyio.to_thread.run_sync(fn)

    async def async_get_pipeline_goal_versions(
        self, *, pipeline_id: str, current_agent: str | None = None
    ) -> dict[str, int]:
        """Asynchronously return the latest goal_version for each agent in a pipeline."""
        fn = partial(self.get_pipeline_goal_versions, pipeline_id=pipeline_id, current_agent=current_agent)
        return await anyio.to_thread.run_sync(fn)

    async def async_acknowledge_whispers(
        self,
        whisper_ids: Sequence[str],
        *,
        agent_id: str | None = None,
    ) -> int:
        """Asynchronously acknowledge queued whispers using thread pool."""
        fn = partial(self.acknowledge_whispers, whisper_ids, agent_id=agent_id)
        return await anyio.to_thread.run_sync(fn)

    async def async_log_turn_record(self, record: TurnRecord) -> None:
        """Asynchronously persist a turn record using thread pool."""
        await anyio.to_thread.run_sync(self.log_turn_record, record)

    async def async_resolve_recent_ref(self, ref: str) -> TurnRecord | None:
        """Asynchronously resolve a recent ref using thread pool."""
        return await anyio.to_thread.run_sync(self.resolve_recent_ref, ref)

    async def async_recent_turns(self, *, pipeline_id: str | None, limit: int = 20) -> list[TurnRecord]:
        """Asynchronously fetch recent turn records using thread pool."""
        fn = partial(self.recent_turns, pipeline_id=pipeline_id, limit=limit)
        return await anyio.to_thread.run_sync(fn)

    async def async_log_drift_history(self, *, session_id: str, turn: int, drift_score: float) -> None:
        """Asynchronously persist a drift sensor reading using thread pool."""
        fn = partial(self.log_drift_history, session_id=session_id, turn=turn, drift_score=drift_score)
        await anyio.to_thread.run_sync(fn)

    async def async_log_conscious(self, conscious: ConsciousBlock, *, snapshot_hash: str) -> None:
        """Asynchronously persist a conscious-block snapshot using thread pool."""
        fn = partial(self.log_conscious, conscious, snapshot_hash=snapshot_hash)
        await anyio.to_thread.run_sync(fn)

    async def async_load_latest_conscious(self, *, pipeline_id: str | None, agent_id: str) -> ConsciousBlock | None:
        """Asynchronously load the latest conscious snapshot using thread pool."""
        fn = partial(self.load_latest_conscious, pipeline_id=pipeline_id, agent_id=agent_id)
        return await anyio.to_thread.run_sync(fn)

    async def async_log_cost(self, *, agent_id: str, response: NCPResponse) -> None:
        """Asynchronously persist cost telemetry using thread pool."""
        fn = partial(self.log_cost, agent_id=agent_id, response=response)
        await anyio.to_thread.run_sync(fn)

    async def async_query_precedents(
        self,
        query: str,
        *,
        pipeline_id: str | None = None,
        k: int = 5,
        tags: list[str] | None = None,
        outcome: str | None = None,
    ) -> list[dict[str, object]]:
        """Asynchronously query precedents using thread pool."""
        fn = partial(
            self.query_precedents,
            query,
            pipeline_id=pipeline_id,
            k=k,
            tags=tags,
            outcome=outcome,
        )
        return await anyio.to_thread.run_sync(fn)

    async def async_trust_drift_data(
        self,
        *,
        pipeline_id: str | None = None,
        top_k: int = 10,
    ) -> dict[str, object]:
        """Asynchronously build trust-drift data using thread pool."""
        fn = partial(self.trust_drift_data, pipeline_id=pipeline_id, top_k=top_k)
        return await anyio.to_thread.run_sync(fn)

    async def async_viz_data(self, *, pipeline_id: str | None = None) -> dict[str, object]:
        """Asynchronously build operator viz data using thread pool."""
        fn = partial(self.viz_data, pipeline_id=pipeline_id)
        return await anyio.to_thread.run_sync(fn)

    def status_detail(self, *, pipeline_id: str | None = None) -> dict[str, object]:
        """Return detailed store status metrics (optional per backend)."""
        raise NotImplementedError("status_detail not implemented for this backend")

    def cost_summary(
        self,
        *,
        pipeline_id: str | None = None,
        limit: int = 10,
    ) -> dict[str, object]:
        """Return aggregated cost telemetry (optional per backend)."""
        raise NotImplementedError("cost_summary not implemented for this backend")

    def register_identity(
        self,
        *,
        identity_id: str,
        public_key: str,
        label: str | None,
        alg: str = "ed25519",
    ) -> None:
        """Register or update a signing identity (optional per backend)."""
        raise NotImplementedError("register_identity not implemented for this backend")

    def list_identities(self) -> list[dict[str, object]]:
        """List registered signing identities (optional per backend)."""
        raise NotImplementedError("list_identities not implemented for this backend")

    def revoke_identity(self, identity_id: str) -> bool:
        """Revoke a signing identity (optional per backend)."""
        raise NotImplementedError("revoke_identity not implemented for this backend")

    def list_reputation(self, *, top: int = 20) -> list[dict[str, object]]:
        """List reputation posteriors ordered by confidence (optional per backend)."""
        raise NotImplementedError("list_reputation not implemented for this backend")

    async def async_status_detail(self, *, pipeline_id: str | None = None) -> dict[str, object]:
        """Asynchronously build status detail using thread pool."""
        fn = partial(self.status_detail, pipeline_id=pipeline_id)
        return await anyio.to_thread.run_sync(fn)

    async def async_cost_summary(
        self,
        *,
        pipeline_id: str | None = None,
        limit: int = 10,
    ) -> dict[str, object]:
        """Asynchronously build cost summary using thread pool."""
        fn = partial(self.cost_summary, pipeline_id=pipeline_id, limit=limit)
        return await anyio.to_thread.run_sync(fn)
