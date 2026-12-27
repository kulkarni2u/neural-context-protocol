"""Read-only snapshot capture, async-to-immutable record loading, and boundary guards.

Follows NCP integration rules:
- Uses ``AccessFilter`` from ``ncp.context_policy`` and passes both
  ``access_filter`` and ``visible_pipelines`` to ``ncp.provenance.explain_chunk``.
- For async stores (``AsyncPgvectorStore``), awaits authorized reads into
  immutable records and runs synchronous ``explain_chunk`` analysis over those
  in-memory records without ever invoking a blocking driver in the event loop.
- Keeps raw text out of exported reports, invalidates cached results when the
  access boundary or scope changes, and rechecks access before exporting.
- With a ``guard`` (``ncp.integration``), leaves out everything the caller may
  not read now, quarantined chunks included, and every reference to it.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Collection, Generator, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import time
from typing import TYPE_CHECKING, Any

from ncp.context_policy import AccessFilter
from ncp.insights.models import (
    InsightScope,
    Observation,
    Outcome,
    PolicyContextError,
    Snapshot,
    SnapshotValidationError,
    TaskInfo,
    ensure_utc_datetime,
)
from ncp.stores.graph import parse_supersedes_ids
from ncp.types import ChunkEdge, ChunkSource, SubconsciousChunk

if TYPE_CHECKING:
    from ncp.integration.visibility import AsyncReadGuard, Boundary, ReadGuard, Resolution

QUARANTINE_MARKERS: frozenset[str] = frozenset({"quarantined", "quarantined:true", "status:quarantined"})
# Stands for every reference a guarded caller cannot read: missing, hidden and
# held ones alike, however many there are. It keeps a derived chunk from
# passing as a root of its own without saying what it was derived from.
UNRESOLVED_REFERENCE = "ncp:unresolved-reference"
# Snapshot fields copied from free-form metadata. Any of them could name a chunk.
_FREE_TEXT_IDS = ("source_event", "claim_id", "key", "provider", "revision", "value_digest")
_LINEAGE_EDGES = ["caused_by", "derived_from", "refines", "supersedes", "supports"]
_PAGE = 200
_LISTING_ATTEMPTS = 3  # if chunks are added or deleted between two pages
_BOUNDED = {True: "bounded_chunk_scan", False: "bounded_async_graph_scan"}
_MAX_OUTCOMES = 2000  # the most list_outcomes returns
# How far, and to how many chunks, a guarded snapshot follows what its items were derived from.
_MAX_ANCESTRY_HOPS = 64
_MAX_ANCESTRY = 20_000
_FORBIDDEN_RAW_TEXT_KEYS: frozenset[str] = frozenset(
    {"content", "raw_text", "raw_prompt", "prompt_text", "chunk_text"}
)
_VALID_CHUNK_SOURCES: frozenset[str] = frozenset(
    {"user_verified", "tool_result", "agent_inferred", "synthesis", "subcon_retrieved", "skill_ref"}
)


def _safe_src(value: object) -> ChunkSource:
    if isinstance(value, str) and value in _VALID_CHUNK_SOURCES:
        return value  # type: ignore[return-value]
    return "tool_result"


def _parse_chunk_metadata(chunk: SubconsciousChunk) -> dict[str, Any]:
    """Extract structured non-text insight metadata encoded in chunk conditions/refs."""
    meta: dict[str, Any] = {}
    for cond in chunk.conditions:
        if cond in QUARANTINE_MARKERS:
            meta["quarantined"] = True
            continue
        if ":" not in cond:
            continue
        k, v = cond.split(":", 1)
        if k in {
            "source_event",
            "provider",
            "key",
            "claim_id",
            "revision",
            "value_digest",
            "dissent_from",
            "observed_at",
        } and v:
            meta[k] = v
    if "source_event" not in meta and chunk.conscious_hash:
        meta["source_event"] = chunk.conscious_hash
    if "provider" not in meta and chunk.written_by:
        meta["provider"] = chunk.written_by
    return meta


def chunk_to_observation(
    chunk: SubconsciousChunk,
    *,
    tombstoned: bool = False,
    aliased_to: str | None = None,
    contradicted_by: Sequence[str] = (),
    observed_at: datetime | None = None,
    created_at: float | None = None,
    captured_at: datetime | None = None,
    derivation_depth: int = 0,
) -> Observation:
    """Convert a ``SubconsciousChunk`` into an immutable ``Observation`` without raw text.

    Preserves the original observation timestamp separately from ``captured_at``
    and validity (``valid_from``/``valid_to``/``expiry``). If no origin
    timestamp exists, ``observed_at`` remains ``None`` (unknown age).
    """
    meta = _parse_chunk_metadata(chunk)
    parent_ids: list[str] = []
    if chunk.caused_by:
        parent_ids.append(chunk.caused_by)
    if chunk.evidence_id:
        parent_ids.append(chunk.evidence_id)
    if chunk.raw_ref:
        parent_ids.append(chunk.raw_ref)
    for sup in parse_supersedes_ids(chunk.supersedes):
        parent_ids.append(sup)
    for ref in chunk.source_refs:
        if ref:
            parent_ids.append(ref)
    dedup_parents = tuple(dict.fromkeys(p for p in parent_ids if p and p != chunk.chunk_id))

    obs_ts = observed_at
    if obs_ts is None and "observed_at" in meta:
        obs_ts = ensure_utc_datetime(meta["observed_at"], "observed_at")
    if obs_ts is None and chunk.valid_from is not None:
        obs_ts = datetime.fromtimestamp(float(chunk.valid_from), tz=timezone.utc)
    if obs_ts is None and created_at is not None:
        obs_ts = datetime.fromtimestamp(float(created_at), tz=timezone.utc)
    if obs_ts is None and float(chunk.age_seconds) > 0.0:
        obs_ts = datetime.fromtimestamp(time.time() - float(chunk.age_seconds), tz=timezone.utc)

    digest = meta.get("value_digest") or hashlib.sha256(chunk.content.encode("utf-8")).hexdigest()[:16]
    return Observation(
        id=chunk.chunk_id,
        revision=str(meta.get("revision") or chunk.generation + 1),
        source_event=meta.get("source_event"),
        parent_ids=dedup_parents,
        observed_at=obs_ts,
        captured_at=captured_at,
        pipeline_id=chunk.pipeline_id,
        scope=chunk.scope,
        scope_id=chunk.pipeline_id or ("global" if chunk.scope == "global" else None),
        provider=meta.get("provider"),
        src=chunk.src,
        base_trust=float(chunk.base_trust),
        verified=bool(chunk.verified),
        quarantined=bool(meta.get("quarantined", False)),
        claim_id=meta.get("claim_id"),
        key=meta.get("key"),
        value_digest=digest,
        valid_from=datetime.fromtimestamp(float(chunk.valid_from), tz=timezone.utc)
        if chunk.valid_from is not None
        else None,
        valid_to=datetime.fromtimestamp(float(chunk.valid_to), tz=timezone.utc)
        if chunk.valid_to is not None
        else None,
        expiry=datetime.fromtimestamp(float(chunk.expiry), tz=timezone.utc)
        if chunk.expiry is not None
        else None,
        superseded_by=chunk.superseded_by,
        aliased_to=aliased_to,
        contradicted_by=tuple(sorted(set(contradicted_by))),
        dissent_from=meta.get("dissent_from"),
        tombstoned=tombstoned,
        derivation_depth=derivation_depth,
        documented_independence=bool(meta.get("source_event")),
    )


def observation_to_chunk(obs: Observation) -> SubconsciousChunk:
    """Project an ``Observation`` into a minimal ``SubconsciousChunk`` for ``explain_chunk``.

    Never injects raw prose; uses an opaque structural placeholder.
    """
    conditions: list[str] = []
    if obs.source_event:
        conditions.append(f"source_event:{obs.source_event}")
    if obs.provider:
        conditions.append(f"provider:{obs.provider}")
    if obs.key:
        conditions.append(f"key:{obs.key}")
    if obs.claim_id:
        conditions.append(f"claim_id:{obs.claim_id}")
    if obs.dissent_from:
        conditions.append(f"dissent_from:{obs.dissent_from}")
    if obs.quarantined:
        conditions.append("status:quarantined")
    conditions.append(f"revision:{obs.revision}")

    caused_by = obs.parent_ids[0] if obs.parent_ids else None
    source_refs = list(obs.parent_ids[1:]) if len(obs.parent_ids) > 1 else []
    expiry_epoch = obs.expiry.timestamp() if obs.expiry is not None else None
    if obs.valid_from is not None:
        valid_from_epoch: float | None = obs.valid_from.timestamp()
    elif obs.observed_at is not None:
        valid_from_epoch = obs.observed_at.timestamp()
    else:
        valid_from_epoch = None
    valid_to_epoch = obs.valid_to.timestamp() if obs.valid_to is not None else None

    return SubconsciousChunk(
        chunk_id=obs.id,
        layer="semantic",
        content=f"[redacted:{obs.id}:rev={obs.revision}]",
        src=obs.src,
        written_by=obs.provider or "unknown",
        caused_by=caused_by,
        conscious_hash=obs.source_event,
        base_trust=obs.base_trust,
        conditions=conditions,
        expiry=expiry_epoch,
        pipeline_id=obs.pipeline_id or (obs.scope_id if obs.scope == "pipeline" else None),
        scope=obs.scope,
        zone="working",
        source_refs=source_refs,
        valid_from=valid_from_epoch,
        valid_to=valid_to_epoch,
        superseded_by=obs.superseded_by,
        verified=obs.verified,
    )


class ImmutableRecordStore:
    """In-memory, read-only ``BaseStore`` surface for pure ``explain_chunk`` execution.

    Holds frozen copies of chunk records, alias mappings, and typed edges so
    both synthetic ``Observation`` snapshots and awaited ``AsyncPgvectorStore``
    reads execute ``ncp.provenance.explain_chunk`` synchronously without I/O.
    """

    def __init__(
        self,
        *,
        records: Mapping[str, Mapping[str, Any]],
        aliases: Mapping[str, str],
        edges: Sequence[ChunkEdge],
        observations: Mapping[str, Observation] | None = None,
    ) -> None:
        self._records: dict[str, dict[str, Any]] = {
            cid: {"chunk": rec.get("chunk"), "tombstoned": bool(rec.get("tombstoned", False))}
            for cid, rec in records.items()
        }
        self._aliases: dict[str, str] = dict(aliases)
        self._edges: tuple[ChunkEdge, ...] = tuple(edges)
        self._observations: dict[str, Observation] = dict(observations or {})

    @classmethod
    def from_observations(
        cls,
        observations: Sequence[Observation],
        *,
        extra_edges: Sequence[ChunkEdge] = (),
        extra_aliases: Mapping[str, str] = (),  # type: ignore[assignment]
    ) -> "ImmutableRecordStore":
        records: dict[str, dict[str, Any]] = {}
        aliases: dict[str, str] = dict(extra_aliases) if isinstance(extra_aliases, Mapping) else {}
        edges: list[ChunkEdge] = list(extra_edges)
        obs_map: dict[str, Observation] = {}
        seen_edges: set[tuple[str, str, str]] = {
            (e.src_chunk_id, e.dst_chunk_id, e.edge_type) for e in edges
        }

        for obs in observations:
            obs_map[obs.id] = obs
            if obs.aliased_to:
                aliases[obs.id] = obs.aliased_to
                if obs.tombstoned:
                    records[obs.id] = {"chunk": None, "tombstoned": True}
                    continue
            chunk = observation_to_chunk(obs)
            records[obs.id] = {"chunk": None if obs.tombstoned else chunk, "tombstoned": obs.tombstoned}
            for parent_id in obs.parent_ids:
                if parent_id != obs.id:
                    key = (obs.id, parent_id, "derived_from")
                    if key not in seen_edges:
                        seen_edges.add(key)
                        edges.append(
                            ChunkEdge(
                                src_chunk_id=obs.id,
                                dst_chunk_id=parent_id,
                                edge_type="derived_from",
                                created_by=obs.provider or "snapshot",
                            )
                        )
            for contra_id in obs.contradicted_by:
                if contra_id != obs.id:
                    key = (contra_id, obs.id, "contradicts")
                    if key not in seen_edges:
                        seen_edges.add(key)
                        edges.append(
                            ChunkEdge(
                                src_chunk_id=contra_id,
                                dst_chunk_id=obs.id,
                                edge_type="contradicts",
                                created_by="snapshot",
                            )
                        )
            if obs.dissent_from and obs.dissent_from != obs.id:
                key = (obs.id, obs.dissent_from, "contradicts")
                if key not in seen_edges:
                    seen_edges.add(key)
                    edges.append(
                        ChunkEdge(
                            src_chunk_id=obs.id,
                            dst_chunk_id=obs.dissent_from,
                            edge_type="contradicts",
                            created_by=obs.provider or "snapshot",
                        )
                    )

        return cls(records=records, aliases=aliases, edges=edges, observations=obs_map)

    def get_observation(self, chunk_id: str) -> Observation | None:
        return self._observations.get(chunk_id)

    def get_chunk_records_by_ids(self, ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        return {cid: dict(self._records[cid]) for cid in ids if cid in self._records}

    def get_chunks_by_ids(
        self, ids: Sequence[str], *, as_of: float | None = None
    ) -> list[SubconsciousChunk]:
        out: list[SubconsciousChunk] = []
        for cid in ids:
            rec = self._records.get(cid)
            if not rec or rec.get("tombstoned"):
                continue
            chunk = rec.get("chunk")
            if chunk is None:
                continue
            if as_of is not None and chunk.valid_to is not None and float(chunk.valid_to) <= as_of:
                continue
            out.append(chunk)
        return out

    def get_chunk_aliases_for(self, ids: Sequence[str]) -> dict[str, str]:
        out: dict[str, str] = {}
        frontier = list(ids)
        seen: set[str] = set()
        while frontier:
            nxt: list[str] = []
            for cid in frontier:
                if cid in seen:
                    continue
                seen.add(cid)
                target = self._aliases.get(cid)
                if target and target != cid:
                    out[cid] = target
                    if target not in seen:
                        nxt.append(target)
            frontier = nxt
        return out

    def get_chunk_edges(
        self,
        chunk_ids: Sequence[str],
        *,
        edge_types: Sequence[str] | None = None,
        direction: str = "out",
        limit: int | None = 200,
    ) -> list[ChunkEdge]:
        id_set = set(chunk_ids)
        type_set = set(edge_types) if edge_types else None
        matched: list[ChunkEdge] = []
        for edge in self._edges:
            if type_set is not None and edge.edge_type not in type_set:
                continue
            if direction == "out" and edge.src_chunk_id in id_set:
                matched.append(edge)
            elif direction == "in" and edge.dst_chunk_id in id_set:
                matched.append(edge)
            elif direction == "both" and (edge.src_chunk_id in id_set or edge.dst_chunk_id in id_set):
                matched.append(edge)
        if limit is not None:
            return matched[: max(0, int(limit))]
        return matched


async def load_store_records_async(
    store: Any,
    seed_ids: Sequence[str],
    *,
    max_depth: int = 8,
) -> ImmutableRecordStore:
    """Await async store provenance reads into an immutable in-memory store.

    Never invokes any blocking DB driver in the event loop. Works with
    ``AsyncPgvectorStore`` or any store exposing ``async_get_chunk_records_by_ids``,
    ``async_get_chunk_aliases_for``, and ``async_get_chunk_edges``.
    """
    records: dict[str, dict[str, Any]] = {}
    aliases: dict[str, str] = {}
    edges: list[ChunkEdge] = []
    seen_edges: set[tuple[str, str, str]] = set()
    visited: set[str] = set()
    queue: deque[tuple[str, int]] = deque((cid, 0) for cid in dict.fromkeys(seed_ids) if cid)
    enqueued: set[str] = {cid for cid, _ in queue}

    while queue:
        level_items: list[tuple[str, int]] = []
        level_depth = queue[0][1]
        while queue and queue[0][1] == level_depth:
            cid, depth = queue.popleft()
            if cid in visited:
                continue
            visited.add(cid)
            level_items.append((cid, depth))
        if not level_items:
            continue

        batch_ids = [cid for cid, _ in level_items]
        batch_records = await store.async_get_chunk_records_by_ids(batch_ids)
        batch_aliases = await store.async_get_chunk_aliases_for(batch_ids)
        records.update(batch_records)
        aliases.update(batch_aliases)

        edge_limit = max(200, len(batch_ids) * 50)
        out_edges = await store.async_get_chunk_edges(batch_ids, direction="out", limit=edge_limit)
        in_contra = await store.async_get_chunk_edges(
            batch_ids, edge_types=["contradicts"], direction="in", limit=edge_limit
        )
        for edge in (*out_edges, *in_contra):
            key = (edge.src_chunk_id, edge.dst_chunk_id, edge.edge_type)
            if key not in seen_edges:
                seen_edges.add(key)
                edges.append(edge)

        alias_targets = sorted({t for t in batch_aliases.values() if t and t not in records})
        contra_neighbors = sorted(
            {
                e.src_chunk_id if e.dst_chunk_id in batch_ids else e.dst_chunk_id
                for e in (*out_edges, *in_contra)
                if e.edge_type == "contradicts"
            }
            - records.keys()
        )
        extra_ids = sorted(set(alias_targets) | set(contra_neighbors))
        if extra_ids:
            records.update(await store.async_get_chunk_records_by_ids(extra_ids))

        out_by_src: dict[str, list[ChunkEdge]] = {}
        for edge in out_edges:
            out_by_src.setdefault(edge.src_chunk_id, []).append(edge)

        for cid, depth in level_items:
            aliased_to = batch_aliases.get(cid)
            rec = batch_records.get(cid)
            chunk: SubconsciousChunk | None = rec.get("chunk") if rec else None
            if chunk is None:
                if aliased_to and aliased_to not in enqueued:
                    enqueued.add(aliased_to)
                    queue.appendleft((aliased_to, depth))
                continue

            next_ids: list[str] = []
            if aliased_to:
                next_ids.append(aliased_to)
            if chunk.caused_by:
                next_ids.append(chunk.caused_by)
            if chunk.evidence_id:
                next_ids.append(chunk.evidence_id)
            if chunk.raw_ref:
                next_ids.append(chunk.raw_ref)
            next_ids.extend(parse_supersedes_ids(chunk.supersedes))
            next_ids.extend(chunk.source_refs)
            for edge in out_by_src.get(cid, ()):
                next_ids.append(edge.dst_chunk_id)

            if depth < max_depth:
                for dst in next_ids:
                    if dst and dst != cid and dst not in enqueued:
                        enqueued.add(dst)
                        queue.append((dst, depth + 1))

    return ImmutableRecordStore(records=records, aliases=aliases, edges=edges)


def _validate_policy_args(
    *,
    scope_id: str,
    policy_revision: str,
    as_of: object,
) -> datetime:
    if not scope_id or not isinstance(scope_id, str) or not scope_id.strip():
        raise PolicyContextError("Missing policy context: scope_id is required")
    if not policy_revision or not isinstance(policy_revision, str) or not policy_revision.strip():
        raise PolicyContextError("Missing policy context: policy_revision is required")
    return ensure_utc_datetime(as_of, "as_of")


def _guarded_scope(
    boundary: Boundary,
    *,
    principal_id: str | None,
    pipeline_id: str | None,
    access_filter: AccessFilter | None,
    visible_pipelines: Sequence[str] | None,
) -> tuple[str, str, AccessFilter | None, tuple[str, ...]]:
    """Scope of a guarded capture: the guard's own, which arguments may narrow but not change."""
    from ncp.integration.visibility import intersect_filters

    if principal_id not in (None, boundary.principal):
        raise PolicyContextError("principal_id does not match the guard")
    if pipeline_id not in (None, boundary.pipeline_id):
        raise PolicyContextError("pipeline_id does not match the guard")
    visible: tuple[str, ...] = (boundary.pipeline_id,)
    if visible_pipelines is not None and boundary.pipeline_id not in visible_pipelines:
        visible = ()
    return (
        boundary.principal,
        boundary.pipeline_id,
        intersect_filters(boundary.access_filter, access_filter),
        visible,
    )


def _reference_head(reference: str) -> str:
    """The chunk id in a reference; evidence cites ``<chunk_id>@<fingerprint>``."""
    head, _, fingerprint = reference.rpartition("@")
    if head and len(fingerprint) == 16 and all(c in "0123456789abcdef" for c in fingerprint):
        return head
    return reference


def _chunk_references(chunk: SubconsciousChunk) -> list[str]:
    """Every id a chunk names, in reference fields and in metadata that a snapshot copies."""
    meta = _parse_chunk_metadata(chunk)
    refs = [chunk.caused_by, chunk.evidence_id, chunk.raw_ref, chunk.superseded_by, *chunk.source_refs]
    refs.extend(parse_supersedes_ids(chunk.supersedes))
    refs.extend(meta.get(name) for name in ("dissent_from", *_FREE_TEXT_IDS))
    return [_reference_head(str(ref)) for ref in refs if ref]


# A guarded snapshot is captured by steps that are the same for sync and async
# stores: each yields a method name and its arguments and is sent the result.
_Steps = Generator[tuple[str, tuple[Any, ...], dict[str, Any]], Any, Any]


def _in_scope(resolution: Resolution, scope: InsightScope) -> Resolution:
    """The guard's answer, narrowed to what this capture asked for.

    Every name in a guarded snapshot is checked against this one answer. A
    chunk that a stricter request leaves out must not appear as a parent, a
    contradiction, a task result or in an outcome either.
    """
    return resolution.only(lambda chunk: scope.allows(
        pipeline_id=chunk.pipeline_id, scope=chunk.scope, base_trust=chunk.base_trust,
        verified=chunk.verified, src=chunk.src,
    ))


def _drive(steps: _Steps, store: Any, guard: ReadGuard, scope: InsightScope) -> Any:
    result = None
    while True:
        try:
            name, args, kwargs = steps.send(result)
        except StopIteration as done:
            return done.value
        if name == "resolve":
            result = _in_scope(guard.resolve(*args), scope)
        else:
            result = getattr(store, name)(*args, **kwargs)


async def _drive_async(steps: _Steps, store: Any, guard: AsyncReadGuard, scope: InsightScope) -> Any:
    result = None
    while True:
        try:
            name, args, kwargs = steps.send(result)
        except StopIteration as done:
            return done.value
        if name == "resolve":
            result = _in_scope(await guard.resolve(*args), scope)
        else:
            result = await getattr(store, f"async_{name}")(*args, **kwargs)


def _list_readable(pipeline_id: str, limit: int, *, paged: bool) -> _Steps:
    """``(ids, reasons why this is not everything)``: the newest ``limit`` readable chunks.

    Both count readable chunks only. Otherwise the limit at which a listing
    becomes complete would tell how many chunks were left out.
    """
    for _ in range(_LISTING_ATTEMPTS):
        kept: dict[str, None] = {}
        seen: set[str] = set()
        total: int | None = None
        looked_at = 0
        size = _PAGE if paged else limit + 1
        reasons: set[str] = set()
        moved = False
        while True:
            if paged:
                page = yield "list_chunks", (), {"pipeline_id": pipeline_id, "limit": size, "offset": looked_at}
                rows = [str(row["chunk_id"]) for row in page.get("chunks", [])]
                # Rows that came or went, or moved to the front, shift the next page past others.
                moved = moved or not seen.isdisjoint(rows) or page.get("total") != (total if seen else page.get("total"))
                total = page.get("total")
            else:
                # No as_of: that would drop rows after the limit was applied.
                page = yield "graph_data", (), {"pipeline_id": pipeline_id, "limit": size}
                rows = [str(row["chunk_id"]) for row in page.get("nodes", [])]
            found = [chunk_id for chunk_id in rows if chunk_id not in seen]
            seen.update(found)
            readable: Resolution = yield "resolve", (found,), {}
            if not readable.complete:
                reasons.add("unresolved_references")
            kept.update((chunk_id, None) for chunk_id in found if chunk_id in readable)
            if len(kept) > limit:
                return list(kept)[:limit], reasons | {_BOUNDED[paged]}
            if len(rows) < size:
                break
            looked_at += len(rows)
            size = size if paged else size * 2
        if not moved:
            return list(kept), reasons
    return list(kept), reasons | {_BOUNDED[paged]}


def _list_authorized_outcomes(scope: InsightScope, pipeline_id: str, limit: int) -> _Steps:
    """The newest ``limit`` outcomes that rest on readable chunks only.

    Others do not count towards ``limit``. Outcomes are looked for among the
    newest ``_MAX_OUTCOMES`` of the store, which is as many as it lists.
    """
    size = min(limit, _MAX_OUTCOMES)
    while True:
        rows = yield "list_outcomes", (), {"limit": size}
        readable: Resolution = yield "resolve", ({str(c) for o in rows for c in o.chunk_ids if c},), {}
        records = {chunk_id: {"chunk": record.chunk} for chunk_id, record in readable.records.items()}
        allowed = {o.outcome_id for o in _filter_authorized_outcomes(rows, records, scope, pipeline_id, readable)}
        found = [o for o in rows if o.outcome_id in allowed]
        if len(found) >= limit or len(rows) < size or size >= _MAX_OUTCOMES:
            return found[:limit]
        size = min(size * 4, _MAX_OUTCOMES)


def _walk_ancestry(ids: Sequence[str], as_of: float) -> _Steps:
    """``(ancestors by id, complete)`` for everything readable that ``ids`` were derived from.

    A snapshot does not follow typed edges, so a chunk that is linked to a held
    one only through them would look like independent evidence. The walk stops
    at what cannot be read: nothing behind it matters, and how far that goes
    must not show.
    """
    ancestors: dict[str, set[str]] = {}
    complete = True
    seen = set(ids)
    frontier = list(ids)
    for _ in range(_MAX_ANCESTRY_HOPS):
        if not frontier or len(seen) > _MAX_ANCESTRY:
            break
        readable: Resolution = yield "resolve", (frontier, as_of), {}
        complete = complete and readable.complete
        frontier = [cid for cid in frontier if cid in readable]
        edges = yield "get_chunk_edges", (frontier,), {
            "edge_types": _LINEAGE_EDGES, "direction": "out", "limit": None,
        }
        for edge in edges:
            ancestors.setdefault(edge.src_chunk_id, set()).add(edge.dst_chunk_id)
        for cid in frontier:
            chunk = readable.records[cid].chunk
            # An id that was merged away leads to the chunk that replaced it.
            behind = _lineage_references(chunk) if chunk.chunk_id == cid else {chunk.chunk_id}
            ancestors.setdefault(cid, set()).update(behind)
        frontier = sorted({a for cid in frontier for a in ancestors.get(cid, ())} - seen)
        seen.update(frontier)
    return ancestors, complete and not frontier


def _lineage_references(chunk: SubconsciousChunk) -> set[str]:
    refs = [chunk.caused_by, chunk.evidence_id, chunk.raw_ref, *chunk.source_refs]
    refs.extend(parse_supersedes_ids(chunk.supersedes))
    return {_reference_head(ref) for ref in refs if ref} - {chunk.chunk_id}


def _guarded_facts(
    ids: Sequence[str],
    records: Mapping[str, Mapping[str, Any]],
    contradictions: Sequence[ChunkEdge],
    raw_outcomes: Sequence[Any],
    raw_tasks: Sequence[Any],
    as_of: float,
) -> _Steps:
    """``(resolution of every id the snapshot could name, ids with an unreadable ancestor, complete)``."""
    ancestors, complete = yield from _walk_ancestry(ids, as_of)
    # Not the references of a chunk that cannot be read: its own chains must not show in ``complete``.
    records = {cid: record for cid, record in records.items() if cid in ancestors}
    named: dict[str, None] = dict.fromkeys([*ids, *ancestors])
    for parents in ancestors.values():
        named.update(dict.fromkeys(parents))
    for record in records.values():
        if record.get("chunk") is not None:
            named.update(dict.fromkeys(_chunk_references(record["chunk"])))
    for edge in contradictions:
        if edge.dst_chunk_id in records:
            named.update({edge.src_chunk_id: None, edge.dst_chunk_id: None})
    for outcome in raw_outcomes:
        named.update((str(cid), None) for cid in (getattr(outcome, "chunk_ids", ()) or ()) if cid)
    for task in raw_tasks:
        named.update((str(cid), None) for cid in task.result_chunk_ids if cid)
    readable: Resolution = yield "resolve", (list(named), as_of), {}

    descendants: dict[str, list[str]] = {}
    for child, parents in ancestors.items():
        for parent in parents:
            descendants.setdefault(parent, []).append(child)
    queue = [cid for cid in named if cid in descendants and cid not in readable]
    tainted: set[str] = set()
    while queue:
        for child in descendants.get(queue.pop(), ()):
            if child not in tainted:
                tainted.add(child)
                queue.append(child)
    return readable, tainted, complete and readable.complete


def _readable_observation(
    observation: Observation, metadata: Mapping[str, Any], readable: Resolution, tainted: bool
) -> Observation:
    """Drop every trace of what ``readable`` does not contain.

    An objection by, or to, something the caller cannot read is no objection.
    An unreadable source or successor stays as :data:`UNRESOLVED_REFERENCE`, so
    the item is neither independent nor current by mistake. ``tainted`` says
    that some ancestor, however far away, is unreadable.
    """

    def known(reference: str) -> bool:
        return _reference_head(reference) in readable

    parents = [ref if known(ref) else UNRESOLVED_REFERENCE for ref in observation.parent_ids]
    if tainted:
        parents.append(UNRESOLVED_REFERENCE)
    successor = observation.superseded_by
    dissent = observation.dissent_from
    update: dict[str, Any] = {
        "parent_ids": tuple(dict.fromkeys(parents)),
        "contradicted_by": tuple(ref for ref in observation.contradicted_by if known(ref)),
        "superseded_by": successor if successor is None or known(successor) else UNRESOLVED_REFERENCE,
        "dissent_from": dissent if dissent is None or known(dissent) else None,
    }
    for name in _FREE_TEXT_IDS:
        value = metadata.get(name)  # a computed revision or digest is no reference
        if value and not readable.may_name(_reference_head(str(value))):
            update[name] = UNRESOLVED_REFERENCE
    return observation.model_copy(update=update)


def _build_observations(
    ids: Sequence[str],
    records: Mapping[str, Mapping[str, Any]],
    aliases: Mapping[str, str],
    contradictions: Sequence[ChunkEdge],
    scope: InsightScope,
    *,
    captured_at: datetime,
    readable: Resolution | None,
    tainted: Collection[str] = (),
) -> tuple[Observation, ...]:
    contra_map: dict[str, list[str]] = {}
    for edge in contradictions:
        contra_map.setdefault(edge.dst_chunk_id, []).append(edge.src_chunk_id)
    observations: list[Observation] = []
    for cid in ids:
        rec = records.get(cid)
        if not rec or rec.get("chunk") is None or (readable is not None and cid not in readable):
            continue
        chunk: SubconsciousChunk = rec["chunk"]
        if readable is not None:
            # The version that was judged, not one that was loaded before it.
            chunk = readable.records[cid].chunk
            if chunk.chunk_id != cid:
                continue  # merged away meanwhile
        if not scope.allows(
            pipeline_id=chunk.pipeline_id,
            scope=chunk.scope,
            base_trust=chunk.base_trust,
            verified=chunk.verified,
            src=chunk.src,
        ):
            continue
        if readable is not None:
            # References are free text. One that is no id would fail validation, with others in the message.
            update: dict[str, Any] = {
                name: UNRESOLVED_REFERENCE
                for name in ("caused_by", "evidence_id", "raw_ref", "superseded_by")
                if getattr(chunk, name) and _reference_head(getattr(chunk, name)) not in readable
            }
            update["source_refs"] = [
                ref if _reference_head(ref) in readable else UNRESOLVED_REFERENCE for ref in chunk.source_refs
            ]
            chunk = chunk.model_copy(update=update)
        try:
            observation = chunk_to_observation(
                chunk,
                tombstoned=bool(rec.get("tombstoned", False)),
                aliased_to=aliases.get(cid),
                contradicted_by=contra_map.get(cid, ()),
                created_at=rec.get("created_at"),
                captured_at=captured_at,
            )
        except ValueError:
            if readable is None:
                raise
            raise SnapshotValidationError("a chunk has metadata that cannot be used in a snapshot") from None
        observations.append(
            observation if readable is None
            else _readable_observation(observation, _parse_chunk_metadata(chunk), readable, cid in tainted)
        )
    return tuple(observations)


def _build_tasks(
    raw_tasks: Sequence[Any], scope: InsightScope, readable: Resolution | None
) -> tuple[tuple[TaskInfo, ...], str | None]:
    """The visible tasks, and an error if one could not be converted (the list is then incomplete)."""
    tasks: list[TaskInfo] = []
    try:
        for t in raw_tasks:
            if scope.allows(pipeline_id=t.pipeline_id):
                tasks.append(
                    TaskInfo(
                        task_id=t.task_id,
                        pipeline_id=t.pipeline_id,
                        status=t.status
                        if t.status in {"open", "claimed", "running", "done", "failed", "cancelled"}
                        else "open",
                        affected_ids=tuple(cid for cid in t.result_chunk_ids if readable is None or cid in readable),
                    )
                )
    except Exception as exc:
        return tuple(tasks), type(exc).__name__ if readable is not None else f"{type(exc).__name__}: {exc}"
    return tuple(tasks), None


def _filter_authorized_outcomes(
    raw_outcomes: Sequence[Any],
    chunk_records: Mapping[str, Mapping[str, Any]],
    scope: InsightScope,
    requested_pipeline: str | None = None,
    readable: Resolution | None = None,
) -> tuple[Outcome, ...]:
    """Filter outcomes strictly by authorized chunk & pipeline ownership.

    Excludes:
    - unscoped outcomes (``chunk_ids`` empty: authorization cannot be established)
    - outcomes with any missing, tombstoned, or unauthorized chunk (mixed-access rejected)
    - outcomes with an explicit foreign ``pipeline_id`` attribute
    - outcomes or non-global chunks outside ``requested_pipeline`` when set
    - with ``readable``, outcomes that rest on any chunk the caller cannot read now
    """
    authorized: list[Outcome] = []
    for o in raw_outcomes:
        outcome_pipeline = getattr(o, "pipeline_id", None)
        if outcome_pipeline is not None:
            outcome_pid = str(outcome_pipeline)
            if not scope.allows(pipeline_id=outcome_pid):
                continue
            if requested_pipeline is not None and outcome_pid not in (requested_pipeline, "global"):
                continue
        cids = tuple(str(c) for c in (getattr(o, "chunk_ids", ()) or ()) if c)
        if not cids:
            # Unscoped outcome cannot establish authorization
            continue
        if readable is not None and not all(cid in readable for cid in cids):
            continue
        all_allowed = True
        for cid in cids:
            rec = chunk_records.get(cid)
            if not rec or rec.get("tombstoned"):
                all_allowed = False
                break
            chunk: SubconsciousChunk | None = rec.get("chunk")
            if chunk is None:
                all_allowed = False
                break
            if not scope.allows(
                pipeline_id=chunk.pipeline_id,
                scope=chunk.scope,
                base_trust=chunk.base_trust,
                verified=chunk.verified,
                src=chunk.src,
            ):
                all_allowed = False
                break
            if (
                requested_pipeline is not None
                and chunk.scope != "global"
                and chunk.pipeline_id != requested_pipeline
            ):
                all_allowed = False
                break
        if not all_allowed:
            continue
        authorized.append(
            Outcome(
                outcome_id=str(getattr(o, "outcome_id", "")) or None,
                task_id=str(getattr(o, "turn_id", None) or getattr(o, "outcome_id", "unknown_task")),
                quality=1.0 if bool(getattr(o, "success", False)) else 0.0,
                tokens=0,
                model_family=str(getattr(o, "model", None) or "default"),
                seed=0,
                chunk_ids=cids,
                eval_source=str(getattr(o, "eval_source", "self_report")),
            )
        )
    return tuple(authorized)


def capture_snapshot_sync(
    store: Any,
    *,
    scope_id: str,
    policy_revision: str,
    as_of: object,
    principal_id: str | None = None,
    turn_id: str = "snapshot_turn",
    task_class: str = "analysis",
    access_filter: AccessFilter | None = None,
    visible_pipelines: Sequence[str] | None = None,
    pipeline_id: str | None = None,
    seed_ids: Sequence[str] = (),
    limit: int = 500,
    guard: ReadGuard | None = None,
) -> Snapshot:
    """Capture an immutable, policy-scoped ``Snapshot`` v1 from a synchronous NCP store.

    With ``guard`` the capture runs in the guard's scope and leaves out what its
    principal may not read now. Quarantined chunks look exactly like missing ones.
    """
    if guard is not None:
        guard.require_store(store)
        principal_id, pipeline_id, access_filter, visible_pipelines = _guarded_scope(
            guard.boundary(),
            principal_id=principal_id,
            pipeline_id=pipeline_id,
            access_filter=access_filter,
            visible_pipelines=visible_pipelines,
        )
    as_of_dt = _validate_policy_args(scope_id=scope_id, policy_revision=policy_revision, as_of=as_of)
    scope = InsightScope(
        scope_id=scope_id,
        policy_revision=policy_revision,
        principal_id=principal_id,
        as_of=as_of_dt,
        visible_pipelines=tuple(visible_pipelines) if visible_pipelines is not None else None,
        access_filter=access_filter,
    )

    search_complete = True
    search_reasons: list[str] = []
    ids: list[str] = list(dict.fromkeys(str(cid) for cid in seed_ids if cid))

    if ids:
        # Seed-only captures do not scan the full store.
        search_complete = False
        search_reasons.append("seed_only_capture")
    elif guard is not None and (hasattr(store, "list_chunks") or hasattr(store, "graph_data")):
        # An async store behind its bridge can only list through graph_data.
        paged = hasattr(store, "list_chunks")
        ids, unlisted = _drive(_list_readable(str(pipeline_id), limit, paged=paged), store, guard, scope)
        search_complete = not unlisted
        search_reasons.extend(unlisted)
    elif hasattr(store, "list_chunks"):
        offset = 0
        total_reported: int | None = None
        while len(ids) < limit:
            page_limit = min(200, max(1, limit - len(ids)))
            page = store.list_chunks(pipeline_id=pipeline_id, limit=page_limit, offset=offset)
            if not isinstance(page, Mapping):
                search_complete = False
                search_reasons.append("invalid_list_chunks_response")
                break
            if total_reported is None and "total" in page:
                total_reported = int(page["total"])
            chunk_dicts = page.get("chunks", [])
            if not chunk_dicts:
                break
            page_ids: list[str] = []
            for item in chunk_dicts:
                if isinstance(item, Mapping) and item.get("chunk_id"):
                    cid = str(item["chunk_id"])
                    page_ids.append(cid)
            ids.extend(page_ids)
            offset += len(chunk_dicts)
            if total_reported is not None and offset >= total_reported:
                break
            if len(chunk_dicts) < page_limit:
                break
        ids = list(dict.fromkeys(ids))
        if total_reported is not None and len(ids) < total_reported:
            search_complete = False
            search_reasons.append("bounded_chunk_scan")
    else:
        search_complete = False
        search_reasons.append("store_lacks_list_chunks")

    records = store.get_chunk_records_by_ids(ids) if ids else {}
    aliases = store.get_chunk_aliases_for(ids) if ids else {}
    # A bounded list would let objections the caller cannot read push out one they can.
    edge_limit = max(200, len(ids) * 10) if guard is None else None
    edges = (
        store.get_chunk_edges(
            ids, edge_types=["contradicts"], direction="in", limit=edge_limit
        )
        if ids
        else []
    )

    raw_outcomes: list[Any] = []
    if hasattr(store, "list_outcomes"):
        raw_outcomes = store.list_outcomes(limit=limit) if guard is None else _drive(
            _list_authorized_outcomes(scope, str(pipeline_id), limit), store, guard, scope)
    raw_tasks: list[Any] = []
    task_list_complete = True
    task_list_error: str | None = None
    if hasattr(store, "list_tasks"):
        task_cap = min(50, limit)
        try:
            raw_tasks = list(store.list_tasks(pipeline_id=pipeline_id, limit=task_cap))
            if len(raw_tasks) >= task_cap:
                task_list_complete = False
                task_list_error = "bounded_task_list"
        except Exception as exc:
            task_list_complete = False
            task_list_error = type(exc).__name__ if guard is not None else f"{type(exc).__name__}: {exc}"

    readable: Resolution | None = None
    tainted: Collection[str] = ()
    if guard is not None:
        readable, tainted, followed = _drive(
            _guarded_facts(ids, records, edges, raw_outcomes, raw_tasks, as_of_dt.timestamp()), store, guard,
            scope,
        )
        if not followed:
            search_complete = False
            search_reasons.append("unresolved_references")

    observations = _build_observations(
        ids,
        records,
        aliases,
        edges,
        scope,
        captured_at=as_of_dt,
        readable=readable,
        tainted=tainted,
    )
    outcome_records = dict(records)
    missing_outcome_cids = sorted(
        {str(cid) for o in raw_outcomes for cid in (getattr(o, "chunk_ids", ()) or ()) if cid}
        - outcome_records.keys()
    )
    if missing_outcome_cids and hasattr(store, "get_chunk_records_by_ids"):
        outcome_records.update(store.get_chunk_records_by_ids(missing_outcome_cids))
    outcomes = _filter_authorized_outcomes(
        raw_outcomes,
        outcome_records,
        scope,
        requested_pipeline=pipeline_id,
        readable=readable,
    )
    tasks, task_error = _build_tasks(raw_tasks, scope, readable)
    if task_error is not None:
        task_list_complete, task_list_error = False, task_error

    return Snapshot(
        scope_id=scope_id,
        policy_revision=policy_revision,
        principal_id=principal_id,
        as_of=as_of_dt,
        turn_id=turn_id,
        task_class=task_class,
        visible_pipelines=scope.visible_pipelines,
        access_filter=access_filter,
        search_complete=search_complete,
        search_reasons=tuple(sorted(set(search_reasons))),
        task_list_complete=task_list_complete,
        task_list_error=task_list_error,
        observations=observations,
        outcomes=outcomes,
        tasks=tasks,
    )


async def capture_snapshot_async(
    store: Any,
    *,
    scope_id: str,
    policy_revision: str,
    as_of: object,
    principal_id: str | None = None,
    turn_id: str = "snapshot_turn",
    task_class: str = "analysis",
    access_filter: AccessFilter | None = None,
    visible_pipelines: Sequence[str] | None = None,
    pipeline_id: str | None = None,
    seed_ids: Sequence[str] = (),
    limit: int = 500,
    guard: AsyncReadGuard | None = None,
) -> Snapshot:
    """Capture an immutable, policy-scoped ``Snapshot`` v1 from an async store.

    Awaits ``async_graph_data``, ``async_get_chunk_records_by_ids``,
    ``async_get_chunk_aliases_for``, ``async_get_chunk_edges``,
    ``async_list_outcomes``, and ``async_list_tasks`` without calling any sync
    DB driver. ``guard`` works as in :func:`capture_snapshot_sync`.
    """
    if guard is not None:
        guard.require_store(store)
        principal_id, pipeline_id, access_filter, visible_pipelines = _guarded_scope(
            await guard.boundary(),
            principal_id=principal_id,
            pipeline_id=pipeline_id,
            access_filter=access_filter,
            visible_pipelines=visible_pipelines,
        )
    as_of_dt = _validate_policy_args(scope_id=scope_id, policy_revision=policy_revision, as_of=as_of)
    scope = InsightScope(
        scope_id=scope_id,
        policy_revision=policy_revision,
        principal_id=principal_id,
        as_of=as_of_dt,
        visible_pipelines=tuple(visible_pipelines) if visible_pipelines is not None else None,
        access_filter=access_filter,
    )

    search_complete = True
    search_reasons: list[str] = []
    ids: list[str] = list(dict.fromkeys(str(cid) for cid in seed_ids if cid))
    if ids:
        search_complete = False
        search_reasons.append("seed_only_capture")
    elif guard is not None and hasattr(store, "async_graph_data"):
        ids, unlisted = await _drive_async(
            _list_readable(str(pipeline_id), limit, paged=False), store, guard, scope
        )
        search_complete = not unlisted
        search_reasons.extend(unlisted)
    elif hasattr(store, "async_graph_data"):
        # Request limit + 1 to detect whether results were truncated by the cap.
        gdata = await store.async_graph_data(
            pipeline_id=pipeline_id, limit=limit + 1, as_of=as_of_dt.timestamp()
        )
        nodes = [
            str(node["chunk_id"])
            for node in gdata.get("nodes", [])
            if isinstance(node, Mapping) and node.get("chunk_id")
        ]
        dedup_nodes = list(dict.fromkeys(nodes))
        if len(dedup_nodes) > limit:
            ids = dedup_nodes[:limit]
            search_complete = False
            search_reasons.append("bounded_async_graph_scan")
        else:
            ids = dedup_nodes
    else:
        search_complete = False
        search_reasons.append("store_lacks_async_graph_data")

    records = await store.async_get_chunk_records_by_ids(ids) if ids else {}
    aliases = await store.async_get_chunk_aliases_for(ids) if ids else {}
    edge_limit = max(200, len(ids) * 10) if guard is None else None
    edges = (
        await store.async_get_chunk_edges(
            ids, edge_types=["contradicts"], direction="in", limit=edge_limit
        )
        if ids
        else []
    )

    raw_outcomes: list[Any] = []
    if hasattr(store, "async_list_outcomes"):
        raw_outcomes = await store.async_list_outcomes(limit=limit) if guard is None else await _drive_async(
            _list_authorized_outcomes(scope, str(pipeline_id), limit), store, guard, scope)
    raw_tasks: list[Any] = []
    task_list_complete = True
    task_list_error: str | None = None
    if hasattr(store, "async_list_tasks"):
        task_cap = min(50, limit)
        try:
            raw_tasks = list(await store.async_list_tasks(pipeline_id=pipeline_id, limit=task_cap))
            if len(raw_tasks) >= task_cap:
                task_list_complete = False
                task_list_error = "bounded_task_list"
        except Exception as exc:
            task_list_complete = False
            task_list_error = type(exc).__name__ if guard is not None else f"{type(exc).__name__}: {exc}"

    readable: Resolution | None = None
    tainted: Collection[str] = ()
    if guard is not None:
        readable, tainted, followed = await _drive_async(
            _guarded_facts(ids, records, edges, raw_outcomes, raw_tasks, as_of_dt.timestamp()), store, guard,
            scope,
        )
        if not followed:
            search_complete = False
            search_reasons.append("unresolved_references")

    observations = _build_observations(
        ids,
        records,
        aliases,
        edges,
        scope,
        captured_at=as_of_dt,
        readable=readable,
        tainted=tainted,
    )
    outcome_records = dict(records)
    missing_outcome_cids = sorted(
        {str(cid) for o in raw_outcomes for cid in (getattr(o, "chunk_ids", ()) or ()) if cid}
        - outcome_records.keys()
    )
    if missing_outcome_cids and hasattr(store, "async_get_chunk_records_by_ids"):
        outcome_records.update(await store.async_get_chunk_records_by_ids(missing_outcome_cids))
    outcomes = _filter_authorized_outcomes(
        raw_outcomes,
        outcome_records,
        scope,
        requested_pipeline=pipeline_id,
        readable=readable,
    )
    tasks, task_error = _build_tasks(raw_tasks, scope, readable)
    if task_error is not None:
        task_list_complete, task_list_error = False, task_error

    return Snapshot(
        scope_id=scope_id,
        policy_revision=policy_revision,
        principal_id=principal_id,
        as_of=as_of_dt,
        turn_id=turn_id,
        task_class=task_class,
        visible_pipelines=scope.visible_pipelines,
        access_filter=access_filter,
        search_complete=search_complete,
        search_reasons=tuple(sorted(set(search_reasons))),
        task_list_complete=task_list_complete,
        task_list_error=task_list_error,
        observations=observations,
        outcomes=outcomes,
        tasks=tasks,
    )


def assert_no_raw_text(payload: Any, *, path: str = "report") -> None:
    """Verify recursively that no raw text fields leak into serialized reports."""
    if isinstance(payload, Mapping):
        for k, v in payload.items():
            key_str = str(k)
            if key_str in _FORBIDDEN_RAW_TEXT_KEYS and v is not None:
                raise SnapshotValidationError(f"Raw text key {key_str!r} is not allowed in {path}")
            assert_no_raw_text(v, path=f"{path}.{key_str}")
    elif isinstance(payload, (list, tuple)):
        for idx, item in enumerate(payload):
            assert_no_raw_text(item, path=f"{path}[{idx}]")


@dataclass
class AccessCheckedCache:
    """Boundary-aware cache that invalidates entries when scope, principal, or access rules change.

    With ``guard``, an entry also needs ``sources``: the resolution it was
    computed from. It is reused only by the same principal in the same
    pipeline, and only while each source can still be read at the same
    revision. Without complete sources it is not kept.
    """

    _entries: dict[str, tuple[str, Any, dict[str, str]]] = field(default_factory=dict)

    def get(self, key: str, scope: InsightScope, *, guard: ReadGuard | None = None) -> Any | None:
        entry = self._entries.get(key)
        if entry is None:
            return None
        boundary, value, revisions = entry
        if boundary != self._boundary(scope, guard) or (guard is not None and not _unchanged(guard, revisions)):
            self._entries.pop(key, None)
            return None
        return value

    def put(
        self, key: str, scope: InsightScope, value: Any, *, guard: ReadGuard | None = None,
        sources: Resolution | None = None,
    ) -> None:
        self._entries.pop(key, None)
        revisions: dict[str, str] = {}
        if guard is not None:
            if (known := _complete_sources(sources)) is None:
                return
            revisions = known
        self._entries[key] = (self._boundary(scope, guard), value, revisions)

    @staticmethod
    def _boundary(scope: InsightScope, guard: ReadGuard | None) -> str:
        return scope.boundary_hash if guard is None else f"{scope.boundary_hash}:{guard.boundary().identity}"

    def invalidate_for_key(self, key: str) -> None:
        self._entries.pop(key, None)

    def clear(self) -> None:
        self._entries.clear()


def _complete_sources(sources: Resolution | None) -> dict[str, str] | None:
    """The revision of each source, or None if they are not known completely."""
    if sources is None or not sources.complete or not sources.records or sources.internal_reasons:
        return None
    return {source_id: record.revision for source_id, record in sources.records.items()}


def _unchanged(guard: ReadGuard, revisions: Mapping[str, str]) -> bool:
    readable = guard.resolve(revisions)
    return all(
        source_id in readable and not readable.records[source_id].stale
        and readable.records[source_id].revision == revision
        for source_id, revision in revisions.items()
    )


def recheck_access_before_export(
    *,
    scope: InsightScope,
    current_scope: InsightScope | None = None,
    exported_ids: Iterable[str] = (),
    records: Mapping[str, Observation] | None = None,
    payload: Mapping[str, Any] | None = None,
    guard: ReadGuard | None = None,
    sources: Resolution | None = None,
) -> None:
    """Recheck scope/principal identity, access boundary, and raw-text exclusion before exporting.

    ``guard`` needs ``sources``, the resolution the result was made from, as
    :class:`AccessCheckedCache` does. It has to contain ``exported_ids``, and
    each of its items must be readable, current and unchanged now.
    """
    exported_ids = list(exported_ids)
    if guard is not None:
        revisions = _complete_sources(sources)
        if revisions is None:
            raise PolicyContextError("a guarded export needs its complete sources")
        if any(cid not in revisions for cid in exported_ids) or not _unchanged(guard, revisions):
            raise PolicyContextError("Export blocked: an item changed or is outside the current access boundary")
    effective = current_scope or scope
    if effective.scope_id != scope.scope_id or effective.principal_id != scope.principal_id:
        raise PolicyContextError(
            "Scope or principal identity mismatch since analysis; export blocked"
        )
    if effective.boundary_hash != scope.boundary_hash:
        raise PolicyContextError(
            "Access policy or filter changed since analysis; cached result invalidated"
        )
    if records is not None:
        for cid in exported_ids:
            obs = records.get(cid)
            if obs is not None and not effective.allows(
                pipeline_id=obs.pipeline_id,
                scope=obs.scope,
                base_trust=obs.base_trust,
                verified=obs.verified,
                src=obs.src,
            ):
                raise PolicyContextError(f"Export blocked: item {cid!r} is outside current access boundary")
    if payload is not None:
        assert_no_raw_text(payload)
