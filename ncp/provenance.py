"""Read-only chunk provenance and lineage walker (P0-C).

Walks ``caused_by``, ``evidence_id``, ``raw_ref``, ``supersedes``,
``source_refs``, typed ``ChunkEdge`` rows, and ``chunk_aliases`` chains to
report source evidence along with expired, superseded, tombstoned,
contradicted, and missing status flags.
"""

from __future__ import annotations

import time
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from ncp.stores.calibration import resolve_chunk_alias
from ncp.stores.graph import parse_supersedes_ids

if TYPE_CHECKING:
    from ncp.context_policy import AccessFilter
    from ncp.stores.base import BaseStore
    from ncp.types import ChunkEdge, SubconsciousChunk


@dataclass(frozen=True, slots=True)
class ProvenanceLink:
    """Directed lineage relationship between two chunk ids."""

    src_chunk_id: str
    dst_chunk_id: str
    relation: str
    weight: float = 1.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "src_chunk_id": self.src_chunk_id,
            "dst_chunk_id": self.dst_chunk_id,
            "relation": self.relation,
            "weight": self.weight,
        }


@dataclass(frozen=True, slots=True)
class ProvenanceNode:
    """Lineage metadata for one chunk in the provenance graph."""

    chunk_id: str
    depth: int
    exists: bool
    redacted: bool = False
    layer: str | None = None
    src: str | None = None
    base_trust: float | None = None
    scope: str | None = None
    pipeline_id: str | None = None
    verified: bool = False
    written_by: str | None = None
    generation: int | None = None
    evidence_id: str | None = None
    raw_ref: str | None = None
    expired: bool = False
    expiry: float | None = None
    superseded: bool = False
    superseded_by: str | None = None
    valid_to: float | None = None
    tombstoned: bool = False
    contradicted_by: tuple[str, ...] = ()
    aliased_to: str | None = None

    @property
    def flags(self) -> list[str]:
        out: list[str] = []
        # A consolidated loser is merged into its keeper, not missing.
        if not self.exists and not self.aliased_to:
            out.append("missing")
        if self.redacted:
            out.append("redacted")
        if self.expired:
            out.append("expired")
        if self.superseded:
            out.append("superseded")
        # A merged loser's tombstone is consolidation bookkeeping, not a removal.
        if self.tombstoned and not (self.aliased_to and not self.exists):
            out.append("tombstoned")
        if self.contradicted_by:
            out.append("contradicted")
        if self.aliased_to:
            out.append("aliased")
        return out

    def to_dict(self) -> dict[str, Any]:
        return {
            "chunk_id": self.chunk_id,
            "depth": self.depth,
            "exists": self.exists,
            "redacted": self.redacted,
            "layer": self.layer,
            "src": self.src,
            "base_trust": self.base_trust,
            "scope": self.scope,
            "pipeline_id": self.pipeline_id,
            "verified": self.verified,
            "written_by": self.written_by,
            "generation": self.generation,
            "evidence_id": self.evidence_id,
            "raw_ref": self.raw_ref,
            "expired": self.expired,
            "expiry": self.expiry,
            "superseded": self.superseded,
            "superseded_by": self.superseded_by,
            "valid_to": self.valid_to,
            "tombstoned": self.tombstoned,
            "contradicted_by": list(self.contradicted_by),
            "aliased_to": self.aliased_to,
            "flags": self.flags,
        }


@dataclass(frozen=True, slots=True)
class ChunkExplanation:
    """Complete read-only lineage explanation for a root chunk id."""

    chunk_id: str
    found: bool
    nodes: list[ProvenanceNode] = field(default_factory=list)
    links: list[ProvenanceLink] = field(default_factory=list)
    root_sources: list[str] = field(default_factory=list)
    root_contradicted: bool = False
    has_expired_source: bool = False
    has_superseded_source: bool = False
    has_contradicted_source: bool = False
    has_tombstoned_source: bool = False
    has_missing_source: bool = False
    has_redacted_source: bool = False
    cycle_detected: bool = False
    max_depth_reached: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "chunk_id": self.chunk_id,
            "found": self.found,
            "root_sources": list(self.root_sources),
            "root_contradicted": self.root_contradicted,
            "has_expired_source": self.has_expired_source,
            "has_superseded_source": self.has_superseded_source,
            "has_contradicted_source": self.has_contradicted_source,
            "has_tombstoned_source": self.has_tombstoned_source,
            "has_missing_source": self.has_missing_source,
            "has_redacted_source": self.has_redacted_source,
            "cycle_detected": self.cycle_detected,
            "max_depth_reached": self.max_depth_reached,
            "nodes": [n.to_dict() for n in self.nodes],
            "links": [lnk.to_dict() for lnk in self.links],
        }


def _fetch_raw_records(store: BaseStore, chunk_ids: list[str]) -> dict[str, dict[str, Any]]:
    """Fetch raw chunk records (including expired/superseded/tombstoned)."""
    if not chunk_ids:
        return {}
    getter = getattr(store, "get_chunk_records_by_ids", None)
    if callable(getter):
        return dict(getter(chunk_ids))
    # Fallback for minimal mock stores without raw record inspection.
    chunks = store.get_chunks_by_ids(chunk_ids)
    return {
        c.chunk_id: {"chunk": c, "tombstoned": False}
        for c in chunks
    }


def _fetch_aliases(store: BaseStore, chunk_ids: list[str]) -> dict[str, str]:
    if not chunk_ids:
        return {}
    getter = getattr(store, "get_chunk_aliases_for", None)
    if callable(getter):
        return dict(getter(chunk_ids))
    return {}


def _drop_hidden(
    store: BaseStore,
    records: dict[str, dict[str, Any]],
    aliases: dict[str, str],
    batch_ids: list[str],
    allows: Callable[[SubconsciousChunk], bool],
) -> None:
    """Make chunks the caller may not see indistinguishable from missing ids.

    A tombstone or alias of a removed chunk is shown only if the chunk it
    forwards to is visible.
    """
    targets = {cid: resolve_chunk_alias(cid, aliases) for cid in batch_ids}
    keepers = _fetch_raw_records(store, sorted({t for c, t in targets.items() if t != c}))
    for cid in batch_ids:
        record = records.get(cid)
        chunk = record.get("chunk") if record is not None else None
        if chunk is None:
            keeper = (keepers.get(targets[cid]) or {}).get("chunk")
            visible = targets[cid] != cid and keeper is not None and allows(keeper)
        else:
            visible = allows(chunk)
        if not visible:
            records.pop(cid, None)
            aliases.pop(cid, None)


def _build_node(
    chunk_id: str,
    depth: int,
    record: dict[str, Any] | None,
    *,
    now: float,
    contradicted_by: tuple[str, ...],
    aliased_to: str | None,
) -> ProvenanceNode:
    if record is None or record.get("chunk") is None:
        tombstoned = bool(record.get("tombstoned", False)) if record is not None else False
        return ProvenanceNode(
            chunk_id=chunk_id,
            depth=depth,
            exists=False,
            tombstoned=tombstoned,
            contradicted_by=contradicted_by,
            aliased_to=aliased_to,
        )
    chunk: SubconsciousChunk = record["chunk"]
    tombstoned = bool(record.get("tombstoned", False))
    expired = chunk.expiry is not None and float(chunk.expiry) <= now
    superseded = (
        chunk.superseded_by is not None
        or (chunk.valid_to is not None and float(chunk.valid_to) <= now)
    )
    return ProvenanceNode(
        chunk_id=chunk.chunk_id,
        depth=depth,
        exists=True,
        redacted=False,
        layer=chunk.layer,
        src=chunk.src,
        base_trust=float(chunk.base_trust),
        scope=chunk.scope,
        pipeline_id=chunk.pipeline_id,
        verified=bool(chunk.verified),
        written_by=chunk.written_by,
        generation=int(chunk.generation),
        evidence_id=chunk.evidence_id,
        raw_ref=chunk.raw_ref,
        expired=expired,
        expiry=chunk.expiry,
        superseded=superseded,
        superseded_by=chunk.superseded_by,
        valid_to=chunk.valid_to,
        tombstoned=tombstoned,
        contradicted_by=contradicted_by,
        aliased_to=aliased_to,
    )


def _detect_directed_cycle(links: list[ProvenanceLink]) -> bool:
    """True iff the lineage links contain a true directed cycle.

    ``contradicts`` is not lineage, and ``aliased_to`` only closes the loop with
    a keeper's own ``supersedes`` record of the loser it absorbed.
    """
    adj: dict[str, list[str]] = {}
    for lnk in links:
        if lnk.relation in ("contradicts", "aliased_to"):
            continue
        adj.setdefault(lnk.src_chunk_id, []).append(lnk.dst_chunk_id)
    state: dict[str, int] = {}  # 0/absent=unvisited, 1=visiting, 2=done

    def _dfs(node: str) -> bool:
        state[node] = 1
        for nxt in adj.get(node, ()):
            st = state.get(nxt, 0)
            if st == 1:
                return True
            if st == 0 and _dfs(nxt):
                return True
        state[node] = 2
        return False

    for start in list(adj):
        if state.get(start, 0) == 0 and _dfs(start):
            return True
    return False


def explain_chunk(
    store: BaseStore,
    chunk_id: str,
    *,
    max_depth: int = 8,
    now: float | None = None,
    access_filter: AccessFilter | None = None,
    visible_pipelines: Iterable[str] | None = None,
    relations: Iterable[str] | None = None,
) -> ChunkExplanation:
    """Walk provenance and lineage edges for ``chunk_id`` (read-only).

    Chunks rejected by ``access_filter`` or outside ``visible_pipelines``
    (global-scope chunks are always inside) are reported exactly like ids that
    do not exist, so the result never confirms that they do.

    ``relations`` limits the walk to those link relations; consolidation
    aliases (``aliased_to``) are always followed. ``contradicted_by`` lists
    chunks in a ``contradicts`` dispute with the node, in either direction.
    """
    if not chunk_id or not isinstance(chunk_id, str):
        raise ValueError("chunk_id must be a non-empty string")
    if max_depth < 0:
        raise ValueError("max_depth must be >= 0")

    current_time = time.time() if now is None else float(now)
    visited: dict[str, int] = {}
    enqueued: set[str] = {chunk_id}
    nodes: list[ProvenanceNode] = []
    links: list[ProvenanceLink] = []
    seen_links: set[tuple[str, str, str]] = set()
    max_depth_reached = False

    visible = None if visible_pipelines is None else frozenset(visible_pipelines)
    followed = None if relations is None else frozenset(relations) | {"aliased_to"}
    restricted = visible is not None or access_filter is not None

    def _allows(chunk: SubconsciousChunk) -> bool:
        if visible is not None and chunk.scope != "global" and chunk.pipeline_id not in visible:
            return False
        return access_filter is None or access_filter.allows_chunk(chunk)

    queue: deque[tuple[str, int]] = deque([(chunk_id, 0)])
    alias_map: dict[str, str] = {}

    while queue:
        level_items: list[tuple[str, int]] = []
        level_depth = queue[0][1]
        while queue and queue[0][1] == level_depth:
            cid, d = queue.popleft()
            if cid in visited:
                continue
            visited[cid] = d
            level_items.append((cid, d))
        if not level_items:
            continue

        batch_ids = [cid for cid, _ in level_items]
        records = _fetch_raw_records(store, batch_ids)
        new_aliases = _fetch_aliases(store, batch_ids)
        if restricted:
            _drop_hidden(store, records, new_aliases, batch_ids, _allows)
        alias_map.update(new_aliases)

        edge_limit = max(200, len(batch_ids) * 50)
        out_edges: list[ChunkEdge] = store.get_chunk_edges(batch_ids, direction="out", limit=edge_limit)
        in_edges: list[ChunkEdge] = store.get_chunk_edges(
            batch_ids, edge_types=["contradicts"], direction="in", limit=edge_limit
        )

        # Group outgoing edges, and contradicts edges of either direction, by node id.
        out_by_src: dict[str, list[ChunkEdge]] = {}
        for edge in out_edges:
            out_by_src.setdefault(edge.src_chunk_id, []).append(edge)
        contradicts_by_id: dict[str, set[str]] = {}
        for edge in in_edges:
            if edge.edge_type == "contradicts":
                contradicts_by_id.setdefault(edge.dst_chunk_id, set()).add(edge.src_chunk_id)
        for edge in out_edges:
            if edge.edge_type == "contradicts":
                contradicts_by_id.setdefault(edge.src_chunk_id, set()).add(edge.dst_chunk_id)

        contra_records: dict[str, dict[str, Any]] = dict(records)
        if restricted:
            allowed_batch_ids = [
                cid for cid, _ in level_items if (records.get(cid) or {}).get("chunk") is not None
            ]
            neighbor_ids = {nid for cid in allowed_batch_ids for nid in contradicts_by_id.get(cid, set())}
            neighbor_ids.update(
                edge.dst_chunk_id
                for cid in allowed_batch_ids
                for edge in out_by_src.get(cid, [])
                if edge.edge_type == "contradicts"
            )
            missing_neighbor_ids = sorted(neighbor_ids - contra_records.keys())
            if missing_neighbor_ids:
                contra_records.update(_fetch_raw_records(store, missing_neighbor_ids))

        def _neighbor_allowed(nid: str) -> bool:
            if not restricted:
                return True
            nrec = contra_records.get(nid)
            nchunk: SubconsciousChunk | None = nrec.get("chunk") if nrec is not None else None
            return nchunk is not None and _allows(nchunk)

        for cid, depth in level_items:
            record = records.get(cid)
            chunk_obj: SubconsciousChunk | None = record.get("chunk") if record is not None else None
            raw_alias = resolve_chunk_alias(cid, alias_map)
            aliased_to = raw_alias if raw_alias != cid else None
            raw_contra = contradicts_by_id.get(cid, set())
            if restricted:
                # A node without a visible chunk must look like an unknown id.
                raw_contra = {n for n in raw_contra if _neighbor_allowed(n)} if chunk_obj is not None else set()
            contradicted_tuple = tuple(sorted(raw_contra))

            node = _build_node(
                cid,
                depth,
                record,
                now=current_time,
                contradicted_by=contradicted_tuple,
                aliased_to=aliased_to,
            )
            nodes.append(node)

            if not node.exists:
                # Never traverse outgoing links from a missing (or hidden)
                # node, except from a merged loser to its keeper. The hop costs
                # no depth: both ids name the same memory.
                if aliased_to is not None:
                    link_key = (cid, aliased_to, "aliased_to")
                    if link_key not in seen_links:
                        seen_links.add(link_key)
                        links.append(ProvenanceLink(src_chunk_id=cid, dst_chunk_id=aliased_to, relation="aliased_to"))
                    if aliased_to not in enqueued:
                        enqueued.add(aliased_to)
                        queue.appendleft((aliased_to, depth))
                continue

            chunk: SubconsciousChunk = record["chunk"]  # type: ignore[index]
            next_targets: list[tuple[str, str, float]] = []

            if aliased_to is not None:
                next_targets.append((aliased_to, "aliased_to", 1.0))
            if chunk.caused_by and chunk.caused_by != cid:
                next_targets.append((chunk.caused_by, "caused_by", 1.0))
            if chunk.evidence_id and chunk.evidence_id != cid:
                next_targets.append((chunk.evidence_id, "evidence_id", 1.0))
            if chunk.raw_ref and chunk.raw_ref != cid:
                next_targets.append((chunk.raw_ref, "raw_ref", 1.0))
            for sup_id in parse_supersedes_ids(chunk.supersedes):
                if sup_id and sup_id != cid:
                    next_targets.append((sup_id, "supersedes", 1.0))
            for ref in chunk.source_refs:
                if ref and ref != cid:
                    next_targets.append((ref, "source_ref", 1.0))
            for edge in out_by_src.get(cid, []):
                if edge.dst_chunk_id != cid:
                    if edge.edge_type == "contradicts" and not _neighbor_allowed(edge.dst_chunk_id):
                        continue
                    next_targets.append((edge.dst_chunk_id, edge.edge_type, float(edge.weight)))

            for dst, rel, weight in next_targets:
                if followed is not None and rel not in followed:
                    continue
                link_key = (cid, dst, rel)
                if link_key not in seen_links:
                    seen_links.add(link_key)
                    links.append(ProvenanceLink(src_chunk_id=cid, dst_chunk_id=dst, relation=rel, weight=weight))
                if dst in enqueued:
                    continue
                if depth >= max_depth:
                    max_depth_reached = True
                    continue
                enqueued.add(dst)
                queue.append((dst, depth + 1))

    # Merged losers are neither sources themselves nor give their keeper one.
    merged = {n.chunk_id for n in nodes if not n.exists and n.aliased_to}
    has_source = {
        lnk.src_chunk_id for lnk in links if lnk.relation != "contradicts" and lnk.dst_chunk_id not in merged
    }
    root_sources = sorted(
        n.chunk_id for n in nodes if n.chunk_id not in has_source | merged | {chunk_id}
    )
    source_nodes = [n for n in nodes if n.chunk_id != chunk_id]
    # A merged loser is explained by the keeper that now stands for it.
    root_ids = {chunk_id}
    if chunk_id in merged:
        root_ids.add(str(nodes[0].aliased_to))
    root_nodes = [n for n in nodes if n.chunk_id in root_ids]
    found = any(n.exists for n in root_nodes)
    root_contradicted = any(bool(n.contradicted_by) for n in root_nodes)
    return ChunkExplanation(
        chunk_id=chunk_id,
        found=found,
        nodes=nodes,
        links=links,
        root_sources=root_sources,
        root_contradicted=root_contradicted,
        has_expired_source=any(n.expired for n in source_nodes),
        has_superseded_source=any(n.superseded for n in source_nodes),
        has_contradicted_source=any(bool(n.contradicted_by) for n in source_nodes),
        has_tombstoned_source=any(n.tombstoned and n.chunk_id not in merged for n in source_nodes),
        has_missing_source=any(not n.exists and n.chunk_id not in merged for n in source_nodes),
        has_redacted_source=any(n.redacted for n in source_nodes),
        cycle_detected=_detect_directed_cycle(links),
        max_depth_reached=max_depth_reached,
    )
