"""02 / False consensus detection.

Counts truly independent observations behind a set of supporting reports by
resolving aliases and walking authorized provenance with
``ncp.provenance.explain_chunk``. Collapses repeated citations, derived
summaries, and diamond graphs onto their terminal roots, groups by stable
collection event, separates dissent from support, and returns ``UNKNOWN`` when
ancestry is missing, hidden, cyclic, or truncated by depth limits.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ncp.insights.models import (
    InsightScope,
    Observation,
    Snapshot,
    ensure_scoped_id,
    parse_scope_context,
)
from ncp.insights.snapshot import (
    ImmutableRecordStore,
    load_store_records_async,
    recheck_access_before_export,
)
from ncp.provenance import ChunkExplanation, explain_chunk
from ncp.stores.calibration import resolve_chunk_alias
from ncp.types import ChunkEdge, SubconsciousChunk

LINEAGE_RELATIONS: frozenset[str] = frozenset(
    {
        "caused_by",
        "derived_from",
        "evidence_id",
        "source_ref",
        "supports",
        "refines",
        "supersedes",
        "raw_ref",
        "aliased_to",
    }
)


@dataclass(frozen=True, slots=True)
class ConsensusResult:
    """Result of ``assess_support``."""

    claim_id: str
    roots: tuple[str, ...]
    independent_count: int
    status: str
    incomplete: bool
    reasons: tuple[str, ...]
    supporting_count: int = 0
    collapsed_count: int = 0
    dissent_ids: tuple[str, ...] = ()
    dissent_roots: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    collection_events: tuple[str, ...] = ()
    scope_id: str = ""
    policy_revision: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "claim_id": self.claim_id,
            "roots": list(self.roots),
            "independent_count": self.independent_count,
            "status": self.status,
            "incomplete": self.incomplete,
            "reasons": list(self.reasons),
            "supporting_count": self.supporting_count,
            "collapsed_count": self.collapsed_count,
            "dissent_ids": list(self.dissent_ids),
            "dissent_roots": list(self.dissent_roots),
            "warnings": list(self.warnings),
            "collection_events": list(self.collection_events),
            "scope_id": self.scope_id,
            "policy_revision": self.policy_revision,
        }


def _resolve_store(
    scope: InsightScope | Snapshot | Mapping[str, Any] | str,
    *,
    store: Any | None,
    observations: Sequence[Observation] | None,
    extra_edges: Sequence[ChunkEdge],
    extra_aliases: Mapping[str, str],
) -> tuple[Any, dict[str, Observation]]:
    obs_list: list[Observation] = []
    if isinstance(scope, Snapshot):
        obs_list.extend(scope.observations)
    if observations is not None:
        obs_list.extend(observations)
    if store is not None:
        obs_map = {o.id: o for o in obs_list}
        return store, obs_map
    if obs_list:
        rec_store = ImmutableRecordStore.from_observations(
            obs_list, extra_edges=extra_edges, extra_aliases=extra_aliases
        )
        return rec_store, {o.id: o for o in obs_list}
    return ImmutableRecordStore(records={}, aliases={}, edges=()), {}


def _extract_node_metadata(
    node_id: str,
    exp: ChunkExplanation,
    store: Any,
    obs_map: Mapping[str, Observation],
) -> tuple[str | None, str | None, bool | None]:
    """Return ``(source_event, provider, documented_independence)`` for a visible root."""
    obs = obs_map.get(node_id)
    if obs is not None:
        return obs.source_event, obs.provider, obs.documented_independence

    # Read from raw chunk record (already authorized if present in exp.nodes)
    getter = getattr(store, "get_chunk_records_by_ids", None)
    if callable(getter):
        rec = getter([node_id]).get(node_id)
        chunk: SubconsciousChunk | None = rec.get("chunk") if rec else None
        if chunk is not None:
            source_event: str | None = None
            provider: str | None = chunk.written_by
            doc_indep: bool | None = None
            for cond in chunk.conditions:
                if cond.startswith("source_event:"):
                    source_event = cond.split(":", 1)[1] or None
                elif cond.startswith("provider:"):
                    provider = cond.split(":", 1)[1] or provider
                elif cond == "documented_independence:true":
                    doc_indep = True
                elif cond == "documented_independence:false":
                    doc_indep = False
            if source_event is None and chunk.conscious_hash:
                source_event = chunk.conscious_hash
            if doc_indep is None and source_event is not None:
                doc_indep = True
            return source_event, provider, doc_indep

    node_match = next((n for n in exp.nodes if n.chunk_id == node_id), None)
    return None, node_match.written_by if node_match else None, None


def _is_dissent_report(
    sid: str,
    claim_id: str,
    exp: ChunkExplanation,
    store: Any,
    obs_map: Mapping[str, Observation],
    scope: InsightScope,
) -> bool:
    obs = obs_map.get(sid)
    if obs is not None and obs.dissent_from == claim_id:
        return True
    # Check authorized contradicts edges touching sid and claim_id
    get_edges = getattr(store, "get_chunk_edges", None)
    if callable(get_edges):
        edges = get_edges([sid], edge_types=["contradicts"], direction="both", limit=200)
        for edge in edges:
            other = edge.dst_chunk_id if edge.src_chunk_id == sid else edge.src_chunk_id
            if other == claim_id:
                # Ensure other end is visible if restricted
                rec = store.get_chunk_records_by_ids([other]).get(other) if hasattr(store, "get_chunk_records_by_ids") else None
                chunk = rec.get("chunk") if rec else None
                if chunk is None or scope.allows(
                    pipeline_id=chunk.pipeline_id,
                    scope=chunk.scope,
                    base_trust=chunk.base_trust,
                    verified=chunk.verified,
                    src=chunk.src,
                ):
                    return True
    return False


def _is_quarantined(
    node_id: str,
    store: Any,
    obs_map: Mapping[str, Observation],
) -> bool:
    obs = obs_map.get(node_id)
    if obs is not None and obs.quarantined:
        return True
    getter = getattr(store, "get_chunk_records_by_ids", None)
    if callable(getter):
        rec = getter([node_id]).get(node_id)
        chunk: SubconsciousChunk | None = rec.get("chunk") if rec else None
        if chunk is not None and any(
            c in {"quarantined", "quarantined:true", "status:quarantined"}
            for c in chunk.conditions
        ):
            return True
    return False


def _terminal_roots_from_explanation(exp: ChunkExplanation) -> list[str]:
    """Compute canonical terminal lineage roots from ``exp``, collapsing aliases."""
    if not exp.found:
        return []
    alias_map = {n.chunk_id: n.aliased_to for n in exp.nodes if n.aliased_to}
    if exp.root_sources:
        resolved = [resolve_chunk_alias(r, alias_map) for r in exp.root_sources]
        return sorted(set(resolved))
    canonical_root = resolve_chunk_alias(exp.chunk_id, alias_map)
    return [canonical_root]


def assess_support(
    claim_id: str,
    supporting_ids: Iterable[str],
    scope: InsightScope | Snapshot | Mapping[str, Any] | str,
    *,
    policy_revision: str | None = None,
    store: Any | None = None,
    observations: Sequence[Observation] | None = None,
    dissent_ids: Iterable[str] = (),
    extra_edges: Sequence[ChunkEdge] = (),
    extra_aliases: Mapping[str, str] = (),  # type: ignore[assignment]
    max_depth: int = 8,
    now: float | None = None,
) -> ConsensusResult:
    """Assess whether supporting reports represent truly independent observations.

    Parameters
    ----------
    claim_id:
        Identifier of the claim being evaluated.
    supporting_ids:
        Identifiers of supporting reports/chunks. Order and duplicates do not
        affect any output count.
    scope:
        Mandatory ``InsightScope``, ``Snapshot``, or mapping with ``scope_id``
        and ``policy_revision``. Missing policy context is refused.
    """
    claim_id = ensure_scoped_id(claim_id, "claim_id")
    if max_depth < 0:
        raise ValueError("max_depth must be >= 0")

    resolved_scope = parse_scope_context(scope, policy_revision=policy_revision)
    effective_now = (
        float(now)
        if now is not None
        else (resolved_scope.as_of.timestamp() if resolved_scope.as_of is not None else None)
    )
    resolved_store, obs_map = _resolve_store(
        scope,
        store=store,
        observations=observations,
        extra_edges=extra_edges,
        extra_aliases=extra_aliases,
    )

    # Order & duplicate invariance: canonicalize sorted unique IDs.
    unique_supporting = sorted({ensure_scoped_id(sid, "supporting_ids[]") for sid in supporting_ids})
    explicit_dissent = sorted({ensure_scoped_id(did, "dissent_ids[]") for did in dissent_ids})

    reasons: set[str] = set()
    warnings: set[str] = set()
    incomplete = False

    if not unique_supporting and not explicit_dissent:
        return ConsensusResult(
            claim_id=claim_id,
            roots=(),
            independent_count=0,
            status="UNKNOWN",
            incomplete=True,
            reasons=("no_supporting_reports",),
            supporting_count=0,
            collapsed_count=0,
            scope_id=resolved_scope.scope_id,
            policy_revision=resolved_scope.policy_revision,
        )

    support_roots: set[str] = set()
    found_dissent_ids: set[str] = set(explicit_dissent)
    found_dissent_roots: set[str] = set()
    support_item_count = 0

    for sid in unique_supporting:
        if _is_quarantined(sid, resolved_store, obs_map):
            reasons.add("quarantined_excluded")
            continue

        exp = explain_chunk(
            resolved_store,
            sid,
            max_depth=max_depth,
            now=effective_now,
            access_filter=resolved_scope.access_filter,
            visible_pipelines=resolved_scope.visible_pipelines,
            relations=LINEAGE_RELATIONS,
        )
        if not exp.found:
            incomplete = True
            reasons.add("missing_ancestry")
            continue
        if exp.cycle_detected:
            incomplete = True
            reasons.add("cycle_detected")
        if exp.max_depth_reached:
            incomplete = True
            reasons.add("max_depth_reached")
        if exp.has_missing_source or exp.has_tombstoned_source or exp.has_redacted_source:
            incomplete = True
            reasons.add("missing_ancestry")

        if _is_dissent_report(sid, claim_id, exp, resolved_store, obs_map, resolved_scope):
            found_dissent_ids.add(sid)
            found_dissent_roots.update(_terminal_roots_from_explanation(exp))
            reasons.add("dissent_separated")
            continue

        roots_for_sid = _terminal_roots_from_explanation(exp)
        if any(_is_quarantined(rid, resolved_store, obs_map) for rid in roots_for_sid):
            reasons.add("quarantined_excluded")
            continue

        support_item_count += 1
        if exp.root_contradicted or exp.has_contradicted_source:
            reasons.add("contradicted_evidence")
            for n in exp.nodes:
                if n.contradicted_by:
                    found_dissent_ids.update(n.contradicted_by)
                    found_dissent_roots.add(n.chunk_id)

        if exp.has_expired_source or exp.has_superseded_source:
            warnings.add("stale_or_superseded_ancestor")

        for root_id in roots_for_sid:
            support_roots.add(root_id)

    for did in explicit_dissent:
        dexp = explain_chunk(
            resolved_store,
            did,
            max_depth=max_depth,
            now=effective_now,
            access_filter=resolved_scope.access_filter,
            visible_pipelines=resolved_scope.visible_pipelines,
            relations=LINEAGE_RELATIONS,
        )
        if dexp.found:
            found_dissent_roots.update(_terminal_roots_from_explanation(dexp))
            reasons.add("dissent_separated")

    # Group supporting roots by documented collection event (source_event).
    # Shared providers alone produce a warning, never collapse independent events.
    sorted_roots = sorted(support_roots)
    event_groups: dict[str, list[str]] = {}
    undocumented_roots: list[str] = []
    providers_seen: dict[str, set[str]] = {}

    for root_id in sorted_roots:
        # Retrieve explanation of the root itself to read metadata
        root_exp = explain_chunk(
            resolved_store,
            root_id,
            max_depth=0,
            now=effective_now,
            access_filter=resolved_scope.access_filter,
            visible_pipelines=resolved_scope.visible_pipelines,
            relations=LINEAGE_RELATIONS,
        )
        if not root_exp.found:
            incomplete = True
            reasons.add("missing_ancestry")
            continue
        source_event, provider, doc_indep = _extract_node_metadata(
            root_id, root_exp, resolved_store, obs_map
        )
        if source_event and doc_indep is not False:
            event_groups.setdefault(source_event, []).append(root_id)
            if provider:
                providers_seen.setdefault(provider, set()).add(source_event)
        else:
            undocumented_roots.append(root_id)

    for provider, events in sorted(providers_seen.items()):
        if len(events) > 1:
            warnings.add(f"shared_provider:{provider}")
            reasons.add(f"shared_provider:{provider}")

    if undocumented_roots:
        if len(sorted_roots) > 1 or len(undocumented_roots) > 1:
            # Multiple roots without documented collection events cannot be
            # assumed independent; never elevate trust.
            incomplete = True
            reasons.add("undocumented_collection_event")

    if len(event_groups) >= 1 and not undocumented_roots:
        independent_count = len(event_groups)
        for event_id, members in event_groups.items():
            if len(members) > 1:
                reasons.add(f"shared_collection_event:{event_id}")
    elif len(sorted_roots) == 1 and not incomplete:
        # A single terminal root with multiple citations/copies collapses to 1.
        independent_count = 1
    elif len(event_groups) >= 1:
        # Only count documented distinct events; undocumented roots add 0.
        independent_count = len(event_groups)
    else:
        independent_count = 0

    if incomplete:
        status = "UNKNOWN"
    elif found_dissent_roots:
        status = "CONTESTED"
    elif independent_count >= 2:
        status = "INDEPENDENT"
    elif independent_count == 1 and support_item_count > 1:
        status = "CORRELATED"
        reasons.add("single_observation_root")
    elif independent_count == 1:
        status = "SINGLE_SOURCE"
    else:
        status = "UNKNOWN"

    collapsed_count = max(0, support_item_count - independent_count)
    result = ConsensusResult(
        claim_id=claim_id,
        roots=tuple(sorted_roots),
        independent_count=independent_count,
        status=status,
        incomplete=incomplete,
        reasons=tuple(sorted(reasons | warnings)),
        supporting_count=support_item_count,
        collapsed_count=collapsed_count,
        dissent_ids=tuple(sorted(found_dissent_ids)),
        dissent_roots=tuple(sorted(found_dissent_roots)),
        warnings=tuple(sorted(warnings)),
        collection_events=tuple(sorted(event_groups)),
        scope_id=resolved_scope.scope_id,
        policy_revision=resolved_scope.policy_revision,
    )
    recheck_access_before_export(
        scope=resolved_scope,
        exported_ids=(*result.roots, *result.dissent_roots),
        records=obs_map or None,
        payload=result.to_dict(),
    )
    return result


async def async_assess_support(
    claim_id: str,
    supporting_ids: Iterable[str],
    scope: InsightScope | Snapshot | Mapping[str, Any] | str,
    *,
    policy_revision: str | None = None,
    store: Any | None = None,
    observations: Sequence[Observation] | None = None,
    dissent_ids: Iterable[str] = (),
    max_depth: int = 8,
    now: float | None = None,
) -> ConsensusResult:
    """Async counterpart of ``assess_support`` for ``AsyncPgvectorStore``.

    Awaits authorized reads into an immutable in-memory store and executes the
    synchronous ``explain_chunk`` walk purely on those immutable records.
    """
    claim_id = ensure_scoped_id(claim_id, "claim_id")
    supporting_list = [ensure_scoped_id(sid, "supporting_ids[]") for sid in supporting_ids]
    dissent_list = [ensure_scoped_id(did, "dissent_ids[]") for did in dissent_ids]
    seed_list = sorted(set(supporting_list) | set(dissent_list))
    immutable_store: Any = store
    if store is not None and hasattr(store, "async_get_chunk_records_by_ids"):
        immutable_store = await load_store_records_async(store, seed_list, max_depth=max_depth)
    return assess_support(
        claim_id,
        supporting_list,
        scope,
        policy_revision=policy_revision,
        store=immutable_store,
        observations=observations,
        dissent_ids=dissent_list,
        max_depth=max_depth,
        now=now,
    )
