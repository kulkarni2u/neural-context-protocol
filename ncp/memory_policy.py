"""MemoryPolicy derivation invariants (P0-B).

Enforces one deterministic invariant across chunk writes and consolidation:
a derived chunk (linked via ``caused_by`` or ``derived_from``, or a
consolidation keeper) cannot exceed the maximum ``base_trust`` of its sources
or widen ``scope`` beyond its sources (``pipeline`` cannot become ``global``).

Exception: a ``src="user_verified"`` chunk carries a human's authority of its
own. It keeps the trust and scope it was written with, whatever its sources are
and whether they are written before or after it.

Note: ``evidence_id`` alone is intentionally NOT treated as derivation so
grounded high-tier claims referencing a lower-trust evidence chunk keep their
own ``src`` tier (see ``TestGroundedClaims``).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Sequence

from ncp.types import ChunkScope, SubconsciousChunk

DERIVATION_EDGE_TYPES: frozenset[str] = frozenset({"caused_by", "derived_from"})
TOOL_RESULT_TRUST_CEILING: float = 0.80


@dataclass(frozen=True, slots=True)
class SourceAuthority:
    """Minimal authority view of a source chunk."""

    chunk_id: str
    base_trust: float
    scope: ChunkScope


@dataclass(frozen=True, slots=True)
class DerivationOutcome:
    """Result of applying derivation ceiling rules to a candidate chunk."""

    base_trust: float
    scope: ChunkScope
    clamped_trust: bool
    clamped_scope: bool
    source_ids: tuple[str, ...]


def source_authority_from_chunk(chunk: SubconsciousChunk) -> SourceAuthority:
    """Extract authority bounds from a ``SubconsciousChunk``."""
    return SourceAuthority(
        chunk_id=chunk.chunk_id,
        base_trust=float(chunk.base_trust),
        scope=chunk.scope,
    )


def enforce_derivation_invariants(
    *,
    base_trust: float,
    scope: ChunkScope,
    sources: Sequence[SourceAuthority] | Iterable[SourceAuthority],
) -> DerivationOutcome:
    """Clamp ``(base_trust, scope)`` so it never exceeds ``sources``.

    - ``base_trust`` is capped at ``max(source.base_trust for source in sources)``.
    - ``scope`` becomes ``"pipeline"`` whenever any source is ``"pipeline"``.
    - Empty ``sources`` returns the inputs unchanged.
    """
    source_list = list(sources)
    if not source_list:
        return DerivationOutcome(
            base_trust=float(base_trust),
            scope=scope,
            clamped_trust=False,
            clamped_scope=False,
            source_ids=(),
        )
    max_source_trust = max(float(s.base_trust) for s in source_list)
    effective_trust = min(float(base_trust), max_source_trust)
    has_pipeline_source = any(s.scope != "global" for s in source_list)
    effective_scope: ChunkScope = "pipeline" if (has_pipeline_source and scope == "global") else scope
    return DerivationOutcome(
        base_trust=effective_trust,
        scope=effective_scope,
        clamped_trust=effective_trust < float(base_trust),
        clamped_scope=effective_scope != scope,
        source_ids=tuple(s.chunk_id for s in source_list),
    )


def clamp_chunk_to_sources(
    chunk: SubconsciousChunk,
    sources: Sequence[SourceAuthority] | Sequence[SubconsciousChunk],
) -> tuple[SubconsciousChunk, DerivationOutcome]:
    """Return ``(chunk, outcome)`` clamped to ``sources``' trust and scope bounds.

    A ``user_verified`` chunk is returned unchanged: its sources never lower its
    trust or narrow its scope.
    """
    auth_sources: list[SourceAuthority] = [
        source_authority_from_chunk(s) if isinstance(s, SubconsciousChunk) else s
        for s in sources
    ]
    outcome = enforce_derivation_invariants(
        base_trust=chunk.base_trust,
        scope=chunk.scope,
        sources=[] if chunk.src == "user_verified" else auth_sources,
    )
    if not outcome.clamped_trust and not outcome.clamped_scope:
        return chunk, outcome
    return (
        chunk.model_copy(update={"base_trust": outcome.base_trust, "scope": outcome.scope}),
        outcome,
    )


def assert_keeper_invariants(
    keeper: SubconsciousChunk,
    sources: Sequence[SubconsciousChunk],
) -> None:
    """Raise ``ValueError`` if a consolidation keeper violates derivation bounds."""
    if not sources:
        return
    max_trust = max(float(s.base_trust) for s in sources)
    if float(keeper.base_trust) > max_trust + 1e-12:
        raise ValueError(
            f"Consolidation keeper {keeper.chunk_id!r} trust {keeper.base_trust} "
            f"exceeds max source trust {max_trust}"
        )
    if keeper.scope == "global" and any(s.scope != "global" for s in sources):
        raise ValueError(
            f"Consolidation keeper {keeper.chunk_id!r} widens scope to 'global' "
            "from pipeline-scoped source(s)"
        )
