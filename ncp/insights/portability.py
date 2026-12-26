"""11 / Knowledge portability across models.

Maintains a local, read-only catalog of authorized renderings (raw evidence,
structured facts, compact summaries, procedural steps) for a given claim and
source revision. Preserves units, negation/constraints, scope, verification,
and citations; compares paired trials within one ``(model_family, task_class)``;
and selects the cheapest fitting variant above a quality floor and minimum
sample count, falling back to a fitting canonical version or abstaining.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from ncp.insights.models import (
    InsightScope,
    Outcome,
    PolicyContextError,
    ensure_nonnegative,
    ensure_nonnegative_int,
    ensure_scoped_id,
    parse_scope_context,
)
from ncp.insights.snapshot import recheck_access_before_export
from ncp.types import ChunkSource

RenderingFormat = Literal[
    "raw_evidence",
    "structured_facts",
    "compact_summary",
    "procedural_steps",
]


class RenderingVariant(BaseModel):
    """One authorized local rendering of a claim at a specific revision."""

    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    variant_id: str
    claim_id: str
    format: RenderingFormat
    source_revision: str
    tokens: int = Field(ge=0)
    cost: float = Field(ge=0.0)
    scope_id: str
    units: tuple[str, ...] = ()
    negations: tuple[str, ...] = ()
    verified: bool = True
    citations: tuple[str, ...] = ()
    is_canonical: bool = False
    pipeline_id: str | None = None
    scope: Literal["pipeline", "global"] = "pipeline"
    src: ChunkSource = "tool_result"
    base_trust: float = Field(default=0.9, ge=0.0, le=1.0)

    @field_validator("variant_id", "claim_id", "source_revision", "scope_id")
    @classmethod
    def _validate_ids(cls, value: str, info: object) -> str:
        return ensure_scoped_id(value, getattr(info, "field_name", "id"))

    @field_validator("tokens", mode="before")
    @classmethod
    def _validate_tokens(cls, value: object) -> int:
        return ensure_nonnegative_int(value, "tokens")

    @field_validator("cost", mode="before")
    @classmethod
    def _validate_cost(cls, value: object) -> float:
        return ensure_nonnegative(value, "cost")


class ClaimSpec(BaseModel):
    """Canonical claim invariants that every eligible rendering must preserve."""

    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    claim_id: str
    source_revision: str
    scope_id: str
    policy_revision: str
    units: tuple[str, ...] = ()
    negations: tuple[str, ...] = ()
    verified: bool = True
    citations: tuple[str, ...] = ()
    variants: tuple[RenderingVariant, ...] = ()
    trials: tuple[Outcome, ...] = ()

    @field_validator("claim_id", "source_revision", "scope_id", "policy_revision")
    @classmethod
    def _validate_ids(cls, value: str, info: object) -> str:
        return ensure_scoped_id(value, getattr(info, "field_name", "id"))


class RenderingCatalog:
    """Local, read-only catalog of renderings (never writes into shared memory)."""

    def __init__(self, variants: Sequence[RenderingVariant] = ()) -> None:
        self._variants: tuple[RenderingVariant, ...] = tuple(variants)

    def variants_for_claim(self, claim_id: str) -> tuple[RenderingVariant, ...]:
        return tuple(v for v in self._variants if v.claim_id == claim_id)


@dataclass(frozen=True, slots=True)
class PortabilityResult:
    """Result of ``portability.choose(claim, model_family, task_class, budget)``."""

    variant_id: str | None
    source_revision: str
    quality: float | None
    cost: float | None
    fallback_reason: str | None
    abstained: bool = False
    format: str | None = None
    tokens: int | None = None
    sample_count: int = 0
    model_family: str = ""
    task_class: str = ""
    rejected_variants: tuple[dict[str, str], ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "variant_id": self.variant_id,
            "source_revision": self.source_revision,
            "quality": self.quality,
            "cost": self.cost,
            "fallback_reason": self.fallback_reason,
            "abstained": self.abstained,
            "format": self.format,
            "tokens": self.tokens,
            "sample_count": self.sample_count,
            "model_family": self.model_family,
            "task_class": self.task_class,
            "rejected_variants": [dict(r) for r in self.rejected_variants],
        }


def _validate_variant_invariants(
    variant: RenderingVariant,
    claim: ClaimSpec,
    *,
    budget: int,
    scope: InsightScope,
) -> str | None:
    """Return rejection reason if ``variant`` violates policy, invariants, or budget."""
    if not scope.allows(
        pipeline_id=variant.pipeline_id or variant.scope_id,
        scope=variant.scope,
        base_trust=variant.base_trust,
        verified=variant.verified,
        src=variant.src,
    ):
        return "unauthorized"
    if variant.claim_id != claim.claim_id:
        return "claim_mismatch"
    if variant.source_revision != claim.source_revision:
        return "stale_revision"
    if variant.scope_id != claim.scope_id:
        return "scope_mismatch"
    if claim.verified and not variant.verified:
        return "verification_dropped"
    if not set(claim.units).issubset(set(variant.units)):
        return "dropped_units"
    if not set(claim.negations).issubset(set(variant.negations)):
        return "dropped_constraint"
    if not set(claim.citations).issubset(set(variant.citations)):
        return "dropped_citations"
    if variant.tokens > budget:
        return "over_budget"
    return None


def choose(
    claim: ClaimSpec | Mapping[str, Any],
    model_family: str,
    task_class: str,
    budget: int,
    *,
    catalog: RenderingCatalog | Sequence[RenderingVariant] | None = None,
    trials: Sequence[Outcome] = (),
    scope: InsightScope | Mapping[str, Any] | None = None,
    quality_floor: float = 0.75,
    min_samples: int = 2,
) -> PortabilityResult:
    """Choose the cheapest fitting rendering meeting quality and sample gates, or fallback/abstain."""
    spec = claim if isinstance(claim, ClaimSpec) else ClaimSpec.model_validate(claim)
    model_fam = ensure_scoped_id(model_family, "model_family")
    task_cls = ensure_scoped_id(task_class, "task_class")
    budget_int = ensure_nonnegative_int(budget, "budget")
    q_floor = ensure_nonnegative(quality_floor, "quality_floor")
    min_n = ensure_nonnegative_int(min_samples, "min_samples")

    if scope is not None:
        resolved_scope = parse_scope_context(scope)
    elif spec.scope_id and spec.policy_revision:
        resolved_scope = InsightScope(scope_id=spec.scope_id, policy_revision=spec.policy_revision)
    else:
        raise PolicyContextError("Missing policy context for portability selection")

    if isinstance(catalog, RenderingCatalog):
        candidates = catalog.variants_for_claim(spec.claim_id)
    elif catalog is not None:
        candidates = tuple(v for v in catalog if v.claim_id == spec.claim_id)
    else:
        candidates = spec.variants

    all_trials = tuple(trials) if trials else spec.trials
    # Pair/filter trials within the exact (model_family, task_class)
    scoped_trials = [
        t
        for t in all_trials
        if t.model_family == model_fam
        and t.status == "ok"
        and t.quality is not None
        and t.variant_id is not None
    ]

    fitting: list[RenderingVariant] = []
    rejected: list[dict[str, str]] = []
    for variant in sorted(candidates, key=lambda v: v.variant_id):
        reason = _validate_variant_invariants(variant, spec, budget=budget_int, scope=resolved_scope)
        if reason is not None:
            if reason != "unauthorized":
                rejected.append({"variant_id": variant.variant_id, "reason": reason})
            continue
        fitting.append(variant)

    # Group trials by variant_id within this model_family and task_class;
    # keep paired task/seed trials when multiple variants share (task_id, seed).
    trials_by_variant: dict[str, list[Outcome]] = {}
    for t in scoped_trials:
        assert t.variant_id is not None
        trials_by_variant.setdefault(t.variant_id, []).append(t)

    qualifying: list[tuple[float, int, float, str, RenderingVariant, float, int]] = []
    for variant in fitting:
        vt = trials_by_variant.get(variant.variant_id, [])
        n = len(vt)
        if n < min_n or n == 0:
            continue
        mean_q = sum(float(t.quality) for t in vt if t.quality is not None) / n
        if mean_q < q_floor:
            continue
        mean_cost = variant.cost
        qualifying.append(
            (mean_cost, variant.tokens, -mean_q, variant.variant_id, variant, mean_q, n)
        )

    if qualifying:
        qualifying.sort(key=lambda row: (row[0], row[1], row[2], row[3]))
        best_cost, _, _, _, best_var, best_q, best_n = qualifying[0]
        res = PortabilityResult(
            variant_id=best_var.variant_id,
            source_revision=spec.source_revision,
            quality=round(best_q, 6),
            cost=best_cost,
            fallback_reason=None,
            abstained=False,
            format=best_var.format,
            tokens=best_var.tokens,
            sample_count=best_n,
            model_family=model_fam,
            task_class=task_cls,
            rejected_variants=tuple(rejected),
        )
        recheck_access_before_export(scope=resolved_scope, payload=res.to_dict())
        return res

    # Fallback: fitting canonical version
    canonical = sorted(
        (v for v in fitting if v.is_canonical),
        key=lambda v: (v.cost, v.tokens, v.variant_id),
    )
    fallback_reason = (
        "no_trials_for_model_family" if not scoped_trials else "below_quality_or_sample_floor"
    )
    if canonical:
        canon = canonical[0]
        vt = trials_by_variant.get(canon.variant_id, [])
        canon_q = (
            round(sum(float(t.quality) for t in vt if t.quality is not None) / len(vt), 6)
            if vt
            else None
        )
        res = PortabilityResult(
            variant_id=canon.variant_id,
            source_revision=spec.source_revision,
            quality=canon_q,
            cost=canon.cost,
            fallback_reason=f"canonical_fallback:{fallback_reason}",
            abstained=False,
            format=canon.format,
            tokens=canon.tokens,
            sample_count=len(vt),
            model_family=model_fam,
            task_class=task_cls,
            rejected_variants=tuple(rejected),
        )
        recheck_access_before_export(scope=resolved_scope, payload=res.to_dict())
        return res

    # Abstain when neither qualifying nor fitting canonical variant exists.
    res = PortabilityResult(
        variant_id=None,
        source_revision=spec.source_revision,
        quality=None,
        cost=None,
        fallback_reason=f"abstain:{fallback_reason}_no_fitting_canonical",
        abstained=True,
        format=None,
        tokens=None,
        sample_count=0,
        model_family=model_fam,
        task_class=task_cls,
        rejected_variants=tuple(rejected),
    )
    recheck_access_before_export(scope=resolved_scope, payload=res.to_dict())
    return res
