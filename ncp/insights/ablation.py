"""05 / Counterfactual memory evaluation.

Freezes the eligible, policy-authorized context for a turn and scores the full
baseline against one removed item at a time (backfill disabled). Uses
``ncp.eval.paired_comparison(ablated, full)`` for ``full - ablated`` quality,
enforces a hard trial budget including baselines, excludes failed/timed-out
pairs rather than counting them as quality loss, and never replays real writes
or calls external providers by default.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from ncp.context_policy import AccessFilter
from ncp.eval import PairedResult, paired_comparison
from ncp.insights.models import (
    InsightScope,
    PolicyContextError,
    SnapshotValidationError,
    ensure_nonnegative_int,
    ensure_scoped_id,
    ensure_utc_datetime,
)
from ncp.insights.snapshot import recheck_access_before_export
from ncp.types import ChunkSource


class LiveEvaluationBlockedError(RuntimeError):
    """Raised if live provider replay is attempted without explicit opt-in."""


class ContextItem(BaseModel):
    """One frozen eligible item in a turn's context (never serialized with raw text)."""

    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    item_id: str
    tokens: int = Field(ge=0)
    pipeline_id: str | None = None
    scope: Literal["pipeline", "global"] = "pipeline"
    src: ChunkSource = "tool_result"
    base_trust: float = Field(default=0.7, ge=0.0, le=1.0)
    verified: bool = True
    rank: int = Field(default=0, ge=0)
    role_tag: str = "context"

    @field_validator("item_id")
    @classmethod
    def _validate_id(cls, value: str) -> str:
        return ensure_scoped_id(value, "item_id")

    @field_validator("tokens", mode="before")
    @classmethod
    def _validate_tokens(cls, value: object) -> int:
        return ensure_nonnegative_int(value, "tokens")


class TurnContext(BaseModel):
    """Frozen, policy-scoped turn input for counterfactual ablation."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        allow_inf_nan=False,
        arbitrary_types_allowed=True,
    )

    turn_id: str
    scope_id: str
    policy_revision: str
    as_of: datetime
    task_id: str
    task_class: str = "general"
    model_family: str = "mock-model"
    budget_tokens: int = Field(ge=0)
    grader_id: str = "deterministic-v1"
    visible_pipelines: tuple[str, ...] | None = None
    access_filter: AccessFilter | None = None
    principal_id: str | None = None
    items: tuple[ContextItem, ...] = ()
    allow_live_provider: bool = False

    @field_validator("turn_id", "scope_id", "policy_revision", "task_id", "task_class", "model_family", "grader_id")
    @classmethod
    def _validate_ids(cls, value: str, info: object) -> str:
        return ensure_scoped_id(value, getattr(info, "field_name", "id"))

    @field_validator("principal_id")
    @classmethod
    def _validate_principal_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return ensure_scoped_id(value, "principal_id")

    @field_validator("as_of", mode="before")
    @classmethod
    def _validate_as_of(cls, value: object) -> datetime:
        return ensure_utc_datetime(value, "as_of")

    @field_validator("budget_tokens", mode="before")
    @classmethod
    def _validate_budget(cls, value: object) -> int:
        return ensure_nonnegative_int(value, "budget_tokens")

    @model_validator(mode="after")
    def _validate_policy(self) -> "TurnContext":
        if not self.scope_id or not self.policy_revision:
            raise PolicyContextError("TurnContext requires scope_id and policy_revision")
        return self

    def insight_scope(self) -> InsightScope:
        return InsightScope(
            scope_id=self.scope_id,
            policy_revision=self.policy_revision,
            as_of=self.as_of,
            visible_pipelines=self.visible_pipelines,
            access_filter=self.access_filter,
            principal_id=self.principal_id,
        )


@dataclass(frozen=True, slots=True)
class TrialOutcome:
    """Outcome from one offline deterministic runner invocation."""

    quality: float | None
    tokens: int
    status: Literal["ok", "timeout", "error"] = "ok"
    error_reason: str | None = None


@dataclass(frozen=True, slots=True)
class ItemAblationPairSummary:
    """Paired counterfactual statistics for one removed item."""

    item_id: str
    utility_delta: float
    token_delta: float
    n_pairs: int
    descriptive_only: bool
    ci95_low: float
    ci95_high: float
    sign_test_p: float
    wins: int
    losses: int
    ties: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "item_id": self.item_id,
            "utility_delta": self.utility_delta,
            "token_delta": self.token_delta,
            "n_pairs": self.n_pairs,
            "descriptive_only": self.descriptive_only,
            "ci95_low": self.ci95_low,
            "ci95_high": self.ci95_high,
            "sign_test_p": self.sign_test_p,
            "wins": self.wins,
            "losses": self.losses,
            "ties": self.ties,
        }


@dataclass(frozen=True, slots=True)
class ExclusionRecord:
    """Reason a counterfactual pair was excluded rather than mis-scored."""

    item_id: str
    reason: str
    seed: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {"item_id": self.item_id, "reason": self.reason, "seed": self.seed}


@dataclass(frozen=True, slots=True)
class UncertaintySummary:
    """Aggregate uncertainty presentation for ablation pairs."""

    descriptive_only: bool
    n_items_evaluated: int
    total_valid_pairs: int
    note: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "descriptive_only": self.descriptive_only,
            "n_items_evaluated": self.n_items_evaluated,
            "total_valid_pairs": self.total_valid_pairs,
            "note": self.note,
        }


@dataclass(frozen=True, slots=True)
class AblationResult:
    """Result of ``ablation.evaluate(turn, runner, max_trials, seed)``."""

    utility_delta: dict[str, float]
    token_delta: dict[str, float]
    pairs: tuple[ItemAblationPairSummary, ...]
    uncertainty: UncertaintySummary
    exclusions: tuple[ExclusionRecord, ...]
    trials_used: int
    max_trials: int
    backfill_disabled: bool
    seeds: tuple[int, ...]
    turn_id: str
    scope_id: str
    policy_revision: str
    status: str = "evaluated"
    unevaluated: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "turn_id": self.turn_id,
            "scope_id": self.scope_id,
            "policy_revision": self.policy_revision,
            "status": self.status,
            "unevaluated": self.unevaluated,
            "utility_delta": dict(self.utility_delta),
            "token_delta": dict(self.token_delta),
            "pairs": [p.to_dict() for p in self.pairs],
            "uncertainty": self.uncertainty.to_dict(),
            "exclusions": [e.to_dict() for e in self.exclusions],
            "trials_used": self.trials_used,
            "max_trials": self.max_trials,
            "backfill_disabled": self.backfill_disabled,
            "seeds": list(self.seeds),
        }


RunnerFn = Callable[..., TrialOutcome | Mapping[str, Any]]


def _coerce_trial(raw: TrialOutcome | Mapping[str, Any]) -> TrialOutcome:
    if isinstance(raw, TrialOutcome):
        return raw
    if isinstance(raw, Mapping):
        tokens = ensure_nonnegative_int(raw.get("tokens", 0), "trial.tokens")
        status = str(raw.get("status", "ok"))
        if status not in {"ok", "timeout", "error"}:
            raise SnapshotValidationError(f"Unsupported trial status: {status!r}")
        quality = raw.get("quality")
        return TrialOutcome(
            quality=None if quality is None else float(quality),
            tokens=tokens,
            status=status,  # type: ignore[arg-type]
            error_reason=raw.get("error_reason"),
        )
    raise SnapshotValidationError(f"Runner returned unsupported type: {type(raw).__name__}")


def _invoke_runner(
    runner: RunnerFn,
    items: tuple[ContextItem, ...],
    *,
    turn: TurnContext,
    seed: int,
    is_baseline: bool,
) -> TrialOutcome:
    raw = runner(
        items,
        turn=turn,
        seed=seed,
        budget=turn.budget_tokens,
        model_family=turn.model_family,
        grader_id=turn.grader_id,
        is_baseline=is_baseline,
    )
    return _coerce_trial(raw)


def evaluate(
    turn: TurnContext,
    runner: RunnerFn,
    max_trials: int,
    seed: int | Sequence[int] = 42,
    *,
    disable_backfill: bool = True,
) -> AblationResult:
    """Evaluate counterfactual leave-one-out utility for a frozen turn context.

    Parameters
    ----------
    turn:
        Frozen ``TurnContext`` with explicit policy context and eligible items.
    runner:
        Injected deterministic evaluator. Must NOT perform live network calls
        unless ``turn.allow_live_provider=True`` and runner explicitly opts in.
    max_trials:
        Hard nonnegative cap on runner calls (including baseline runs).
    seed:
        Single integer seed or sequence of seeds for paired evaluations.
    disable_backfill:
        Must remain ``True`` for the primary counterfactual ablation test.
    """
    if not isinstance(turn, TurnContext):
        raise PolicyContextError("turn must be a validated TurnContext with policy context")
    cap = ensure_nonnegative_int(max_trials, "max_trials")
    if not disable_backfill:
        raise SnapshotValidationError("Backfill must remain disabled for primary counterfactual ablation")
    if getattr(runner, "is_live_provider", False) and not turn.allow_live_provider:
        raise LiveEvaluationBlockedError(
            "Live provider replay is disabled by default; use a deterministic offline runner or opt in explicitly"
        )

    seed_tuple: tuple[int, ...] = (
        (seed,) if isinstance(seed, int) and not isinstance(seed, bool) else tuple(int(s) for s in seed)
    )
    if not seed_tuple:
        raise SnapshotValidationError("At least one seed is required")

    scope = turn.insight_scope()
    frozen_items = tuple(
        item
        for item in turn.items
        if scope.allows(
            pipeline_id=item.pipeline_id,
            scope=item.scope,
            base_trust=item.base_trust,
            verified=item.verified,
            src=item.src,
        )
    )

    trials_used = 0
    exclusions: list[ExclusionRecord] = []
    per_item_ablated_q: dict[str, list[float]] = {item.item_id: [] for item in frozen_items}
    per_item_full_q: dict[str, list[float]] = {item.item_id: [] for item in frozen_items}
    per_item_token_deltas: dict[str, list[int]] = {item.item_id: [] for item in frozen_items}

    for s in seed_tuple:
        if trials_used >= cap:
            for item in frozen_items:
                exclusions.append(
                    ExclusionRecord(item_id=item.item_id, reason="trial_budget_exhausted", seed=s)
                )
            continue

        baseline = _invoke_runner(runner, frozen_items, turn=turn, seed=s, is_baseline=True)
        trials_used += 1
        if baseline.status != "ok" or baseline.quality is None:
            for item in frozen_items:
                exclusions.append(
                    ExclusionRecord(
                        item_id=item.item_id,
                        reason=f"baseline_{baseline.status}",
                        seed=s,
                    )
                )
            continue

        for item in frozen_items:
            if trials_used >= cap:
                exclusions.append(
                    ExclusionRecord(item_id=item.item_id, reason="trial_budget_exhausted", seed=s)
                )
                continue

            ablated_items = tuple(x for x in frozen_items if x.item_id != item.item_id)
            ablated = _invoke_runner(runner, ablated_items, turn=turn, seed=s, is_baseline=False)
            trials_used += 1

            if ablated.status != "ok" or ablated.quality is None:
                exclusions.append(
                    ExclusionRecord(
                        item_id=item.item_id,
                        reason=f"runner_{ablated.status}",
                        seed=s,
                    )
                )
                continue

            per_item_ablated_q[item.item_id].append(float(ablated.quality))
            per_item_full_q[item.item_id].append(float(baseline.quality))
            per_item_token_deltas[item.item_id].append(int(baseline.tokens) - int(ablated.tokens))

    summaries: list[ItemAblationPairSummary] = []
    utility_delta: dict[str, float] = {}
    token_delta: dict[str, float] = {}

    for item in frozen_items:
        ablated_qs = per_item_ablated_q[item.item_id]
        full_qs = per_item_full_q[item.item_id]
        if not ablated_qs:
            continue
        paired: PairedResult = paired_comparison(ablated_qs, full_qs)
        mean_tok_delta = sum(per_item_token_deltas[item.item_id]) / len(per_item_token_deltas[item.item_id])
        descriptive_only = paired.n == 1
        summaries.append(
            ItemAblationPairSummary(
                item_id=item.item_id,
                utility_delta=paired.mean_diff,
                token_delta=mean_tok_delta,
                n_pairs=paired.n,
                descriptive_only=descriptive_only,
                ci95_low=paired.ci95_low,
                ci95_high=paired.ci95_high,
                sign_test_p=paired.sign_test_p,
                wins=paired.wins,
                losses=paired.losses,
                ties=paired.ties,
            )
        )
        utility_delta[item.item_id] = paired.mean_diff
        token_delta[item.item_id] = mean_tok_delta

    total_pairs = sum(s.n_pairs for s in summaries)
    all_descriptive = all(s.descriptive_only for s in summaries) if summaries else True
    note = (
        "Single pair per item is descriptive only; run multiple seeds for confidence intervals."
        if all_descriptive
        else "Paired 95% Student-t intervals and two-sided sign test via ncp.eval.paired_comparison."
    )

    result = AblationResult(
        utility_delta=utility_delta,
        token_delta=token_delta,
        pairs=tuple(summaries),
        uncertainty=UncertaintySummary(
            descriptive_only=all_descriptive,
            n_items_evaluated=len(summaries),
            total_valid_pairs=total_pairs,
            note=note,
        ),
        exclusions=tuple(exclusions),
        trials_used=trials_used,
        max_trials=cap,
        backfill_disabled=True,
        seeds=seed_tuple,
        turn_id=turn.turn_id,
        scope_id=turn.scope_id,
        policy_revision=turn.policy_revision,
    )
    recheck_access_before_export(scope=scope, payload=result.to_dict())
    return result
