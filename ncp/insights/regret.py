"""09 / Memory regret.

Captures eligible candidates and exclusion stages at retrieval time using an
opt-in wrapper, and evaluates controlled counterfactual swaps for candidates
that existed at the original turn and pass current access checks.

Security and statistical boundaries:
- Later evidence may identify a candidate, but NEVER enters replay.
- Hidden candidate identifiers or counts are NEVER revealed.
- Do not reconstruct rankings from the current database.
- Unavailable snapshots, revoked items, and fixes learned after the turn yield
  no claimed saving.
- Avoided tokens are reported only as a paired estimate.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, fields
from datetime import datetime
from functools import partial
import hashlib
import json
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from ncp.context_policy import AccessFilter
from ncp.eval import PairedResult, paired_comparison
from ncp.insights.ablation import ContextItem, LiveEvaluationBlockedError, TrialOutcome, TurnContext
from ncp.insights.models import (
    InsightScope,
    PolicyContextError,
    Selection,
    SelectionStage,
    SnapshotValidationError,
    ensure_nonnegative_int,
    ensure_scoped_id,
    ensure_utc_datetime,
)
from ncp.insights.snapshot import recheck_access_before_export
from ncp.tokens import estimate_tokens
from ncp.types import ChunkSource, SubconsciousChunk

if TYPE_CHECKING:
    from ncp.integration.visibility import ReadGuard, Resolution


class TurnSnapshot(BaseModel):
    """Caller-supplied retrieval-time snapshot with authorized candidate selections."""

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
    selections: tuple[Selection, ...] = ()
    available: bool = True
    allow_live_provider: bool = False
    # ``{candidate_id: revision}`` as retrieved. A guarded replay needs it.
    revisions: dict[str, str] | None = None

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

    def trace_digest(self) -> str:
        """Fingerprint of the whole recorded turn. Keep it apart from the snapshot to detect a later change."""
        data = self.model_dump(mode="json")
        if self.access_filter is not None:  # sets have no stable order
            data["access_filter"] = {
                item.name: sorted(value) if isinstance(value, frozenset) else value
                for item in fields(self.access_filter) for value in (getattr(self.access_filter, item.name),)
            }
        return hashlib.sha256(json.dumps(data, sort_keys=True).encode("utf-8")).hexdigest()

    def insight_scope(self) -> InsightScope:
        return InsightScope(
            scope_id=self.scope_id,
            policy_revision=self.policy_revision,
            as_of=self.as_of,
            visible_pipelines=self.visible_pipelines,
            access_filter=self.access_filter,
            principal_id=self.principal_id,
        )


class LaterSolution(BaseModel):
    """Later evidence identifying a candidate fix without injecting later content into replay."""

    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    candidate_id: str
    observed_at: datetime
    revoked: bool = False
    pipeline_id: str | None = None
    scope: Literal["pipeline", "global"] = "pipeline"
    src: ChunkSource = "tool_result"
    base_trust: float = Field(default=0.8, ge=0.0, le=1.0)
    verified: bool = True
    tokens: int | None = None
    later_evidence_ids: tuple[str, ...] = ()

    @field_validator("candidate_id")
    @classmethod
    def _validate_cid(cls, value: str) -> str:
        return ensure_scoped_id(value, "candidate_id")

    @field_validator("observed_at", mode="before")
    @classmethod
    def _validate_observed_at(cls, value: object) -> datetime:
        return ensure_utc_datetime(value, "observed_at")

    @field_validator("tokens", mode="before")
    @classmethod
    def _validate_tokens(cls, value: object) -> int | None:
        if value is None:
            return None
        return ensure_nonnegative_int(value, "tokens")


@dataclass(frozen=True, slots=True)
class RegretConfidence:
    """Confidence and statistical uncertainty for a memory-regret estimate."""

    level: Literal["none", "descriptive_only", "paired_t_ci"]
    n_pairs: int
    descriptive_only: bool
    ci95_low: float | None = None
    ci95_high: float | None = None
    sign_test_p: float | None = None
    note: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "level": self.level,
            "n_pairs": self.n_pairs,
            "descriptive_only": self.descriptive_only,
            "ci95_low": self.ci95_low,
            "ci95_high": self.ci95_high,
            "sign_test_p": self.sign_test_p,
            "note": self.note,
        }


@dataclass(frozen=True, slots=True)
class RegretResult:
    """Result of ``regret.missed(turn_snapshot, later_solution, runner)``."""

    exclusion_stage: SelectionStage
    paired_gain: float
    token_difference: int
    confidence: RegretConfidence
    claimed_saving: bool
    avoided_tokens_estimate: int | None
    reasons: tuple[str, ...]
    scope_id: str = ""
    policy_revision: str = ""
    status: str = "evaluated"
    unevaluated: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "unevaluated": self.unevaluated,
            "exclusion_stage": self.exclusion_stage,
            "paired_gain": self.paired_gain,
            "token_difference": self.token_difference,
            "confidence": self.confidence.to_dict(),
            "claimed_saving": self.claimed_saving,
            "avoided_tokens_estimate": self.avoided_tokens_estimate,
            "reasons": list(self.reasons),
            "scope_id": self.scope_id,
            "policy_revision": self.policy_revision,
        }


class RetrievalTraceWrapper:
    """Opt-in retrieval-time trace collector that keeps hidden candidates opaque.

    Wraps candidate ranking/filtering without altering NCP's default runtime.
    Candidates rejected by ``AccessFilter`` or ``visible_pipelines`` are dropped
    immediately so neither their identifiers nor their count appear in the
    returned ``TurnSnapshot``.
    """

    def __init__(self, scope: InsightScope) -> None:
        self.scope = scope

    def capture(
        self,
        *,
        turn_id: str,
        task_id: str,
        task_class: str,
        model_family: str,
        budget_tokens: int,
        candidates: Sequence[SubconsciousChunk | Mapping[str, Any]],
        selected_ids: Sequence[str],
        stage_reasons: Mapping[str, tuple[SelectionStage, str | None]] | None = None,
        grader_id: str = "deterministic-v1",
        with_revisions: bool = False,
    ) -> TurnSnapshot:
        """Capture authorized selection stages at retrieval time.

        ``with_revisions`` also records which version of each candidate the
        turn saw. That needs candidates that are chunks, and a guarded replay
        needs it.
        """
        revisions: dict[str, str] = {}
        selected_set = set(selected_ids)
        reasons_map = stage_reasons or {}
        authorized_selections: list[Selection] = []
        used_tokens = 0

        for rank_idx, item in enumerate(candidates):
            if isinstance(item, SubconsciousChunk):
                cid = item.chunk_id
                pid = item.pipeline_id
                sc = item.scope
                trust = float(item.base_trust)
                ver = bool(item.verified)
                src = item.src
                tokens = max(1, estimate_tokens(item.content))
                obs_dt = (
                    datetime.fromtimestamp(float(item.valid_from), tz=self.scope.as_of.tzinfo)
                    if item.valid_from is not None and self.scope.as_of is not None
                    else self.scope.as_of
                )
            else:
                cid = str(item["candidate_id"])
                pid = item.get("pipeline_id")
                sc = str(item.get("scope", "pipeline"))
                trust = float(item.get("base_trust", 0.7))
                ver = bool(item.get("verified", True))
                src = item.get("src", "tool_result")
                tokens = int(item["tokens"])
                obs_dt = item.get("observed_at", self.scope.as_of)

            if not self.scope.allows(
                pipeline_id=pid,
                scope=sc,
                base_trust=trust,
                verified=ver,
                src=src,
            ):
                continue

            if with_revisions:
                if not isinstance(item, SubconsciousChunk):
                    raise SnapshotValidationError("with_revisions needs candidates that are chunks")
                from ncp.consistency.sources import revision_token

                revisions[cid] = revision_token(item)
            is_sel = cid in selected_set
            if cid in reasons_map:
                stage, freason = reasons_map[cid]
            elif is_sel:
                stage, freason = "selected", None
                used_tokens += tokens
            elif used_tokens + tokens > budget_tokens:
                stage, freason = "budget", "exceeded_token_budget"
            else:
                stage, freason = "rank", "below_cutoff"

            authorized_selections.append(
                Selection(
                    candidate_id=cid,
                    rank=rank_idx,
                    tokens=tokens,
                    stage=stage,
                    selected=is_sel,
                    observed_at=obs_dt,
                    pipeline_id=pid,
                    scope=sc,  # type: ignore[arg-type]
                    src=src,  # type: ignore[arg-type]
                    base_trust=trust,
                    verified=ver,
                    filter_reason=freason,
                )
            )

        as_of = self.scope.as_of
        if as_of is None:
            raise SnapshotValidationError("RetrievalTraceWrapper requires UTC as_of on InsightScope")

        return TurnSnapshot(
            turn_id=turn_id,
            scope_id=self.scope.scope_id,
            policy_revision=self.scope.policy_revision,
            as_of=as_of,
            task_id=task_id,
            task_class=task_class,
            model_family=model_family,
            budget_tokens=budget_tokens,
            grader_id=grader_id,
            visible_pipelines=self.scope.visible_pipelines,
            access_filter=self.scope.access_filter,
            principal_id=self.scope.principal_id,
            selections=tuple(authorized_selections),
            revisions=revisions if with_revisions else None,
        )


def _no_saving(
    *,
    stage: SelectionStage,
    reason: str,
    scope_id: str = "",
    policy_revision: str = "",
    status: str = "evaluated",
    unevaluated: bool = False,
) -> RegretResult:
    return RegretResult(
        exclusion_stage=stage,
        paired_gain=0.0,
        token_difference=0,
        confidence=RegretConfidence(
            level="none",
            n_pairs=0,
            descriptive_only=True,
            note=reason,
        ),
        claimed_saving=False,
        avoided_tokens_estimate=None,
        reasons=(reason,),
        scope_id=scope_id,
        policy_revision=policy_revision,
        status=status,
        unevaluated=unevaluated,
    )


def _selection_to_context_item(sel: Selection) -> ContextItem:
    return ContextItem(
        item_id=sel.candidate_id,
        tokens=sel.tokens,
        pipeline_id=sel.pipeline_id,
        scope=sel.scope,
        src=sel.src,
        base_trust=sel.base_trust,
        verified=sel.verified,
        rank=sel.rank,
    )


def _build_budget_swapped_items(
    *,
    selected_sels: list[Selection],
    candidate_sel: Selection,
    budget_tokens: int,
) -> tuple[ContextItem, ...] | None:
    """Swap ``candidate_sel`` into the same token budget by evicting lowest-ranked items."""
    if candidate_sel.tokens > budget_tokens:
        return None
    kept = list(selected_sels)
    total = sum(s.tokens for s in kept) + candidate_sel.tokens
    kept_sorted = sorted(kept, key=lambda s: s.rank)
    while kept_sorted and total > budget_tokens:
        dropped = kept_sorted.pop()
        total -= dropped.tokens
    if total > budget_tokens:
        return None
    swapped = [*kept_sorted, candidate_sel]
    return tuple(_selection_to_context_item(s) for s in swapped)


RunnerFn = Callable[..., TrialOutcome | Mapping[str, Any]]


def _run_pair(
    runner: RunnerFn,
    items: tuple[ContextItem, ...],
    *,
    turn_ctx: TurnContext,
    seed: int,
    is_baseline: bool,
) -> TrialOutcome:
    raw = runner(
        items,
        turn=turn_ctx,
        seed=seed,
        budget=turn_ctx.budget_tokens,
        model_family=turn_ctx.model_family,
        grader_id=turn_ctx.grader_id,
        is_baseline=is_baseline,
    )
    if isinstance(raw, TrialOutcome):
        return raw
    return TrialOutcome(
        quality=None if raw.get("quality") is None else float(raw["quality"]),
        tokens=ensure_nonnegative_int(raw.get("tokens", 0), "trial.tokens"),
        status=str(raw.get("status", "ok")),  # type: ignore[arg-type]
        error_reason=raw.get("error_reason"),
    )


class _Withdrawn(Exception):
    """Something the replay rests on may not be used any more. Never leaves this module."""


def _guarded_missed(
    turn: TurnSnapshot | None,
    later_solution: LaterSolution | Mapping[str, Any],
    runner: RunnerFn,
    *,
    seed: int | Sequence[int],
    guard: ReadGuard,
    digest: str | None,
) -> RegretResult:
    boundary = guard.boundary()

    def refused() -> RegretResult:
        return _no_saving(stage="unknown", reason="replay_not_authorized", scope_id=boundary.pipeline_id)

    if (
        not isinstance(turn, TurnSnapshot)
        or digest is None
        or turn.trace_digest() != digest
        or turn.principal_id != boundary.principal
        or (turn.visible_pipelines is not None and boundary.pipeline_id not in turn.visible_pipelines)
    ):
        return refused()
    solution = (
        later_solution if isinstance(later_solution, LaterSolution) else LaterSolution.model_validate(later_solution)
    )
    recorded = {selection.candidate_id: selection for selection in turn.selections}
    if solution.candidate_id not in recorded:
        return refused()
    needed = {solution.candidate_id, *(cid for cid, selection in recorded.items() if selection.selected)}
    readable = guard.resolve(recorded)
    revisions = turn.revisions or {}

    def unchanged(now: Resolution) -> bool:
        """What the replay rests on is still readable, current, and the text the turn saw."""
        return all(cid in now and not now.records[cid].stale and now.records[cid].revision == revisions.get(cid)
                   for cid in needed)

    if not unchanged(readable):
        return refused()
    current = {
        cid: selection.model_copy(update={
            "revoked": False, "pipeline_id": chunk.pipeline_id, "scope": chunk.scope, "src": chunk.src,
            "base_trust": float(chunk.base_trust), "verified": bool(chunk.verified),
        })
        for cid, selection in recorded.items()
        if cid in readable and (chunk := readable.records[cid].chunk).chunk_id == cid
    }
    candidate = current[solution.candidate_id]
    seen = guard.state()

    def checked(*args: Any, **kwargs: Any) -> TrialOutcome | Mapping[str, Any]:
        nonlocal seen
        if (now := guard.state()) != seen:
            if guard.boundary() != boundary or not unchanged(guard.resolve(needed)):
                raise _Withdrawn
            seen = now
        return runner(*args, **kwargs)

    checked.is_live_provider = getattr(runner, "is_live_provider", False)  # type: ignore[attr-defined]
    replay = partial(
        missed, turn,
        # What is known about the candidate now comes from the store, not from the caller.
        solution.model_copy(update={
            name: getattr(candidate, name) for name in ("pipeline_id", "scope", "src", "base_trust", "verified")
        }),
        checked,
        current_scope=turn.insight_scope().model_copy(update={
            "visible_pipelines": (boundary.pipeline_id,), "access_filter": boundary.access_filter,
        }),
        reauthorized_selections=list(current.values()),
        seed=seed,
    )
    try:
        result = replay()
    except _Withdrawn:
        return refused()
    if guard.boundary() != boundary or not unchanged(guard.resolve(needed)):
        return refused()
    return result


def missed(
    turn_snapshot: TurnSnapshot | None,
    later_solution: LaterSolution | Mapping[str, Any],
    runner: RunnerFn,
    *,
    current_scope: InsightScope | None = None,
    reauthorized_selections: Sequence[Selection] | None = None,
    seed: int | Sequence[int] = 42,
    guard: ReadGuard | None = None,
    trace_digest: str | None = None,
) -> RegretResult:
    """Evaluate counterfactual gain of swapping a missed eligible candidate into the turn budget.

    With ``guard``, NCP authorizes the recorded ids itself, before the runner
    is called, whenever access or a hold changes during the replay, and before
    a saving is claimed; callers cannot pass their
    own ``current_scope`` or ``reauthorized_selections``. ``trace_digest`` is
    :meth:`TurnSnapshot.trace_digest` as stored when the turn was captured,
    and is required then, and the turn has to be captured ``with_revisions``.
    Whatever is missing, held, changed or somebody else's gives the same
    answer, without a runner call.
    """
    if guard is not None:
        if current_scope is not None or reauthorized_selections is not None:
            raise ValueError("a guard authorizes the replay itself; do not pass current_scope or selections")
        return _guarded_missed(turn_snapshot, later_solution, runner, seed=seed, guard=guard, digest=trace_digest)
    if turn_snapshot is None or not turn_snapshot.available:
        return _no_saving(stage="unknown", reason="unavailable_snapshot")

    if not isinstance(turn_snapshot, TurnSnapshot):
        raise PolicyContextError("turn_snapshot must be a validated TurnSnapshot")
    if getattr(runner, "is_live_provider", False) and not turn_snapshot.allow_live_provider:
        raise LiveEvaluationBlockedError(
            "Live provider replay is disabled by default; use a deterministic offline runner"
        )

    sol = (
        later_solution
        if isinstance(later_solution, LaterSolution)
        else LaterSolution.model_validate(later_solution)
    )
    snap_scope = turn_snapshot.insight_scope()
    effective_scope = current_scope or snap_scope

    # A-05: Reject scope/principal identity mismatches immediately (zero runner calls).
    if (
        effective_scope.scope_id != snap_scope.scope_id
        or effective_scope.principal_id != snap_scope.principal_id
    ):
        return _no_saving(
            stage="unknown",
            reason="scope_identity_mismatch",
            scope_id=effective_scope.scope_id,
            policy_revision=effective_scope.policy_revision,
        )

    # A-05: Policy or filter change requires fresh authorization of the entire replay input.
    policy_changed = effective_scope.boundary_hash != snap_scope.boundary_hash
    if policy_changed and reauthorized_selections is None:
        return _no_saving(
            stage="unknown",
            reason="policy_changed_requires_fresh_authorization",
            scope_id=effective_scope.scope_id,
            policy_revision=effective_scope.policy_revision,
        )

    # 1. Recheck current access for the candidate BEFORE revealing anything.
    if not effective_scope.allows(
        pipeline_id=sol.pipeline_id,
        scope=sol.scope,
        base_trust=sol.base_trust,
        verified=sol.verified,
        src=sol.src,
    ):
        return _no_saving(
            stage="unknown",
            reason="candidate_unavailable_or_unauthorized",
            scope_id=effective_scope.scope_id,
            policy_revision=effective_scope.policy_revision,
        )

    # 2. Revoked candidate yields no claimed saving (zero runner calls).
    if sol.revoked:
        return _no_saving(
            stage="filtering",
            reason="revoked_item",
            scope_id=effective_scope.scope_id,
            policy_revision=effective_scope.policy_revision,
        )

    # 3. Require availability at the original turn.
    if sol.observed_at > turn_snapshot.as_of:
        return _no_saving(
            stage="unknown",
            reason="learned_after_original_turn",
            scope_id=effective_scope.scope_id,
            policy_revision=effective_scope.policy_revision,
        )

    # 4. Validate the ENTIRE frozen turn trace (and join fresh auth by candidate_id if supplied).
    orig_by_id: dict[str, Selection] = {}
    for orig_sel in turn_snapshot.selections:
        if orig_sel.candidate_id in orig_by_id:
            return _no_saving(
                stage="unknown",
                reason="duplicate_candidate_in_trace",
                scope_id=effective_scope.scope_id,
                policy_revision=effective_scope.policy_revision,
            )
        orig_by_id[orig_sel.candidate_id] = orig_sel

    if reauthorized_selections is not None:
        reauth_by_id: dict[str, Selection] = {}
        for reauth_sel in reauthorized_selections:
            if reauth_sel.candidate_id in reauth_by_id:
                return _no_saving(
                    stage="unknown",
                    reason="duplicate_candidate_in_reauthorization",
                    scope_id=effective_scope.scope_id,
                    policy_revision=effective_scope.policy_revision,
                )
            if reauth_sel.candidate_id not in orig_by_id:
                return _no_saving(
                    stage="unknown",
                    reason="unexpected_candidate_in_reauthorization",
                    scope_id=effective_scope.scope_id,
                    policy_revision=effective_scope.policy_revision,
                )
            reauth_by_id[reauth_sel.candidate_id] = reauth_sel

        joined_selections: list[Selection] = []
        for orig_sel in turn_snapshot.selections:
            reauth_sel = reauth_by_id.get(orig_sel.candidate_id)
            if reauth_sel is None:
                if orig_sel.selected:
                    return _no_saving(
                        stage="unknown",
                        reason="missing_fresh_baseline_authorization",
                        scope_id=effective_scope.scope_id,
                        policy_revision=effective_scope.policy_revision,
                    )
                if orig_sel.candidate_id == sol.candidate_id:
                    return _no_saving(
                        stage="unknown",
                        reason="missing_fresh_candidate_authorization",
                        scope_id=effective_scope.scope_id,
                        policy_revision=effective_scope.policy_revision,
                    )
                continue
            if reauth_sel.selected != orig_sel.selected:
                return _no_saving(
                    stage="unknown",
                    reason="reauthorization_changed_baseline_selection",
                    scope_id=effective_scope.scope_id,
                    policy_revision=effective_scope.policy_revision,
                )
            if (
                reauth_sel.rank != orig_sel.rank
                or reauth_sel.stage != orig_sel.stage
                or reauth_sel.tokens != orig_sel.tokens
                or reauth_sel.observed_at != orig_sel.observed_at
            ):
                return _no_saving(
                    stage="unknown",
                    reason="reauthorization_mutated_trace",
                    scope_id=effective_scope.scope_id,
                    policy_revision=effective_scope.policy_revision,
                )
            joined_selections.append(
                orig_sel.model_copy(
                    update={
                        "revoked": reauth_sel.revoked,
                        "pipeline_id": reauth_sel.pipeline_id,
                        "scope": reauth_sel.scope,
                        "src": reauth_sel.src,
                        "base_trust": reauth_sel.base_trust,
                        "verified": reauth_sel.verified,
                    }
                )
            )
        source_selections: tuple[Selection, ...] = tuple(joined_selections)
    else:
        source_selections = turn_snapshot.selections

    for sel in source_selections:
        if sel.selected:
            if sel.revoked:
                return _no_saving(
                    stage="filtering",
                    reason="revoked_baseline_item",
                    scope_id=effective_scope.scope_id,
                    policy_revision=effective_scope.policy_revision,
                )
            if not effective_scope.allows(
                pipeline_id=sel.pipeline_id,
                scope=sel.scope,
                base_trust=sel.base_trust,
                verified=sel.verified,
                src=sel.src,
            ):
                return _no_saving(
                    stage="unknown",
                    reason="unauthorized_baseline_item",
                    scope_id=effective_scope.scope_id,
                    policy_revision=effective_scope.policy_revision,
                )

    visible_selections = [
        sel
        for sel in source_selections
        if effective_scope.allows(
            pipeline_id=sel.pipeline_id,
            scope=sel.scope,
            base_trust=sel.base_trust,
            verified=sel.verified,
            src=sel.src,
        )
    ]
    candidate_sel = next(
        (sel for sel in visible_selections if sel.candidate_id == sol.candidate_id),
        None,
    )
    if candidate_sel is None:
        return _no_saving(
            stage="unknown",
            reason="candidate_not_in_turn_trace",
            scope_id=effective_scope.scope_id,
            policy_revision=effective_scope.policy_revision,
        )
    if candidate_sel.revoked:
        return _no_saving(
            stage="filtering",
            reason="revoked_item",
            scope_id=effective_scope.scope_id,
            policy_revision=effective_scope.policy_revision,
        )
    if candidate_sel.observed_at is not None and candidate_sel.observed_at > turn_snapshot.as_of:
        return _no_saving(
            stage="unknown",
            reason="learned_after_original_turn",
            scope_id=effective_scope.scope_id,
            policy_revision=effective_scope.policy_revision,
        )

    stage: SelectionStage = candidate_sel.stage
    if candidate_sel.selected:
        return _no_saving(
            stage="selected",
            reason="already_selected",
            scope_id=effective_scope.scope_id,
            policy_revision=effective_scope.policy_revision,
        )

    selected_sels = [sel for sel in visible_selections if sel.selected]
    baseline_items = tuple(_selection_to_context_item(sel) for sel in selected_sels)
    swapped_items = _build_budget_swapped_items(
        selected_sels=selected_sels,
        candidate_sel=candidate_sel,
        budget_tokens=turn_snapshot.budget_tokens,
    )
    if swapped_items is None:
        return _no_saving(
            stage=stage,
            reason="candidate_exceeds_turn_budget",
            scope_id=effective_scope.scope_id,
            policy_revision=effective_scope.policy_revision,
        )

    turn_ctx = TurnContext(
        turn_id=turn_snapshot.turn_id,
        scope_id=effective_scope.scope_id,
        policy_revision=effective_scope.policy_revision,
        as_of=turn_snapshot.as_of,
        task_id=turn_snapshot.task_id,
        task_class=turn_snapshot.task_class,
        model_family=turn_snapshot.model_family,
        budget_tokens=turn_snapshot.budget_tokens,
        grader_id=turn_snapshot.grader_id,
        visible_pipelines=effective_scope.visible_pipelines,
        access_filter=effective_scope.access_filter,
        principal_id=effective_scope.principal_id,
        items=baseline_items,
        allow_live_provider=turn_snapshot.allow_live_provider,
    )

    seed_tuple: tuple[int, ...] = (
        (seed,) if isinstance(seed, int) and not isinstance(seed, bool) else tuple(int(s) for s in seed)
    )
    baseline_qs: list[float] = []
    swapped_qs: list[float] = []
    token_diffs: list[int] = []

    for s in seed_tuple:
        b_out = _run_pair(runner, baseline_items, turn_ctx=turn_ctx, seed=s, is_baseline=True)
        s_out = _run_pair(runner, swapped_items, turn_ctx=turn_ctx, seed=s, is_baseline=False)
        if b_out.status != "ok" or b_out.quality is None or s_out.status != "ok" or s_out.quality is None:
            continue
        baseline_qs.append(float(b_out.quality))
        swapped_qs.append(float(s_out.quality))
        token_diffs.append(int(s_out.tokens) - int(b_out.tokens))

    if not baseline_qs:
        return _no_saving(
            stage=stage,
            reason="all_replay_pairs_failed",
            scope_id=effective_scope.scope_id,
            policy_revision=effective_scope.policy_revision,
        )

    paired: PairedResult = paired_comparison(baseline_qs, swapped_qs)
    mean_tok_diff = round(sum(token_diffs) / len(token_diffs))
    claimed = paired.mean_diff > 0.0
    avoided_est = max(0, -mean_tok_diff) if claimed else 0

    confidence = RegretConfidence(
        level="descriptive_only" if paired.n == 1 else "paired_t_ci",
        n_pairs=paired.n,
        descriptive_only=(paired.n == 1),
        ci95_low=paired.ci95_low,
        ci95_high=paired.ci95_high,
        sign_test_p=paired.sign_test_p,
        note=(
            "Single paired replay is descriptive only."
            if paired.n == 1
            else "Paired 95% t-CI over controlled budget-matched swaps."
        ),
    )

    result = RegretResult(
        exclusion_stage=stage,
        paired_gain=paired.mean_diff,
        token_difference=mean_tok_diff,
        confidence=confidence,
        claimed_saving=claimed,
        avoided_tokens_estimate=avoided_est if claimed else None,
        reasons=(f"excluded_at_{stage}",),
        scope_id=effective_scope.scope_id,
        policy_revision=effective_scope.policy_revision,
    )
    recheck_access_before_export(scope=effective_scope, payload=result.to_dict())
    return result
