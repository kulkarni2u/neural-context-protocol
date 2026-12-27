"""06 / Context debt.

Detects contradictions, stale dependencies, weak evidence, deep derivations,
and repeated low utility across a scoped snapshot and prior insight reports.
Deduplicates by scoped cause, counts only distinct visible active tasks, scores
``severity * (1 + distinct_affected_active_tasks)``, breaks ties by stable ID,
separates incomplete coverage and missing utility measurements (never treated
as waste), and emits strictly advisory ``next_check`` actions.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal

from ncp.insights.ablation import AblationResult
from ncp.insights.consensus import ConsensusResult
from ncp.insights.coverage import CoverageResult
from ncp.insights.models import (
    InsightScope,
    Observation,
    PolicyContextError,
    Snapshot,
    SnapshotValidationError,
    ensure_nonnegative,
    ensure_utc_datetime,
)
from ncp.insights.snapshot import recheck_access_before_export

if TYPE_CHECKING:
    from ncp.integration.findings import Findings

DebtCategory = Literal[
    "contradiction",
    "stale_dependency",
    "weak_evidence",
    "deep_derivation",
    "repeated_low_utility",
    "open_hold",
    "unresolved_impact",
]

DEFAULT_WEIGHTS: dict[str, float] = {
    "contradiction": 1.0,
    "stale_dependency": 1.0,
    "weak_evidence": 1.0,
    "deep_derivation": 1.0,
    "repeated_low_utility": 1.0,
    "open_hold": 1.0,
    "unresolved_impact": 1.0,
}


@dataclass(frozen=True, slots=True)
class AdvisoryCheck:
    """Strictly advisory follow-up check (never mutates state or bypasses exclusions)."""

    action: str
    target_id: str
    reason: str
    advisory: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "target_id": self.target_id,
            "reason": self.reason,
            "advisory": self.advisory,
        }


@dataclass(frozen=True, slots=True)
class DebtIssue:
    """One deduplicated context-debt item."""

    issue: str
    category: DebtCategory
    cause_id: str
    scope_id: str
    severity: int
    affected_tasks: tuple[str, ...]
    score: float
    score_breakdown: dict[str, Any]
    next_check: AdvisoryCheck

    def to_dict(self) -> dict[str, Any]:
        return {
            "issue": self.issue,
            "category": self.category,
            "cause_id": self.cause_id,
            "scope_id": self.scope_id,
            "severity": self.severity,
            "affected_tasks": list(self.affected_tasks),
            "score": self.score,
            "score_breakdown": dict(self.score_breakdown),
            "next_check": self.next_check.to_dict(),
        }


@dataclass(frozen=True, slots=True)
class IncompleteCoverageItem:
    """Incomplete coverage or unknown utility surfaced separately from debt waste."""

    item_id: str
    scope_id: str
    status: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "item_id": self.item_id,
            "scope_id": self.scope_id,
            "status": self.status,
            "reason": self.reason,
        }


@dataclass(frozen=True, slots=True)
class DebtReport:
    """Ranked context-debt report with incomplete coverage separated."""

    issues: tuple[DebtIssue, ...]
    incomplete_coverage: tuple[IncompleteCoverageItem, ...]
    unknown_utility_ids: tuple[str, ...]
    scope_id: str
    policy_revision: str
    as_of: str

    def __len__(self) -> int:
        return len(self.issues)

    def __iter__(self) -> Iterator[DebtIssue]:
        return iter(self.issues)

    def __getitem__(self, index: int) -> DebtIssue:
        return self.issues[index]

    def to_dict(self) -> dict[str, Any]:
        return {
            "scope_id": self.scope_id,
            "policy_revision": self.policy_revision,
            "as_of": self.as_of,
            "issues": [item.to_dict() for item in self.issues],
            "incomplete_coverage": [item.to_dict() for item in self.incomplete_coverage],
            "unknown_utility_ids": list(self.unknown_utility_ids),
        }

    def to_text(self) -> str:
        lines = [
            f"Context Debt Report (scope={self.scope_id}, policy={self.policy_revision}, as_of={self.as_of})",
            f"Ranked issues: {len(self.issues)} | Incomplete coverage items: {len(self.incomplete_coverage)} | Unknown utility items: {len(self.unknown_utility_ids)}",
        ]
        for idx, item in enumerate(self.issues, start=1):
            lines.append(
                f"  {idx}. [{item.category}] {item.issue} score={item.score:g} "
                f"(sev={item.severity}, tasks={len(item.affected_tasks)}) "
                f"-> advisory: {item.next_check.action}({item.next_check.target_id})"
            )
        if self.incomplete_coverage:
            lines.append("Incomplete coverage (not counted as waste):")
            for inc in self.incomplete_coverage:
                lines.append(f"  - {inc.item_id} [{inc.status}]: {inc.reason}")
        return "\n".join(lines)


@dataclass
class _CandidateDebt:
    issue_id: str
    category: DebtCategory
    cause_id: str
    scope_id: str
    severity: int
    task_ids: set[str]
    next_check: AdvisoryCheck


def _validate_weights(weights: Mapping[str, float] | None) -> dict[str, float]:
    resolved = dict(DEFAULT_WEIGHTS)
    if weights is None:
        return resolved
    for k, v in weights.items():
        resolved[str(k)] = ensure_nonnegative(v, f"weights[{k!r}]")
    return resolved


def _is_stale(obs: Observation, as_of_dt: datetime, max_age_seconds: float | None) -> bool:
    if obs.superseded_by is not None:
        return True
    if obs.expiry is not None and obs.expiry <= as_of_dt:
        return True
    if obs.valid_to is not None and obs.valid_to <= as_of_dt:
        return True
    if max_age_seconds is not None and (as_of_dt - obs.observed_at).total_seconds() > max_age_seconds:
        return True
    return False


def rank_issues(
    snapshot: Snapshot,
    reports: Sequence[Any] = (),
    weights: Mapping[str, float] | None = None,
    as_of: datetime | str | float | int | None = None,
    *,
    min_trust_threshold: float = 0.5,
    max_derivation_depth: int = 3,
    max_age_seconds: float | None = None,
    min_low_utility_trials: int = 2,
    findings: Findings | None = None,
) -> DebtReport:
    """Detect, deduplicate, and rank context debt issues for a scoped snapshot.

    ``findings`` adds the open holds and unresolved impacts of the consistency
    sidecar. They come from ``ReadGuard.findings()``, which has already left
    out what the principal may not know.
    """
    if not isinstance(snapshot, Snapshot):
        raise PolicyContextError("rank_issues requires a validated Snapshot with policy context")
    as_of_dt = ensure_utc_datetime(as_of, "as_of") if as_of is not None else snapshot.as_of
    resolved_weights = _validate_weights(weights)
    scope: InsightScope = snapshot.insight_scope()

    # Visible active tasks only
    visible_active_tasks = {
        t.task_id: t
        for t in snapshot.tasks
        if t.is_active and scope.allows(pipeline_id=t.pipeline_id, scope=t.scope)
    }
    tasks_by_obs: dict[str, set[str]] = {}
    for task_id, task in visible_active_tasks.items():
        for aid in task.affected_ids:
            tasks_by_obs.setdefault(aid, set()).add(task_id)

    # Visible observations only
    visible_obs = {
        obs.id: obs
        for obs in snapshot.observations
        if scope.allows(
            pipeline_id=obs.pipeline_id,
            scope=obs.scope,
            base_trust=obs.base_trust,
            verified=obs.verified,
            src=obs.src,
        )
    }

    dedup: dict[tuple[str, str, DebtCategory], _CandidateDebt] = {}
    incomplete_items: dict[tuple[str, str], IncompleteCoverageItem] = {}
    unknown_utility_ids: set[str] = set()

    def _record(
        *,
        category: DebtCategory,
        cause_id: str,
        scope_id: str,
        severity: int,
        task_ids: set[str],
        next_check: AdvisoryCheck,
        authorized_tasks: bool = False,
    ) -> None:
        if severity not in (1, 2, 3):
            raise SnapshotValidationError(f"severity must be 1, 2, or 3, got {severity}")
        key = (scope_id, cause_id, category)
        stable_id = f"{category}:{scope_id}:{cause_id}"
        visible_only = {tid for tid in task_ids if authorized_tasks or tid in visible_active_tasks}
        existing = dedup.get(key)
        if existing is None:
            dedup[key] = _CandidateDebt(
                issue_id=stable_id,
                category=category,
                cause_id=cause_id,
                scope_id=scope_id,
                severity=severity,
                task_ids=set(visible_only),
                next_check=next_check,
            )
        else:
            existing.severity = max(existing.severity, severity)
            existing.task_ids.update(visible_only)

    # 1. Inspect visible observations
    for obs in visible_obs.values():
        if obs.quarantined or obs.tombstoned:
            continue
        cause = obs.aliased_to or obs.id
        obs_scope = obs.scope_id or obs.pipeline_id or snapshot.scope_id
        affected = tasks_by_obs.get(obs.id, set()) | tasks_by_obs.get(cause, set())

        if obs.contradicted_by or obs.dissent_from:
            _record(
                category="contradiction",
                cause_id=cause,
                scope_id=obs_scope,
                severity=3,
                task_ids=affected,
                next_check=AdvisoryCheck(
                    action="inspect_contradiction",
                    target_id=cause,
                    reason="Conflicting evidence or dissent edge requires human/verifier adjudication.",
                ),
            )
        if _is_stale(obs, as_of_dt, max_age_seconds):
            sev = 3 if (obs.expiry is not None and obs.expiry <= as_of_dt) or obs.superseded_by else 2
            _record(
                category="stale_dependency",
                cause_id=cause,
                scope_id=obs_scope,
                severity=sev,
                task_ids=affected,
                next_check=AdvisoryCheck(
                    action="refresh_stale_evidence",
                    target_id=cause,
                    reason="Observation is expired, superseded, or past freshness SLA.",
                ),
            )
        if obs.base_trust < min_trust_threshold or not obs.verified:
            sev = 1 if (not affected and obs.base_trust < min_trust_threshold) else 2
            _record(
                category="weak_evidence",
                cause_id=cause,
                scope_id=obs_scope,
                severity=sev,
                task_ids=affected,
                next_check=AdvisoryCheck(
                    action="reverify_source",
                    target_id=cause,
                    reason="Source is unverified or below trust threshold.",
                ),
            )
        if obs.derivation_depth > max_derivation_depth:
            _record(
                category="deep_derivation",
                cause_id=cause,
                scope_id=obs_scope,
                severity=2,
                task_ids=affected,
                next_check=AdvisoryCheck(
                    action="verify_root_source",
                    target_id=cause,
                    reason=f"Derivation depth {obs.derivation_depth} exceeds {max_derivation_depth}.",
                ),
            )

    if not snapshot.task_list_complete:
        incomplete_items[(snapshot.scope_id, "task_list")] = IncompleteCoverageItem(
            item_id="task_list",
            scope_id=snapshot.scope_id,
            status="incomplete_task_list",
            reason=snapshot.task_list_error or "task_list_incomplete",
        )
    if not snapshot.search_complete:
        incomplete_items[(snapshot.scope_id, "chunk_search")] = IncompleteCoverageItem(
            item_id="chunk_search",
            scope_id=snapshot.scope_id,
            status="incomplete_search",
            reason=",".join(snapshot.search_reasons) or "bounded_search",
        )

    if findings is not None:
        if findings.pipeline_id != snapshot.scope_id and findings.pipeline_id not in (snapshot.visible_pipelines or ()):
            raise PolicyContextError("findings and snapshot belong to different pipelines")
        if findings.principal != snapshot.principal_id:
            raise PolicyContextError("findings and snapshot belong to different principals")
        for found in findings.items:
            held = found.kind == "open_hold"
            _record(
                category=found.kind,
                cause_id=found.cause_id,
                scope_id=findings.pipeline_id,
                severity=3,
                task_ids=set(found.task_ids) | tasks_by_obs.get(found.cause_id, set()),
                next_check=AdvisoryCheck(
                    action="review_hold" if held else "revalidate_task",
                    target_id=found.cause_id,
                    reason="Release with fresh evidence, or retire the item."
                    if held else "A dependency changed; revalidate the tasks with fresh evidence.",
                ),
                authorized_tasks=True,
            )
        if not findings.walks_complete:
            incomplete_items[(findings.pipeline_id, "impact_walk")] = IncompleteCoverageItem(
                item_id="impact_walk",
                scope_id=findings.pipeline_id,
                status="incomplete_walk",
                reason="impact_walk_unfinished",
            )

    # 2. Inspect outcomes on snapshot for repeated low utility vs unknown utility
    outcomes_by_chunk: dict[str, list[float]] = {}
    missing_utility_chunks: set[str] = set()
    for out in snapshot.outcomes:
        if out.status != "ok" or out.quality is None:
            for cid in out.chunk_ids:
                missing_utility_chunks.add(cid)
            continue
        for cid in out.chunk_ids:
            outcomes_by_chunk.setdefault(cid, []).append(float(out.quality))

    # Any visible observation with 0 valid utility outcomes is unknown, never waste!
    for obs_id in visible_obs:
        if obs_id in missing_utility_chunks and obs_id not in outcomes_by_chunk:
            unknown_utility_ids.add(obs_id)

    for cid, qualities in outcomes_by_chunk.items():
        if len(qualities) >= min_low_utility_trials and (sum(qualities) / len(qualities)) < 0.5:
            obs = visible_obs.get(cid)
            cause = obs.aliased_to or cid if obs else cid
            obs_scope = (obs.scope_id or obs.pipeline_id or snapshot.scope_id) if obs else snapshot.scope_id
            _record(
                category="repeated_low_utility",
                cause_id=cause,
                scope_id=obs_scope,
                severity=2,
                task_ids=tasks_by_obs.get(cid, set()),
                next_check=AdvisoryCheck(
                    action="run_counterfactual_ablation",
                    target_id=cause,
                    reason="Repeated low paired quality across authorized outcomes.",
                ),
            )

    # 3. Inspect upstream insight reports (ConsensusResult, CoverageResult, AblationResult, dict)
    for rep in reports:
        if isinstance(rep, ConsensusResult):
            rep_scope = rep.scope_id or snapshot.scope_id
            if rep.incomplete:
                incomplete_items[(rep_scope, rep.claim_id)] = IncompleteCoverageItem(
                    item_id=rep.claim_id,
                    scope_id=rep_scope,
                    status=rep.status,
                    reason=",".join(rep.reasons) or "incomplete_provenance",
                )
            if rep.status == "CONTESTED":
                cause = rep.roots[0] if rep.roots else rep.claim_id
                _record(
                    category="contradiction",
                    cause_id=cause,
                    scope_id=rep_scope,
                    severity=3,
                    task_ids=tasks_by_obs.get(cause, set()),
                    next_check=AdvisoryCheck(
                        action="adjudicate_dissent",
                        target_id=cause,
                        reason="Consensus assessment reported contested evidence.",
                    ),
                )
            elif rep.status == "CORRELATED" and rep.supporting_count > 1:
                cause = rep.roots[0] if rep.roots else rep.claim_id
                _record(
                    category="weak_evidence",
                    cause_id=cause,
                    scope_id=rep_scope,
                    severity=2,
                    task_ids=tasks_by_obs.get(cause, set()),
                    next_check=AdvisoryCheck(
                        action="collect_independent_observation",
                        target_id=cause,
                        reason=f"{rep.supporting_count} reports collapsed onto 1 root.",
                    ),
                )
        elif isinstance(rep, CoverageResult):
            for finding in rep.contested:
                _record(
                    category="contradiction",
                    cause_id=finding.key,
                    scope_id=finding.scope_id,
                    severity=3 if finding.severity in ("high", "critical") else 2,
                    task_ids=tasks_by_obs.get(finding.key, set()),
                    next_check=AdvisoryCheck(
                        action="resolve_contested_requirement",
                        target_id=finding.key,
                        reason="Requirement has conflicting active evidence.",
                    ),
                )
            for finding in rep.stale:
                _record(
                    category="stale_dependency",
                    cause_id=finding.key,
                    scope_id=finding.scope_id,
                    severity=3 if finding.severity in ("high", "critical") else 2,
                    task_ids=tasks_by_obs.get(finding.key, set()),
                    next_check=AdvisoryCheck(
                        action="refresh_requirement_evidence",
                        target_id=finding.key,
                        reason="Requirement evidence is stale.",
                    ),
                )
            for finding in rep.unverified:
                _record(
                    category="weak_evidence",
                    cause_id=finding.key,
                    scope_id=finding.scope_id,
                    severity=2 if finding.severity in ("high", "critical") else 1,
                    task_ids=tasks_by_obs.get(finding.key, set()),
                    next_check=AdvisoryCheck(
                        action="verify_requirement_evidence",
                        target_id=finding.key,
                        reason="Requirement lacks verified or independent roots.",
                    ),
                )
            for finding in (*rep.missing, *rep.unknown):
                incomplete_items[(finding.scope_id, finding.key)] = IncompleteCoverageItem(
                    item_id=finding.key,
                    scope_id=finding.scope_id,
                    status=finding.status,
                    reason=",".join(finding.reasons) or finding.status,
                )
            if not rep.assessed:
                incomplete_items[(rep.scope_id, rep.checklist_id)] = IncompleteCoverageItem(
                    item_id=rep.checklist_id,
                    scope_id=rep.scope_id,
                    status="no_assessment",
                    reason=",".join(rep.reasons) or "empty_checklist",
                )
        elif isinstance(rep, AblationResult):
            if rep.unevaluated:
                incomplete_items[(rep.scope_id, rep.turn_id)] = IncompleteCoverageItem(
                    item_id=rep.turn_id,
                    scope_id=rep.scope_id,
                    status="UNEVALUATED",
                    reason="no_declared_evaluator",
                )
                continue
            for pair in rep.pairs:
                if pair.utility_delta <= 0.0 and pair.n_pairs >= min_low_utility_trials:
                    _record(
                        category="repeated_low_utility",
                        cause_id=pair.item_id,
                        scope_id=rep.scope_id,
                        severity=2,
                        task_ids=tasks_by_obs.get(pair.item_id, set()),
                        next_check=AdvisoryCheck(
                            action="review_low_utility_chunk",
                            target_id=pair.item_id,
                            reason=f"Paired utility_delta={pair.utility_delta:.3f} over {pair.n_pairs} trials.",
                        ),
                    )
            for exc in rep.exclusions:
                unknown_utility_ids.add(exc.item_id)
                incomplete_items[(rep.scope_id, exc.item_id)] = IncompleteCoverageItem(
                    item_id=exc.item_id,
                    scope_id=rep.scope_id,
                    status="unknown_utility",
                    reason=exc.reason,
                )
        elif isinstance(rep, Mapping):
            # Support pre-structured issue/utility inputs in caller dicts
            for uid in rep.get("missing_utility_ids", ()):
                unknown_utility_ids.add(str(uid))
                incomplete_items[(snapshot.scope_id, str(uid))] = IncompleteCoverageItem(
                    item_id=str(uid),
                    scope_id=snapshot.scope_id,
                    status="unknown_utility",
                    reason="missing_utility_measurement",
                )

    ranked: list[DebtIssue] = []
    for cand in dedup.values():
        affected_tuple = tuple(sorted(cand.task_ids))
        base_score = cand.severity * (1 + len(affected_tuple))
        weight = resolved_weights.get(cand.category, 1.0)
        total_score = float(base_score) * weight
        breakdown = {
            "severity": cand.severity,
            "affected_active_tasks": len(affected_tuple),
            "base_score": base_score,
            "weight": weight,
            "total_score": total_score,
        }
        ranked.append(
            DebtIssue(
                issue=cand.issue_id,
                category=cand.category,
                cause_id=cand.cause_id,
                scope_id=cand.scope_id,
                severity=cand.severity,
                affected_tasks=affected_tuple,
                score=total_score,
                score_breakdown=breakdown,
                next_check=cand.next_check,
            )
        )

    # Sort descending by score, then severity, then break ties by stable issue ID.
    ranked.sort(key=lambda item: (-item.score, -item.severity, item.issue))

    inc_sorted = tuple(
        sorted(incomplete_items.values(), key=lambda x: (x.scope_id, x.item_id, x.status))
    )
    report = DebtReport(
        issues=tuple(ranked),
        incomplete_coverage=inc_sorted,
        unknown_utility_ids=tuple(sorted(unknown_utility_ids)),
        scope_id=snapshot.scope_id,
        policy_revision=snapshot.policy_revision,
        as_of=as_of_dt.isoformat(),
    )
    recheck_access_before_export(scope=scope, payload=report.to_dict())
    return report
