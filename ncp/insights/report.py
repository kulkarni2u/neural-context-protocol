"""Unified JSON and plain-text reporting over all six ``ncp.insights`` analyses."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
import json
from pathlib import Path
from typing import Any

from ncp.insights.ablation import AblationResult, ContextItem, TrialOutcome, TurnContext, evaluate
from ncp.insights.consensus import ConsensusResult, assess_support
from ncp.insights.coverage import Checklist, CoverageResult, RequirementSpec, coverage
from ncp.insights.debt import DebtReport, rank_issues
from ncp.insights.models import (
    Observation,
    Outcome,
    Selection,
    Snapshot,
    TaskInfo,
    ensure_utc_datetime,
)
from ncp.insights.portability import (
    ClaimSpec,
    PortabilityResult,
    RenderingCatalog,
    RenderingVariant,
    choose,
)
from ncp.insights.regret import LaterSolution, RegretResult, TurnSnapshot, missed
from ncp.insights.snapshot import recheck_access_before_export


@dataclass(frozen=True, slots=True)
class InsightsReport:
    """Single result object rendered to both JSON and plain-text summaries."""

    mode: str
    seed: int
    scope_id: str
    policy_revision: str
    as_of: str
    consensus: ConsensusResult
    coverage: CoverageResult
    ablation: AblationResult
    regret: RegretResult
    portability_recommendation: PortabilityResult
    portability_abstention: PortabilityResult
    debt: DebtReport

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": "v1",
            "mode": self.mode,
            "seed": self.seed,
            "scope_id": self.scope_id,
            "policy_revision": self.policy_revision,
            "as_of": self.as_of,
            "consensus": self.consensus.to_dict(),
            "coverage": self.coverage.to_dict(),
            "ablation": self.ablation.to_dict(),
            "regret": self.regret.to_dict(),
            "portability": {
                "recommendation": self.portability_recommendation.to_dict(),
                "abstention": self.portability_abstention.to_dict(),
            },
            "debt": self.debt.to_dict(),
        }

    def to_json(self, *, indent: int = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent, sort_keys=False)

    def to_text(self) -> str:
        rec = self.portability_recommendation
        abst = self.portability_abstention
        lines = [
            f"NCP Insights Report ({self.mode}, seed={self.seed})",
            f"Scope: {self.scope_id} | Policy: {self.policy_revision} | As-of: {self.as_of}",
            "",
            f"[02 False Consensus] claim={self.consensus.claim_id} status={self.consensus.status} "
            f"roots={list(self.consensus.roots)} independent_count={self.consensus.independent_count} "
            f"supporting={self.consensus.supporting_count}",
            f"[10 Coverage] checklist={self.coverage.checklist_id}@{self.coverage.checklist_version} "
            f"report_key={self.coverage.report_key} assessed={self.coverage.assessed} "
            f"verified={len(self.coverage.verified)} contested={len(self.coverage.contested)} "
            f"stale={len(self.coverage.stale)} unverified={len(self.coverage.unverified)} "
            f"missing={len(self.coverage.missing)} unknown={len(self.coverage.unknown)}",
            f"[05 Counterfactual Ablation] trials_used={self.ablation.trials_used}/{self.ablation.max_trials} "
            f"utility_delta={self.ablation.utility_delta} "
            f"descriptive_only={self.ablation.uncertainty.descriptive_only}",
            f"[09 Memory Regret] exclusion_stage={self.regret.exclusion_stage} "
            f"paired_gain={self.regret.paired_gain:.3f} token_difference={self.regret.token_difference} "
            f"confidence={self.regret.confidence.level} claimed_saving={self.regret.claimed_saving}",
            f"[11 Portability Recommendation] model={rec.model_family} variant={rec.variant_id} "
            f"format={rec.format} quality={rec.quality} cost={rec.cost} samples={rec.sample_count}",
            f"[11 Portability Abstention] model={abst.model_family} abstained={abst.abstained} "
            f"reason={abst.fallback_reason}",
            "",
            self.debt.to_text(),
        ]
        return "\n".join(lines)


def _offline_case_runner(items: tuple[ContextItem, ...], *, turn: TurnContext, seed: int, budget: int, model_family: str, grader_id: str, is_baseline: bool) -> TrialOutcome:
    """Deterministic offline evaluator used for demo/case replay (no network/writes)."""
    ids = {it.item_id for it in items}
    tokens = sum(it.tokens for it in items)
    # Deterministic quality model for Kafka 250 -> 500 partition scenario:
    # - correction_500_partitions is essential (+0.50)
    # - stale_250_summary is harmful (-0.15)
    # - redundant_copy_1 is redundant (0.00)
    score = 0.40
    if "correction_500_partitions" in ids or "obs_kafka_500_correction" in ids:
        score += 0.50
    if "stale_250_summary" in ids or any(i.startswith("agent_report_") for i in ids):
        score -= 0.15
    # Deterministic tiny seed jitter that cancels cleanly in paired diffs
    jitter = ((seed % 5) - 2) * 0.005
    bounded_score = max(0.0, min(1.0, round(score + jitter, 6)))
    return TrialOutcome(quality=bounded_score, tokens=tokens, status="ok")


def run_report_from_case(case: Mapping[str, Any], *, mode: str = "report", seed_override: int | None = None) -> InsightsReport:
    """Execute all six insights capabilities from a validated JSON-compatible case dict."""
    seed = int(seed_override if seed_override is not None else case.get("seed", 42))
    as_of: datetime = ensure_utc_datetime(case["as_of"], "as_of")
    scope_id = str(case["scope_id"])
    policy_revision = str(case["policy_revision"])
    visible_pipelines = tuple(case.get("visible_pipelines") or (scope_id,))

    observations = tuple(Observation.model_validate(o) for o in case.get("observations", ()))
    selections = tuple(Selection.model_validate(s) for s in case.get("selections", ()))
    outcomes = tuple(Outcome.model_validate(o) for o in case.get("outcomes", ()))
    tasks = tuple(TaskInfo.model_validate(t) for t in case.get("tasks", ()))

    snapshot = Snapshot(
        schema_version=case.get("schema_version", "v1"),
        scope_id=scope_id,
        policy_revision=policy_revision,
        as_of=as_of,
        turn_id=str(case["turn_id"]),
        task_class=str(case["task_class"]),
        visible_pipelines=visible_pipelines,
        budget_tokens=int(case.get("budget_tokens", 200)),
        search_complete=bool(case.get("search_complete", True)),
        observations=observations,
        selections=selections,
        outcomes=outcomes,
        tasks=tasks,
    )

    # 1. 02 / False consensus detection
    consensus_cfg = case["consensus"]
    consensus_res = assess_support(
        claim_id=str(consensus_cfg["claim_id"]),
        supporting_ids=list(consensus_cfg["supporting_ids"]),
        scope=snapshot,
        dissent_ids=list(consensus_cfg.get("dissent_ids", ())),
    )

    # 2. 10 / Collective blind spots
    checklist_cfg = case["checklist"]
    checklist = Checklist(
        checklist_id=str(checklist_cfg["checklist_id"]),
        version=str(checklist_cfg["version"]),
        domain=str(checklist_cfg.get("domain", "kafka")),
        requirements=tuple(
            RequirementSpec.model_validate(r) for r in checklist_cfg.get("requirements", ())
        ),
    )
    coverage_res = coverage(checklist, snapshot, as_of)

    # 3. 05 / Counterfactual memory evaluation
    ablation_cfg = case["ablation"]
    turn_ctx = TurnContext(
        turn_id=str(ablation_cfg.get("turn_id", snapshot.turn_id)),
        scope_id=scope_id,
        policy_revision=policy_revision,
        as_of=as_of,
        task_id=str(ablation_cfg["task_id"]),
        task_class=snapshot.task_class,
        model_family=str(ablation_cfg.get("model_family", "small-fast")),
        budget_tokens=int(ablation_cfg.get("budget_tokens", snapshot.budget_tokens)),
        grader_id=str(ablation_cfg.get("grader_id", "deterministic-kafka-v1")),
        visible_pipelines=visible_pipelines,
        items=tuple(ContextItem.model_validate(it) for it in ablation_cfg["items"]),
    )
    ablation_seeds = tuple(ablation_cfg.get("seeds") or (seed, seed + 1, seed + 2))
    ablation_res = evaluate(
        turn_ctx,
        _offline_case_runner,
        max_trials=int(ablation_cfg.get("max_trials", 20)),
        seed=ablation_seeds,
    )

    # 4. 09 / Memory regret
    regret_cfg = case["regret"]
    turn_snap = TurnSnapshot(
        turn_id=snapshot.turn_id,
        scope_id=scope_id,
        policy_revision=policy_revision,
        as_of=as_of,
        task_id=str(regret_cfg["task_id"]),
        task_class=snapshot.task_class,
        model_family=str(regret_cfg.get("model_family", "small-fast")),
        budget_tokens=int(regret_cfg.get("budget_tokens", snapshot.budget_tokens)),
        grader_id=str(regret_cfg.get("grader_id", "deterministic-kafka-v1")),
        visible_pipelines=visible_pipelines,
        selections=selections,
    )
    later_sol = LaterSolution.model_validate(regret_cfg["later_solution"])
    regret_seeds = tuple(regret_cfg.get("seeds") or (seed, seed + 1, seed + 2))
    regret_res = missed(turn_snap, later_sol, _offline_case_runner, seed=regret_seeds)

    # 5. 11 / Knowledge portability (one recommendation + one abstention)
    port_cfg = case["portability"]
    claim = ClaimSpec.model_validate(port_cfg["claim"])
    catalog = RenderingCatalog(
        [RenderingVariant.model_validate(v) for v in port_cfg["variants"]]
    )
    trials = tuple(Outcome.model_validate(t) for t in port_cfg["trials"])
    rec_res = choose(
        claim,
        model_family=str(port_cfg["recommend_model_family"]),
        task_class=snapshot.task_class,
        budget=int(port_cfg["recommend_budget"]),
        catalog=catalog,
        trials=trials,
        scope=snapshot.insight_scope(),
        quality_floor=float(port_cfg.get("quality_floor", 0.75)),
        min_samples=int(port_cfg.get("min_samples", 2)),
    )
    abst_res = choose(
        claim,
        model_family=str(port_cfg["abstain_model_family"]),
        task_class=snapshot.task_class,
        budget=int(port_cfg["abstain_budget"]),
        catalog=catalog,
        trials=trials,
        scope=snapshot.insight_scope(),
        quality_floor=float(port_cfg.get("quality_floor", 0.75)),
        min_samples=int(port_cfg.get("min_samples", 2)),
    )

    # 6. 06 / Context debt
    debt_res = rank_issues(
        snapshot,
        reports=(consensus_res, coverage_res, ablation_res),
        as_of=as_of,
    )

    report = InsightsReport(
        mode=mode,
        seed=seed,
        scope_id=scope_id,
        policy_revision=policy_revision,
        as_of=as_of.isoformat(),
        consensus=consensus_res,
        coverage=coverage_res,
        ablation=ablation_res,
        regret=regret_res,
        portability_recommendation=rec_res,
        portability_abstention=abst_res,
        debt=debt_res,
    )
    recheck_access_before_export(
        scope=snapshot.insight_scope(),
        payload=report.to_dict(),
    )
    return report


def load_case_and_report(path: str | Path, *, seed: int | None = None) -> InsightsReport:
    """Load a JSON case file and produce a unified ``InsightsReport``."""
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    return run_report_from_case(raw, mode="report", seed_override=seed)
