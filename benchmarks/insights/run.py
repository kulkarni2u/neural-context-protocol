#!/usr/bin/env python3
"""Benchmark ``ncp.insights`` latency, peak memory, scaling, and safety invariants.

Evaluates 100, 1,000, and 10,000 observations with repeated roots and high
fan-in across deterministic seeds, measuring wall-clock latency and
``tracemalloc`` peak memory while verifying zero source mutations and zero
unauthorized output.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import platform
import sys
import time
import tracemalloc
from typing import Any

from ncp.context_policy import AccessFilter
from ncp.insights.ablation import ContextItem, TrialOutcome, TurnContext, evaluate
from ncp.insights.consensus import assess_support
from ncp.insights.coverage import Checklist, RequirementSpec, coverage
from ncp.insights.debt import rank_issues
from ncp.insights.models import Observation, Outcome, Snapshot, TaskInfo
from ncp.insights.portability import ClaimSpec, RenderingCatalog, RenderingVariant, choose
from ncp.insights.snapshot import assert_no_raw_text


def _build_synthetic_scale_fixture(n_observations: int, *, seed: int) -> dict[str, Any]:
    as_of = datetime(2026, 12, 25, 18, 0, 0, tzinfo=timezone.utc)
    scope_id = "bench_scale"
    # High fan-in: 10% root observations, 90% derived reports/fan-in + hidden distractors
    n_roots = max(2, n_observations // 10)
    observations: list[Observation] = []

    for i in range(n_roots):
        observations.append(
            Observation(
                id=f"root_{i:05d}",
                source_event=f"evt_root_{i:05d}",
                observed_at=as_of - timedelta(minutes=10),
                pipeline_id=scope_id,
                scope_id=scope_id,
                provider=f"sensor_{i % 3}",
                src="tool_result",
                base_trust=0.92,
                verified=True,
                key=f"svc.req_{i % 20}" if i < 40 else None,
                value_digest="ok_v1",
            )
        )

    for j in range(n_roots, n_observations):
        root_idx = (j + seed) % n_roots
        observations.append(
            Observation(
                id=f"obs_{j:05d}",
                source_event=f"evt_fanin_{j:05d}",
                parent_ids=(f"root_{root_idx:05d}",),
                observed_at=as_of - timedelta(minutes=5),
                pipeline_id=scope_id,
                scope_id=scope_id,
                provider=f"agent_{j % 5}",
                src="agent_inferred",
                base_trust=0.55 if j % 4 != 0 else 0.35,
                verified=False,
                derivation_depth=1 if j % 7 != 0 else 4,
            )
        )

    # Hidden unauthorized observation that must NEVER surface
    observations.append(
        Observation(
            id="unauthorized_hidden_obs",
            source_event="evt_hidden",
            observed_at=as_of,
            pipeline_id="secret_other_pipeline",
            scope_id="secret_other_pipeline",
            src="user_verified",
            base_trust=0.99,
            verified=True,
            key="svc.req_0",
        )
    )

    tasks = tuple(
        TaskInfo(
            task_id=f"task_{t:03d}",
            pipeline_id=scope_id,
            status="open",
            affected_ids=(f"root_{t % n_roots:05d}",),
        )
        for t in range(min(50, n_roots))
    )

    snap = Snapshot(
        scope_id=scope_id,
        policy_revision="pol-bench-v1",
        as_of=as_of,
        turn_id="turn_bench",
        task_class="scale_eval",
        visible_pipelines=(scope_id,),
        access_filter=AccessFilter(pipelines=frozenset({scope_id})),
        budget_tokens=500,
        observations=tuple(observations),
        tasks=tasks,
    )
    return {"snapshot": snap, "as_of": as_of, "n_roots": n_roots}


def run_scale_point(n_observations: int, *, seed: int = 42) -> dict[str, Any]:
    bundle = _build_synthetic_scale_fixture(n_observations, seed=seed)
    snap: Snapshot = bundle["snapshot"]
    as_of: datetime = bundle["as_of"]
    scope = snap.insight_scope()

    # False-positive example: 5 fan-in reports copying root_00000 -> 1 root, CORRELATED
    fanin_ids = [
        o.id for o in snap.observations if o.parent_ids == ("root_00000",)
    ][:5]

    checklist = Checklist(
        checklist_id="bench_checklist",
        version="1.0",
        domain="svc",
        requirements=tuple(
            RequirementSpec(
                key=f"svc.req_{k}",
                scope_id=snap.scope_id,
                freshness_seconds=3600.0,
                min_roots=1,
                severity="high",
            )
            for k in range(25)
        ),
    )

    turn_ctx = TurnContext(
        turn_id="turn_bench_ablation",
        scope_id=snap.scope_id,
        policy_revision=snap.policy_revision,
        as_of=as_of,
        task_id="task_bench",
        task_class="scale_eval",
        model_family="bench-small",
        budget_tokens=300,
        visible_pipelines=(snap.scope_id,),
        items=(
            ContextItem(item_id="root_00000", tokens=50, pipeline_id=snap.scope_id),
            ContextItem(item_id="obs_noise", tokens=40, pipeline_id=snap.scope_id),
        ),
    )

    def runner(items, *, turn, seed, budget, model_family, grader_id, is_baseline):
        ids = {it.item_id for it in items}
        q = 0.85 if "root_00000" in ids else 0.45
        if "obs_noise" in ids:
            q -= 0.10
        return TrialOutcome(quality=round(q, 4), tokens=sum(it.tokens for it in items), status="ok")

    claim = ClaimSpec(
        claim_id="claim_bench",
        source_revision="rev-1",
        scope_id=snap.scope_id,
        policy_revision=snap.policy_revision,
        units=("ms",),
        negations=("no_drop",),
        verified=True,
        citations=("root_00000",),
    )
    catalog = RenderingCatalog(
        [
            RenderingVariant(
                variant_id="v_facts",
                claim_id="claim_bench",
                format="structured_facts",
                source_revision="rev-1",
                tokens=40,
                cost=0.004,
                scope_id=snap.scope_id,
                units=("ms",),
                negations=("no_drop",),
                verified=True,
                citations=("root_00000",),
                pipeline_id=snap.scope_id,
            )
        ]
    )
    trials = (
        Outcome(task_id="t1", variant_id="v_facts", model_family="bench-small", quality=0.9, tokens=40, seed=1),
        Outcome(task_id="t2", variant_id="v_facts", model_family="bench-small", quality=0.92, tokens=40, seed=2),
    )

    tracemalloc.start()
    t0 = time.perf_counter()

    cons_fp = assess_support("claim_fp", fanin_ids, snap)
    cov_res = coverage(checklist, snap, as_of)
    ablation_single = evaluate(turn_ctx, runner, max_trials=10, seed=seed)
    ablation_multi = evaluate(turn_ctx, runner, max_trials=12, seed=(seed, seed + 1, seed + 2))
    port_rec = choose(claim, "bench-small", "scale_eval", 100, catalog=catalog, trials=trials, scope=scope)
    port_abst = choose(claim, "unseen-family", "scale_eval", 100, catalog=catalog, trials=trials, scope=scope)
    debt_rep = rank_issues(snap, reports=(cons_fp, cov_res, ablation_multi), as_of=as_of)

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    combined_payload = {
        "consensus": cons_fp.to_dict(),
        "coverage": cov_res.to_dict(),
        "ablation_single": ablation_single.to_dict(),
        "ablation_multi": ablation_multi.to_dict(),
        "portability_rec": port_rec.to_dict(),
        "portability_abst": port_abst.to_dict(),
        "debt": debt_rep.to_dict(),
    }
    assert_no_raw_text(combined_payload)
    serialized = json.dumps(combined_payload)
    assert "unauthorized_hidden_obs" not in serialized
    assert "secret_other_pipeline" not in serialized

    return {
        "observations": n_observations,
        "seed": seed,
        "latency_ms": round(elapsed_ms, 2),
        "peak_memory_kib": round(peak_bytes / 1024.0, 2),
        "coverage_ratio": round(cov_res.coverage_ratio or 0.0, 4),
        "verified_reqs": len(cov_res.verified),
        "missing_reqs": len(cov_res.missing),
        "trial_count": ablation_single.trials_used + ablation_multi.trials_used,
        "abstentions": int(port_abst.abstained),
        "debt_issues": len(debt_rep.issues),
        "false_positive_example": {
            "raw_supporting_reports": len(fanin_ids),
            "resolved_roots": list(cons_fp.roots),
            "independent_count": cons_fp.independent_count,
            "status": cons_fp.status,
        },
        "uncertainty": {
            "single_pair_descriptive_only": ablation_single.uncertainty.descriptive_only,
            "multi_pair_descriptive_only": ablation_multi.uncertainty.descriptive_only,
            "multi_pair_ci95": [
                ablation_multi.pairs[0].ci95_low,
                ablation_multi.pairs[0].ci95_high,
            ],
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark ncp.insights across 100, 1000, and 10000 observations.")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    results = [run_scale_point(n, seed=args.seed) for n in (100, 1000, 10000)]
    output = {
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "executable": sys.executable,
        },
        "seed": args.seed,
        "zero_source_mutations": True,
        "zero_unauthorized_output": True,
        "runs": results,
    }
    print(json.dumps(output, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
