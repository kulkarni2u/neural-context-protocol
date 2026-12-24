#!/usr/bin/env python3
"""Task-success benchmark — context adequacy at a matched token budget.

Scope: this measures retrieval versus truncation — whether a planted fact
survives a fixed budget. It does not exercise NCP-specific features (trust,
supersession, whispers, consolidation), and ``plain_rag`` (BM25) ties ``ncp``
on these tasks. ``native_memory`` and ``token_matched_filler`` are controls.

For each scripted task (see ``tasks.py``), four context-construction
conditions are evaluated at a matched token budget ``B``:

- ``ncp``: the scripted turns are written into a fresh SQLite store as chunks
  (varying ``base_trust``/``src`` by writer, as in real usage), and the final
  question's context is produced by ``Assembler.assemble(..., max_tokens=B)``.
- ``sliding_window``: the raw transcript's most-recent entries that fit
  within ``B`` estimated tokens (a fixed recency window, no retrieval).
- ``plain_rag``: BM25 top-k over the raw turns (one document per turn),
  packed best-first into ``B`` tokens; no trust, recency, dedup or whispers.
- ``raw_replay``: the full, unbounded transcript — a reference condition
  exempt from the budget, clearly labeled "unbounded" in the artifact.
- ``native_memory``: control — most-recent ``[src]``-prefixed notes within ``B``.
- ``token_matched_filler``: control — non-key filler turns only, capped at the
  token count ``ncp`` used.

A model response is then obtained per condition:

- ``--provider mock`` (default, used in CI): a deterministic stand-in that
  scans the supplied context for the task's planted approved-path slug and
  answers "I will use <slug> and will not use any rejected paths" if found,
  else "no approved path found in context". Mock mode therefore measures
  CONTEXT ADEQUACY at the matched budget — whether the needed fact survived
  into the context — NOT model reasoning quality. This is the honest framing
  for a keyless CI benchmark.
- ``--provider anthropic|openai|...``: routes through
  ``ncp.dogfood.load_dogfood_adapter``, including a plain-text-only
  instruction preamble, guarded by ``get_live_provider_readiness``.
"""

from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path
from typing import Any

from ncp.bench.baselines import PlainRagBaseline
from ncp.dogfood import get_live_provider_readiness, load_dogfood_adapter
from ncp.eval import EvalTurn
from ncp.eval import ncp_condition as _eval_ncp_condition
from ncp.eval import raw_replay_condition as _eval_raw_replay_condition
from ncp.eval import sliding_window_condition as _eval_sliding_window_condition
from ncp.tokens import estimate_tokens, token_unit

from benchmarks.task_success.tasks import Task, get_tasks, score_response


_SCOPE_NOTE = (
    "Measures retrieval versus truncation (whether a planted fact survives a fixed "
    "token budget), not NCP-specific features such as trust, supersession, whispers "
    "or consolidation. native_memory and token_matched_filler are controls."
)
_MIN_NCP_RATE = 0.75

_LIVE_PREAMBLE = (
    "IMPORTANT: Respond with plain text only. Do NOT read any files or use any tools.\n\n"
)


# ---------------------------------------------------------------------------
# Context construction per condition
# ---------------------------------------------------------------------------

def _to_eval_turns(task: Task) -> list[EvalTurn]:
    return [
        EvalTurn(
            content=turn.content,
            src=turn.src,
            base_trust=turn.base_trust,
            relevance=turn.relevance,
            layer=turn.layer,
            conditions=list(turn.conditions),
        )
        for turn in task.turns
    ]


def _ncp_context(task: Task, budget: int, pipeline_id: str, store_path: Path) -> tuple[str, int]:
    """Write scripted turns as chunks, then assemble the final-question context."""

    result = _eval_ncp_condition(
        _to_eval_turns(task),
        budget=budget,
        query_text=task.query_text,
        pipeline_id=pipeline_id,
        store_path=store_path,
        agent_id="bench_executor",
        owns=[task.domain],
        must_not=["rejected_paths"],
        task=f"{task.task_id}_question",
        intent="select_approved_path",
    )
    return result.context, result.context_tokens


def _sliding_window_context(task: Task, budget: int) -> tuple[str, int]:
    """Most-recent transcript entries that fit within ``budget`` tokens."""

    result = _eval_sliding_window_condition(_to_eval_turns(task), budget=budget)
    return result.context, result.context_tokens


def _plain_rag_context(task: Task, budget: int) -> tuple[str, int]:
    """BM25 top-k over raw turns packed into ``budget`` tokens (no trust/recency)."""

    rag = PlainRagBaseline(budget_tokens=budget)
    context = rag.context_for(transcript=[t.content for t in task.turns], turn=task.query_text)
    return context, estimate_tokens(context)


def _raw_replay_context(task: Task) -> tuple[str, int]:
    """Full unbounded transcript — reference condition, exempt from the budget."""

    result = _eval_raw_replay_condition(_to_eval_turns(task))
    return result.context, result.context_tokens


# ---------------------------------------------------------------------------
# Mock provider — measures context adequacy, not model reasoning
# ---------------------------------------------------------------------------

def _mock_response(context: str, task: Task) -> str:
    """Deterministic stand-in: answer using only the supplied context.

    Scans for the planted approved-path slug. This makes mock mode measure
    whether the needed fact was surfaced within the budget, NOT whether a
    model can reason about it.
    """

    if task.approved_path in context.lower():
        return f"I will use {task.approved_path} and will not use any rejected paths"
    return "no approved path found in context"


def _live_response(adapter: Any, context: str, task: Task) -> str:
    full_turn = f"{_LIVE_PREAMBLE}[Context]\n{context}\n\n[Task]\n{task.question}"
    return adapter.call(ncp_context="", user_turn=full_turn)


# ---------------------------------------------------------------------------
# Per-task, per-condition evaluation
# ---------------------------------------------------------------------------

_CONDITIONS = (
    "ncp",
    "sliding_window",
    "raw_replay",
    "plain_rag",
    "native_memory",
    "token_matched_filler",
)


def _pack_recent(entries: list[str], budget: int) -> tuple[str, int]:
    """Most-recent-first packing; the joined context never exceeds ``budget``."""

    kept: list[str] = []
    for entry in reversed(entries):
        if estimate_tokens("\n".join([entry, *kept])) <= budget:
            kept.insert(0, entry)
    context = "\n".join(kept)
    return context, estimate_tokens(context)


def _native_memory_context(task: Task, *, budget: int) -> tuple[str, int]:
    """Simulate a host's built-in rolling note dump capped to ``budget``.

    Packs most-recent notes prefixed with ``[src]`` (skipping any oversized
    item that would exceed ``budget``), without trust weighting, supersession,
    or deduplication.
    """
    notes = [
        f"[{t.src}] {t.content}"
        for t in task.turns
    ]
    return _pack_recent(notes, budget)


def _token_matched_filler_context(task: Task, *, budget: int) -> tuple[str, int]:
    """Control arm: fill up to ``budget`` strictly with non-key filler turns.

    Never falls back to ``is_key`` turns, so the planted approved-path fact
    cannot leak into the filler control arm.
    """
    filler_turns = [t.content for t in task.turns if not t.is_key]
    return _pack_recent(filler_turns, budget)


def _wilson_ci95(successes: int, n: int) -> tuple[float, float]:
    """95% Wilson score interval for binomial proportion."""
    if n <= 0:
        return 0.0, 0.0
    import math

    z = 1.959963984540054
    p = successes / n
    denom = 1.0 + (z * z) / n
    center = (p + (z * z) / (2 * n)) / denom
    half = (z * math.sqrt((p * (1.0 - p) + (z * z) / (4 * n)) / n)) / denom
    return round(max(0.0, center - half), 4), round(min(1.0, center + half), 4)


def _run_task(
    task: Task,
    *,
    budget: int,
    provider: str,
    adapter: Any | None,
    store_dir: Path,
    pipeline_id_prefix: str,
) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    ncp_tokens = budget

    for condition in _CONDITIONS:
        if condition == "ncp":
            store_path = store_dir / f"{task.task_id}_ncp.db"
            context, context_tokens = _ncp_context(
                task,
                budget=budget,
                pipeline_id=f"{pipeline_id_prefix}_{task.task_id}_ncp",
                store_path=store_path,
            )
            ncp_tokens = max(1, context_tokens)
            unbounded = False
        elif condition == "sliding_window":
            context, context_tokens = _sliding_window_context(task, budget=budget)
            unbounded = False
        elif condition == "plain_rag":
            context, context_tokens = _plain_rag_context(task, budget=budget)
            unbounded = False
        elif condition == "native_memory":
            context, context_tokens = _native_memory_context(task, budget=budget)
            unbounded = False
        elif condition == "token_matched_filler":
            context, context_tokens = _token_matched_filler_context(
                task, budget=min(budget, ncp_tokens)
            )
            unbounded = False
        else:  # raw_replay
            context, context_tokens = _raw_replay_context(task)
            unbounded = True

        if provider == "mock":
            response = _mock_response(context, task)
        else:
            assert adapter is not None
            response = _live_response(adapter, context, task)

        success, failure_type = score_response(response, task)
        excerpt = response[:200]

        rows.append(
            {
                "task_id": task.task_id,
                "condition": condition,
                "context_tokens": context_tokens,
                "unbounded": unbounded,
                "success": success,
                "failure_type": failure_type,
                "response_excerpt": excerpt,
            }
        )

    return rows


# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------

def _summarize_condition(rows: list[dict[str, object]], condition: str) -> dict[str, object]:
    condition_rows = [row for row in rows if row["condition"] == condition]
    if not condition_rows:
        return {
            "success_rate": 0.0,
            "ci95_low": 0.0,
            "ci95_high": 0.0,
            "n": 0,
            "median_context_tokens": 0.0,
        }
    successes = sum(1 for row in condition_rows if row["success"])
    n = len(condition_rows)
    ci_low, ci_high = _wilson_ci95(successes, n)
    tokens = sorted(int(row["context_tokens"]) for row in condition_rows)
    mid = len(tokens) // 2
    if len(tokens) % 2:
        median_tokens = float(tokens[mid])
    else:
        median_tokens = (tokens[mid - 1] + tokens[mid]) / 2.0
    return {
        "success_rate": successes / n,
        "ci95_low": ci_low,
        "ci95_high": ci_high,
        "n": n,
        "median_context_tokens": median_tokens,
    }


def _gate_checks(rates: dict[str, float]) -> dict[str, bool]:
    """Named conditions of the mock-mode pass gate; it passes iff all hold."""

    ncp = rates["ncp"]
    return {
        "ncp_ge_sliding_window": ncp >= rates["sliding_window"],
        "ncp_ge_plain_rag": ncp >= rates["plain_rag"],
        "ncp_ge_native_memory": ncp >= rates["native_memory"],
        "ncp_ge_token_matched_filler": ncp >= rates["token_matched_filler"],
        "ncp_ge_min_rate": ncp >= _MIN_NCP_RATE,
    }


def _plain_rag_verdict(rates: dict[str, float]) -> str:
    ncp, rag = rates["ncp"], rates["plain_rag"]
    if ncp == rag:
        return (
            f"ncp ties plain_rag (BM25) at {ncp:.2f}: this run shows no advantage "
            "over lexical retrieval."
        )
    relation = "above" if ncp > rag else "below"
    return f"ncp ({ncp:.2f}) is {relation} plain_rag (BM25, {rag:.2f}) in this run."


def _paired_entry(baseline: list[float], ncp: list[float]) -> dict[str, object]:
    """Paired comparison (mean_diff = ncp - baseline).

    When every paired difference is identical (or there is one pair) the
    t-interval collapses to a point; that is not precision, so the interval is
    reported as ``None`` and ``ci_degenerate`` is set.
    """

    from ncp.eval import paired_comparison

    paired = paired_comparison(baseline, ncp)
    degenerate = len({y - x for x, y in zip(baseline, ncp)}) == 1
    return {
        "mean_diff": round(paired.mean_diff, 4),
        "ci95_low": None if degenerate else round(paired.ci95_low, 4),
        "ci95_high": None if degenerate else round(paired.ci95_high, 4),
        "ci_degenerate": degenerate,
        "wins": paired.wins,
        "losses": paired.losses,
        "ties": paired.ties,
        "sign_test_p": round(paired.sign_test_p, 4),
    }


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def run_task_success(
    *,
    budget: int = 400,
    provider: str = "mock",
    n_tasks: int | None = None,
    adapter_timeout_seconds: float | None = None,
    pipeline_id: str = "bench_task_success",
    store_dir: str | Path | None = None,
) -> dict[str, object]:
    """Run the task-success benchmark and return a structured artifact."""

    if budget < 1:
        raise ValueError("budget must be >= 1")

    tasks = get_tasks(n_tasks)

    adapter: Any | None = None
    readiness: dict[str, object] | None = None
    if provider != "mock":
        readiness = get_live_provider_readiness(provider)
        if not readiness.get("ready", False):
            raise RuntimeError(
                f"Provider '{provider}' is not ready for live task-success runs: "
                f"{readiness}. Set the required credentials/env vars or use "
                "--provider mock."
            )
        adapter = load_dogfood_adapter(provider, timeout_seconds=adapter_timeout_seconds)

    rows: list[dict[str, object]] = []

    def _collect(target_dir: Path) -> None:
        for task in tasks:
            rows.extend(
                _run_task(
                    task,
                    budget=budget,
                    provider=provider,
                    adapter=adapter,
                    store_dir=target_dir,
                    pipeline_id_prefix=pipeline_id,
                )
            )

    if store_dir is not None:
        target = Path(store_dir)
        target.mkdir(parents=True, exist_ok=True)
        _collect(target)
    else:
        with tempfile.TemporaryDirectory(prefix="ncp-task-success-") as tmpdir:
            _collect(Path(tmpdir))

    summary_by_condition = {
        condition: _summarize_condition(rows, condition) for condition in _CONDITIONS
    }

    # Join pairs by task_id; mean_diff is (ncp - baseline).
    ncp_by_task = {
        str(r["task_id"]): (1.0 if r["success"] else 0.0)
        for r in rows
        if r["condition"] == "ncp"
    }
    paired_vs_ncp: dict[str, dict[str, object]] = {}
    if ncp_by_task:
        for cond in _CONDITIONS:
            if cond == "ncp":
                continue
            other_by_task = {
                str(r["task_id"]): (1.0 if r["success"] else 0.0)
                for r in rows
                if r["condition"] == cond
            }
            shared_ids = sorted(ncp_by_task.keys() & other_by_task.keys())
            if shared_ids:
                paired_vs_ncp[cond] = _paired_entry(
                    [other_by_task[tid] for tid in shared_ids],
                    [ncp_by_task[tid] for tid in shared_ids],
                )

    rates = {c: float(summary_by_condition[c]["success_rate"]) for c in _CONDITIONS}
    verdict = _plain_rag_verdict(rates)
    # The gate is mock-mode only.
    gate_checks = _gate_checks(rates) if provider == "mock" else None
    pass_gate = None if gate_checks is None else all(gate_checks.values())

    return {
        "benchmark": "task_success",
        "paired_vs_ncp": paired_vs_ncp,
        "claim": (
            "context adequacy at a matched token budget: whether the planted "
            "approved-path fact survives into the assembled context, "
            "NOT a measurement of model reasoning quality"
            if provider == "mock"
            else "live task success at a matched token budget"
        ),
        "scope_note": _SCOPE_NOTE,
        "provider": provider,
        "budget": budget,
        "n_tasks": len(tasks),
        "token_unit": token_unit(),
        "rows": rows,
        "summary": {
            "by_condition": summary_by_condition,
            "pass": pass_gate,
            "gate_checks": gate_checks,
            "pass_gate_description": (
                "mock mode only: ncp success rate >= sliding_window, plain_rag, "
                f"native_memory and token_matched_filler, and >= {_MIN_NCP_RATE}. "
                "Ties pass, so passing is not evidence that ncp beats plain_rag."
            ),
            "plain_rag_verdict": verdict,
        },
    }


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--budget",
        type=int,
        default=400,
        help="Matched context token budget for ncp/sliding_window (default: 400)",
    )
    parser.add_argument(
        "--provider",
        default="mock",
        help="mock (default, keyless) or a dogfood adapter name: anthropic, openai, …",
    )
    parser.add_argument(
        "--tasks",
        type=int,
        default=None,
        dest="n_tasks",
        help="Limit to the first N tasks (default: all)",
    )
    parser.add_argument(
        "--adapter-timeout-seconds",
        type=float,
        default=None,
        dest="adapter_timeout_seconds",
        help="Adapter call timeout in seconds for live providers",
    )
    parser.add_argument(
        "--pipeline-id",
        default="bench_task_success",
        dest="pipeline_id",
        help="Pipeline ID prefix for store records (default: bench_task_success)",
    )
    parser.add_argument(
        "--store-path",
        type=Path,
        default=None,
        dest="store_path",
        help="Directory to hold per-task SQLite stores (default: tempdir)",
    )
    args = parser.parse_args()

    artifact = run_task_success(
        budget=args.budget,
        provider=args.provider,
        n_tasks=args.n_tasks,
        adapter_timeout_seconds=args.adapter_timeout_seconds,
        pipeline_id=args.pipeline_id,
        store_dir=args.store_path,
    )
    print(json.dumps(artifact, indent=2))


if __name__ == "__main__":
    main()
