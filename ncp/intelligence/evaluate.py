"""What the records say: how much optional material went unused, and whether the candidate saves anything.

``unused`` looks at ordinary work, ``compare`` at paired experiments. Both only
read. Measured and estimated tokens are never added up, what is unknown is
counted as unknown, and a number that cannot be computed is None.
"""

from __future__ import annotations

import math
import statistics
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any

from ncp.intelligence.records import OutcomeRecord, Record, RetrievalRecord

ARMS = ("fixed", "candidate")


@dataclass(frozen=True, slots=True)
class Limits:
    """What the owner agreed to before the experiment. Without it a comparison is only exploratory."""

    min_saving: float
    max_success_drop: float


def _split(records: Iterable[Record]) -> tuple[dict[tuple[str, ...], RetrievalRecord], list[OutcomeRecord]]:
    retrievals: dict[tuple[str, ...], RetrievalRecord] = {}
    outcomes: list[OutcomeRecord] = []
    for record in records:
        if isinstance(record, RetrievalRecord):
            retrievals[_name(record, record.record_id)] = record
        else:
            outcomes.append(record)
    return retrievals, outcomes


def _name(record: Record, retrieval_id: str) -> tuple[str, ...]:
    return (record.workspace_id, record.project_id, record.pipeline_id, record.task_id, record.run_id, retrieval_id)


def unused(records: Iterable[Record], *, min_samples: int = 30) -> list[dict[str, Any]]:
    """For each task class: how much of the optional material was used. Without contexts of the candidate."""
    retrievals, outcomes = _split(records)
    classes: dict[str, list[OutcomeRecord]] = defaultdict(list)
    for outcome in outcomes:
        if outcome.payload.evaluation is None and outcome.payload.variant != "candidate":
            classes[outcome.payload.task_class].append(outcome)
    rows = []
    for task_class, attempts in sorted(classes.items()):
        shown = used = known = without_context = 0
        for attempt in attempts:
            told = attempt.payload
            found = [retrievals.get(_name(attempt, retrieval_id)) for retrieval_id in told.retrieval_ids]
            if not found or None in found:
                without_context += 1
            elif told.used_ids is not None:
                known += 1
                needed = {*told.used_ids, *(told.verified_ids or ())}
                for item in (item for r in found if r is not None for item in r.payload.items if not item.required):
                    shown += item.estimated_tokens
                    used += item.estimated_tokens if item.item_id in needed else 0
        rows.append({
            "task_class": task_class, "attempts": len(attempts), "use_known": known,
            "use_unknown": len(attempts) - known - without_context, "without_context": without_context,
            "optional_tokens_estimated": shown, "used_tokens_estimated": used,
            "unused_share": None if known < min_samples or not shown else round(1 - used / shown, 4),
        })
    return rows


def compare(
    records: Iterable[Record], *, min_pairs: int = 30, limits: Limits | None = None
) -> list[dict[str, Any]]:
    """Fixed against candidate on the same held-out cases, for each task class, provider, model and cache state.

    All attempts of an arm at a case count, failed ones too, and the arm solved
    it if one of them succeeded. The cache state is that in which a run began.
    Runs that began in different states are compared as "mixed", and only if
    there is no partner in the same one. A case that one arm ran more often than
    the other is no pair: its runs, like those without any partner, are counted
    in ``unpaired_runs``, and as long as there is one, no limit is met.
    """
    retrievals, outcomes = _split(records)
    runs: dict[tuple[str, ...], list[OutcomeRecord]] = defaultdict(list)
    for outcome in outcomes:
        told = outcome.payload
        if told.evaluation is not None and told.evaluation.split == "holdout" and told.variant in ARMS:
            runs[(told.task_class, told.provider or "unknown", told.model or "unknown", told.evaluation.case_id,
                  told.variant, outcome.pipeline_id, outcome.task_id, outcome.run_id)].append(outcome)
    # Of a case: cache state -> arm -> the runs.
    cases: dict[tuple[str, ...], dict[str, dict[str, list[list[OutcomeRecord]]]]] = defaultdict(
        lambda: defaultdict(lambda: defaultdict(list)))
    for key, attempts in sorted(runs.items()):
        cases[key[:4]][_in_order(attempts)[0].payload.cache_state][key[4]].append(attempts)
    groups: dict[tuple[str, ...], list[dict[str, list[OutcomeRecord]]]] = defaultdict(list)
    unpaired: dict[tuple[str, ...], int] = defaultdict(int)
    for (*name, _), states in cases.items():
        alone: dict[str, list[list[OutcomeRecord]]] = defaultdict(list)
        found = []
        for state, arms in states.items():
            if len(arms) == len(ARMS):
                found.append((state, arms))
            else:
                for arm, its_runs in arms.items():
                    alone[arm] += its_runs
        if len(alone) == len(ARMS):
            found.append(("mixed", alone))
        else:
            unpaired[tuple(name)] += sum(len(its_runs) for its_runs in alone.values())
        for state, arms in found:
            if len(arms["fixed"]) != len(arms["candidate"]):
                unpaired[tuple(name)] += len(arms["fixed"]) + len(arms["candidate"])
                continue
            groups[(*name, state)].append({arm: [a for run in arms[arm] for a in run] for arm in ARMS})
    for lonely in unpaired:
        if unpaired[lonely] and not any(group[:3] == lonely for group in groups):
            groups[(*lonely, "unknown")] = []
    return [
        {"task_class": task_class, "provider": provider, "model": model, "cache_state": cache_state,
         **_group(pairs, retrievals, unpaired[task_class, provider, model], min_pairs, limits)}
        for (task_class, provider, model, cache_state), pairs in sorted(groups.items())]


def _in_order(attempts: Sequence[OutcomeRecord]) -> list[OutcomeRecord]:
    return sorted(attempts, key=lambda a: (a.occurred_at.rstrip("Z"), a.record_id))


def _group(
    pairs: Sequence[dict[str, list[OutcomeRecord]]], retrievals: dict[tuple[str, ...], RetrievalRecord],
    unpaired_runs: int, min_pairs: int, limits: Limits | None,
) -> dict[str, Any]:
    arms = {arm: _arm([pair[arm] for pair in pairs], retrievals) for arm in ARMS}
    measured = _tokens(pairs, "measured")
    result: dict[str, Any] = {
        "pairs": len(pairs), "unpaired_runs": unpaired_runs, **arms,
        "candidate_first": sum(_first(pair) == "candidate" for pair in pairs),
        "fixed_first": sum(_first(pair) == "fixed" for pair in pairs),
        "measured": measured, "estimated": _tokens(pairs, "estimated"),
    }
    result["pairs_without_usage"] = len(pairs) - measured["pairs"] - result["estimated"]["pairs"]
    result["verdict"] = _verdict(result, min_pairs, limits)
    return result


def _first(pair: dict[str, list[OutcomeRecord]]) -> str | None:
    """The arm that ran first, None if the records contradict each other about it."""
    order = {arm: {a.payload.evaluation.order for a in pair[arm] if a.payload.evaluation is not None} for arm in ARMS}
    fixed, candidate = min(order["fixed"]), min(order["candidate"])
    return None if fixed == candidate else "fixed" if fixed < candidate else "candidate"


def _arm(cases: Sequence[Sequence[OutcomeRecord]], retrievals: dict[tuple[str, ...], RetrievalRecord]) -> dict[str, Any]:
    attempts = [attempt for case in cases for attempt in case]
    found = [retrievals.get(_name(a, retrieval_id)) for a in attempts for retrieval_id in a.payload.retrieval_ids]
    elapsed = sorted(sum(a.payload.elapsed_ms for a in case) for case in cases)
    solved = sum(_solved(case) for case in cases)
    return {
        "attempts": len(attempts), "solved": solved,
        "success_rate": round(solved / len(cases), 4) if cases else None,
        "retries": sum(a.payload.retries for a in attempts), "corrections": sum(a.payload.corrections for a in attempts),
        "elapsed_ms_p50": _nearest_rank(elapsed, 0.5), "elapsed_ms_p95": _nearest_rank(elapsed, 0.95),
        # Attempts of which nobody can say what they rested on.
        "missing_evidence": sum(
            not a.payload.retrieval_ids or a.payload.used_ids is None
            or any(_name(a, r) not in retrievals for r in a.payload.retrieval_ids) for a in attempts),
        # More than one: the policy changed on the way, and the arm is no longer one thing.
        "policy_versions": sorted({r.payload.policy_version for r in found if r is not None}),
    }


def _solved(case: Sequence[OutcomeRecord]) -> bool:
    return any(attempt.payload.result == "success" for attempt in case)


def _tokens(pairs: Sequence[dict[str, list[OutcomeRecord]]], source: str) -> dict[str, Any]:
    """Of the pairs whose every attempt has usage from ``source``. ``saving`` = 1 - candidate / fixed, per success."""
    usable = [pair for pair in pairs if all(a.payload.usage.mode == source for arm in ARMS for a in pair[arm])]
    per_case = {arm: [sum(_spent(a) for a in pair[arm]) for pair in usable] for arm in ARMS}
    solved = {arm: sum(_solved(pair[arm]) for pair in usable) for arm in ARMS}
    per_success = {arm: sum(per_case[arm]) / solved[arm] if solved[arm] else None for arm in ARMS}
    fixed, candidate = per_success["fixed"], per_success["candidate"]
    differences = [f - c for f, c in zip(per_case["fixed"], per_case["candidate"], strict=True)]
    return {
        "pairs": len(usable),
        **{f"{arm}_tokens": sum(per_case[arm]) if usable else None for arm in ARMS},
        **{f"{arm}_tokens_per_success": None if value is None else round(value, 1)
           for arm, value in per_success.items()},
        "saving": None if not fixed or candidate is None else round(1 - candidate / fixed, 4),
        "saved_per_pair_mean": round(statistics.fmean(differences), 1) if differences else None,
        "saved_per_pair_stdev": round(statistics.stdev(differences), 1) if len(differences) > 1 else None,
    }


def _spent(attempt: OutcomeRecord) -> int:
    usage = attempt.payload.usage
    return (usage.input_tokens or 0) + (usage.output_tokens or 0)


def _nearest_rank(ordered: Sequence[float], share: float) -> float | None:
    return ordered[max(0, math.ceil(share * len(ordered)) - 1)] if ordered else None


def _verdict(group: dict[str, Any], min_pairs: int, limits: Limits | None) -> str:
    """``meets_limits`` says nothing about activation, which is the owner's to decide."""
    if limits is None:
        return "exploratory"
    measured = group["measured"]
    if group["pairs"] < min_pairs or measured["pairs"] < group["pairs"] or not measured["fixed_tokens_per_success"]:
        return "insufficient_evidence"
    if group["unpaired_runs"] or any(len(group[arm]["policy_versions"]) != 1 or group[arm]["missing_evidence"] for arm in ARMS):
        return "insufficient_evidence"
    dropped = round(group["fixed"]["success_rate"] - group["candidate"]["success_rate"], 4)
    # A candidate that solved nothing has no price, and no saving either.
    met = measured["saving"] is not None and measured["saving"] >= limits.min_saving and dropped <= limits.max_success_drop
    return "meets_limits" if met else "misses_limits"
