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
from fractions import Fraction
from typing import Any

from ncp.intelligence.records import OutcomeRecord, Record, RetrievalRecord

ARMS = ("fixed", "candidate")


@dataclass(frozen=True, slots=True)
class Limits:
    """What the owner agreed to before the experiment. Without it a comparison is only exploratory.

    There is no default for any of them. ``min_saving`` and ``max_success_drop``
    are shares (0.1 is 10 %). ``max_p95_ms`` is a ceiling in milliseconds for the
    candidate's 95th percentile of ``elapsed_ms``. A value equal to its limit
    is within it.
    """

    min_saving: float
    max_success_drop: float
    max_p95_ms: float

    def __post_init__(self) -> None:
        for name in ("min_saving", "max_success_drop", "max_p95_ms"):
            if not math.isfinite(getattr(self, name)):
                raise ValueError(f"{name} must be a finite number")
        if self.max_p95_ms <= 0:
            raise ValueError("max_p95_ms must be above 0")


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

    A case is a ``case_id`` within one task: two arms are a pair only if
    workspace, project, pipeline and task are the same too. Their runs may, and
    normally do, have different ids. All attempts of an arm at a case count, failed ones too, and the arm solved
    it if one of them succeeded. The cache state is that in which a run began.
    Runs that began in different states are compared as "mixed", only if there is
    no partner in the same one, and never meet a limit. A case that one arm ran more often than
    the other is no pair: its runs, like those without any partner, are counted
    in ``unpaired_runs``, and as long as there is one, no limit is met.
    """
    retrievals, outcomes = _split(records)
    runs: dict[tuple[tuple[str, str, str], tuple[str, ...], str, str], list[OutcomeRecord]] = defaultdict(list)
    for outcome in outcomes:
        told = outcome.payload
        if told.evaluation is not None and told.evaluation.split == "holdout" and told.variant in ARMS:
            group = (told.task_class, told.provider or "unknown", told.model or "unknown")
            case: tuple[str, ...] = (outcome.workspace_id, outcome.project_id, outcome.pipeline_id, outcome.task_id,
                                     told.evaluation.case_id)
            runs[group, case, told.variant, outcome.run_id].append(outcome)
    # Of a case: cache state -> arm -> the runs.
    cases: dict[tuple[tuple[str, str, str], tuple[str, ...]], dict[str, dict[str, list[list[OutcomeRecord]]]]] = defaultdict(
        lambda: defaultdict(lambda: defaultdict(list)))
    for (group, case, arm, _), attempts in sorted(runs.items(), key=lambda run: run[0]):
        cases[group, case][_in_order(attempts)[0].payload.cache_state][arm].append(attempts)
    groups: dict[tuple[str, str, str, str], list[dict[str, list[OutcomeRecord]]]] = defaultdict(list)
    unpaired: dict[tuple[str, str, str], int] = defaultdict(int)
    for (group, _), states in cases.items():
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
            unpaired[group] += sum(len(its_runs) for its_runs in alone.values())
        for state, arms in found:
            if len(arms["fixed"]) != len(arms["candidate"]):
                unpaired[group] += len(arms["fixed"]) + len(arms["candidate"])
                continue
            groups[(*group, state)].append({arm: [a for run in arms[arm] for a in run] for arm in ARMS})
    for lonely in unpaired:
        if unpaired[lonely] and not any(found_group[:3] == lonely for found_group in groups):
            groups[(*lonely, "unknown")] = []
    return [
        {"task_class": task_class, "provider": provider, "model": model, "cache_state": cache_state,
         **_group(pairs, retrievals, unpaired[task_class, provider, model], min_pairs, limits,
                  comparable=cache_state != "mixed")}
        for (task_class, provider, model, cache_state), pairs in sorted(groups.items())]


def _in_order(attempts: Sequence[OutcomeRecord]) -> list[OutcomeRecord]:
    return sorted(attempts, key=lambda a: (a.occurred_at.rstrip("Z"), a.record_id))


def _group(
    pairs: Sequence[dict[str, list[OutcomeRecord]]], retrievals: dict[tuple[str, ...], RetrievalRecord],
    unpaired_runs: int, min_pairs: int, limits: Limits | None, *, comparable: bool,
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
    result["verdict"] = _verdict(result, min_pairs, limits) if comparable or limits is None else "insufficient_evidence"
    return result


def _first(pair: dict[str, list[OutcomeRecord]]) -> str | None:
    """The arm that ran first, None if the records contradict each other about it."""
    order = {arm: {a.payload.evaluation.order for a in pair[arm] if a.payload.evaluation is not None} for arm in ARMS}
    fixed, candidate = min(order["fixed"]), min(order["candidate"])
    return None if fixed == candidate else "fixed" if fixed < candidate else "candidate"


def _arm(cases: Sequence[Sequence[OutcomeRecord]], retrievals: dict[tuple[str, ...], RetrievalRecord]) -> dict[str, Any]:
    attempts = [attempt for case in cases for attempt in case]
    found = [retrievals.get(_name(a, retrieval_id)) for a in attempts for retrieval_id in a.payload.retrieval_ids]
    # No attempt takes 0 ms: that is a sender without a clock. A percentile of the others would be a guess.
    untimed = sum(a.payload.elapsed_ms == 0 for a in attempts)
    elapsed = [] if untimed else sorted(sum(a.payload.elapsed_ms for a in case) for case in cases)
    solved = sum(_solved(case) for case in cases)
    return {
        "attempts": len(attempts), "solved": solved,
        "success_rate": round(solved / len(cases), 4) if cases else None,
        "retries": sum(a.payload.retries for a in attempts), "corrections": sum(a.payload.corrections for a in attempts),
        "elapsed_ms_p50": _nearest_rank(elapsed, 0.5), "elapsed_ms_p95": _nearest_rank(elapsed, 0.95),
        "missing_latency": untimed,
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
    measured, fixed, candidate = group["measured"], group["fixed"], group["candidate"]
    if group["pairs"] < min_pairs or measured["pairs"] < group["pairs"] or not measured["fixed_tokens_per_success"]:
        return "insufficient_evidence"
    if group["unpaired_runs"] or any(
            len(arm["policy_versions"]) != 1 or arm["missing_evidence"] or arm["missing_latency"]
            for arm in (fixed, candidate)):
        return "insufficient_evidence"
    if not candidate["solved"]:
        return "misses_limits"  # It has no price, and so no saving.
    # Exact: what is shown is rounded, and a rounded number could pass a limit that the real one misses.
    price = {arm: Fraction(measured[f"{arm}_tokens"], group[arm]["solved"]) for arm in ARMS}
    met = (
        1 - price["candidate"] / price["fixed"] >= _exact(limits.min_saving)
        and Fraction(fixed["solved"] - candidate["solved"], group["pairs"]) <= _exact(limits.max_success_drop)
        and candidate["elapsed_ms_p95"] <= limits.max_p95_ms)
    return "meets_limits" if met else "misses_limits"


def _exact(limit: float) -> Fraction:
    """The number as it was written: 0.1 is a tenth, not the nearest binary fraction."""
    return Fraction(str(limit))
