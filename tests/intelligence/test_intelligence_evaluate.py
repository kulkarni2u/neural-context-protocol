"""What is concluded from the records, and what is not."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from ncp.intelligence import RecordError, parse_record
from ncp.intelligence.__main__ import main
from ncp.intelligence.evaluate import Limits, compare, unused
from ncp.intelligence.ledger import Caller, Ledger
from ncp.intelligence.records import Record

SCOPE = {"schema_version": 1, "workspace_id": "w1", "project_id": "demo", "pipeline_id": "p", "task_id": "t"}
# The times are made up, like everything here: no limit for production follows from them.
LIMITS = Limits(min_saving=0.1, max_success_drop=0.0, max_p95_ms=1000)


def _attempt(run: str, variant: str, *, case: str | None = None, order: int = 1, at: int = 0, tokens: int | None = 1000,
             mode: str = "measured", version: str = "v", retrieved: bool = True, **told: Any) -> list[Record]:
    usage: dict[str, Any] = {"mode": "unavailable"} if tokens is None else {
        "mode": mode, "estimate_method": "guess", "input_tokens": tokens - 100, "output_tokens": 100}
    envelope = {**SCOPE, "run_id": run, "occurred_at": f"2026-12-30T10:00:{at:02}Z"}
    items = [{"item_id": i, "revision": f"{i}@1", "required": i == "p", "reason": "retrieval", "estimated_tokens": n}
             for i, n in (("p", 50), ("a", 100), ("b", 300))]
    retrieval = {**envelope, "kind": "retrieval", "record_id": f"q-{run}", "payload": {
        "policy_version": version, "budget_tokens": 800, "estimate_method": "chars_div4", "items": items}}
    outcome = {**envelope, "kind": "outcome", "record_id": f"o-{run}", "payload": {
        "retrieval_ids": [f"q-{run}"], "task_class": "small", "variant": variant, "attempt_id": "a", "result": "success",
        "used_ids": ["p", "a"], "verified_ids": [], "retries": 0, "corrections": 0, "elapsed_ms": 10, "usage": usage,
        "provider": "x", "model": "m", "cache_state": "cold",
        "evaluation": None if case is None else {"case_id": case, "order": order}, **told}}
    return [parse_record(r) for r in ([retrieval] if retrieved else []) + [outcome]]


def _pairs(n: int = 30, *, fixed: dict[str, Any] | None = None, candidate: dict[str, Any] | None = None) -> list[Record]:
    records: list[Record] = []
    for i in range(n):
        first = i % 2  # in turns
        records += _attempt(f"f{i}", "fixed", case=f"c{i}", order=1 + first, **(fixed or {}))
        records += _attempt(f"c{i}", "candidate", case=f"c{i}", order=2 - first, **{"tokens": 800, **(candidate or {})})
    return records


def test_a_full_comparison() -> None:
    [group] = compare(_pairs(), limits=LIMITS)
    assert (group["pairs"], group["fixed_first"], group["candidate_first"]) == (30, 15, 15)
    assert group["measured"] == {
        "pairs": 30, "fixed_tokens": 30_000, "candidate_tokens": 24_000, "fixed_tokens_per_success": 1000.0,
        "candidate_tokens_per_success": 800.0, "saving": 0.2, "saved_per_pair_mean": 200.0, "saved_per_pair_stdev": 0.0}
    assert group["estimated"]["pairs"] == 0 and group["estimated"]["saving"] is None
    assert group["verdict"] == "meets_limits"


def test_without_limits_from_the_owner_it_is_exploratory() -> None:
    assert compare(_pairs())[0]["verdict"] == "exploratory"


@pytest.mark.parametrize("records, verdict", [
    (_pairs(29), "insufficient_evidence"),
    (_pairs(candidate={"tokens": 950}), "misses_limits"),
    (_pairs(candidate={"tokens": None}), "insufficient_evidence"),
    (_pairs(candidate={"mode": "estimated"}), "insufficient_evidence"),
    (_pairs(candidate={"used_ids": None}), "insufficient_evidence"),
    (_pairs(candidate={"retrieved": False}), "insufficient_evidence"),
    (_pairs() + _attempt("x", "candidate", case="c0", order=3, version="v2", tokens=100), "insufficient_evidence"),
    (_pairs(fixed={"result": "failure"}), "insufficient_evidence"),
    (_pairs(candidate={"result": "failure"}), "misses_limits"),
])
def test_what_does_not_meet_the_limits(records: list[Record], verdict: str) -> None:
    assert compare(records, limits=LIMITS)[0]["verdict"] == verdict


def test_failed_attempts_are_paid_for_and_quality_may_not_drop() -> None:
    records = _pairs() + _attempt("c0", "candidate", case="c0", order=2, at=1, tokens=5000, result="paused", retries=2,
                                  corrections=1, attempt_id="b", retrieved=False)
    [group] = compare(records, limits=LIMITS)
    assert group["measured"]["candidate_tokens"] == 24_000 + 5000
    assert (group["candidate"]["solved"], group["candidate"]["attempts"]) == (30, 31)
    assert (group["candidate"]["retries"], group["candidate"]["corrections"]) == (2, 1)

    lost = [r for r in _pairs() if r.record_id != "o-c3"] + _attempt(
        "c3x", "candidate", case="c3", tokens=10 + 100, result="failure")
    [group] = compare(lost, limits=LIMITS)
    assert group["measured"]["saving"] > 0.1 and group["verdict"] == "misses_limits"


def test_a_run_that_began_cold_stays_a_cold_one() -> None:
    records = _pairs(1) + _attempt("c0", "candidate", case="c0", at=5, cache_state="warm", attempt_id="b", retrieved=False)
    records[-1] = records[-1].model_copy(update={"record_id": "second"})
    [group] = compare(records)
    assert (group["cache_state"], group["candidate"]["attempts"], group["unpaired_runs"]) == ("cold", 2, 0)


def test_running_one_arm_more_often_is_no_saving() -> None:
    records = _pairs(candidate={"tokens": 1000})
    for n in range(30):
        records += _attempt(f"again{n}", "fixed", case=f"c{n}")
    [group] = compare(records, limits=LIMITS)
    assert (group["pairs"], group["unpaired_runs"], group["measured"]["saving"]) == (0, 90, None)
    assert group["verdict"] == "insufficient_evidence"


def test_a_drop_of_exactly_the_limit_is_within_it() -> None:
    records = _pairs(50, fixed={}, candidate={"tokens": 700})
    lost = {f"o-f{n}" for n in range(5)} | {f"o-c{n}" for n in range(6)}  # 0.90 and 0.88
    records = [r.model_copy(update={"payload": r.payload.model_copy(update={"result": "failure"})})
               if r.record_id in lost else r for r in records]
    [group] = compare(records, limits=Limits(0.1, 0.02, 1000))
    assert (group["fixed"]["success_rate"], group["candidate"]["success_rate"]) == (0.9, 0.88)
    assert group["verdict"] == "meets_limits"


def _moved(records: list[Record], **envelope: str) -> list[Record]:
    """The same records, with the candidate's in another place."""
    return [r.model_copy(update=envelope) if r.run_id.startswith("c") else r for r in records]


@pytest.mark.parametrize("elsewhere", [
    {"pipeline_id": "other", "task_id": "unrelated"}, {"workspace_id": "other"}, {"project_id": "other"},
    {"pipeline_id": "other"}, {"task_id": "unrelated"}])
def test_the_same_case_label_does_not_make_two_tasks_a_pair(elsewhere: dict[str, str]) -> None:
    groups = compare(_moved(_pairs(), **elsewhere), limits=LIMITS)
    assert sum(g["pairs"] for g in groups) == 0 and sum(g["unpaired_runs"] for g in groups) == 60
    assert [g["verdict"] for g in groups] == ["insufficient_evidence"]
    assert compare(_pairs(), limits=LIMITS)[0]["verdict"] == "meets_limits"


@pytest.mark.parametrize("change", [
    {"provider": "y"}, {"model": "n"}, {"task_class": "large"}, {"evaluation": {"case_id": "another", "order": 2}}])
def test_a_pair_agrees_in_everything_that_is_not_compared(change: dict[str, Any]) -> None:
    groups = compare(_pairs(1, candidate=change))
    assert [g["pairs"] for g in groups] == [0] * len(groups) and sum(g["unpaired_runs"] for g in groups) == 2


def test_one_unrelated_run_among_good_pairs_is_enough_to_fail() -> None:
    records = [r.model_copy(update={"task_id": "unrelated"}) if r.run_id == "c30" else r for r in _pairs(31)]
    [group] = compare(records, limits=LIMITS)
    assert (group["pairs"], group["unpaired_runs"], group["verdict"]) == (30, 2, "insufficient_evidence")


def test_each_task_has_its_own_case_labels() -> None:
    records = [r.model_copy(update={"task_id": f"t{r.run_id[1:]}"}) for r in _pairs(
        fixed={"evaluation": {"case_id": "same", "order": 1}}, candidate={"evaluation": {"case_id": "same", "order": 2}})]
    # A second try in the same run belongs to that run, in its own task only.
    [retry] = _attempt("c0", "candidate", case="same", order=2, at=1, attempt_id="b", retrieved=False)
    records.append(retry.model_copy(update={"task_id": "t0", "record_id": "retry"}))
    [group] = compare(records, limits=LIMITS)
    assert (group["pairs"], group["unpaired_runs"], group["candidate"]["attempts"]) == (30, 0, 31)
    assert group["verdict"] == "meets_limits"


@pytest.mark.parametrize("elapsed, verdict", [
    (999.5, "meets_limits"), (1000, "meets_limits"), (1000.001, "misses_limits"), (10_000, "misses_limits")])
def test_a_slow_candidate_misses_the_limits(elapsed: float, verdict: str) -> None:
    [group] = compare(_pairs(candidate={"elapsed_ms": elapsed}), limits=LIMITS)
    assert (group["fixed"]["elapsed_ms_p95"], group["candidate"]["elapsed_ms_p95"]) == (10, elapsed)
    assert group["measured"]["saving"] == 0.2 and group["verdict"] == verdict


def test_the_time_of_a_case_includes_its_retries() -> None:
    records = _pairs(candidate={"elapsed_ms": 600})
    for n in range(2):  # Of 30 cases, the 95th percentile leaves one out.
        records += _attempt(f"c{n}", "candidate", case=f"c{n}", order=2, at=1, elapsed_ms=600, attempt_id="b", tokens=100,
                            retrieved=False)
    [group] = compare(records, limits=LIMITS)
    assert group["candidate"]["elapsed_ms_p95"] == 1200 and group["verdict"] == "misses_limits"


@pytest.mark.parametrize("arm", ["fixed", "candidate"])
def test_a_time_of_zero_is_no_measurement(arm: str) -> None:
    [group] = compare(_pairs(**{arm: {"elapsed_ms": 0}}), limits=LIMITS)
    assert group[arm]["elapsed_ms_p95"] is None and group[arm]["elapsed_ms_p50"] is None
    assert group[arm]["missing_latency"] == 30 and group["verdict"] == "insufficient_evidence"


def test_an_outcome_without_a_time_is_no_record() -> None:
    record = _attempt("a", "fixed")[1].model_dump(mode="json")
    for elapsed in ({}, {"elapsed_ms": None}):
        payload = {k: v for k, v in record["payload"].items() if k != "elapsed_ms"} | elapsed
        with pytest.raises(RecordError, match="invalid_record: payload.elapsed_ms"):
            parse_record({**record, "payload": payload})


def test_arms_that_began_in_different_caches_decide_nothing() -> None:
    [group] = compare(_pairs(candidate={"cache_state": "warm"}), limits=LIMITS)
    assert (group["cache_state"], group["pairs"], group["verdict"]) == ("mixed", 30, "insufficient_evidence")


@pytest.mark.parametrize("tokens, verdict", [(900, "meets_limits"), (901, "misses_limits")])
def test_a_saving_of_exactly_the_limit_is_enough_and_nothing_less(tokens: int, verdict: str) -> None:
    assert compare(_pairs(candidate={"tokens": tokens}), limits=LIMITS)[0]["verdict"] == verdict
    # 9.9999 % is shown as 0.1, and is not.
    almost = _pairs(fixed={"tokens": 1_000_000}, candidate={"tokens": 900_001})
    [group] = compare(almost, limits=LIMITS)
    assert (group["measured"]["saving"], group["verdict"]) == (0.1, "misses_limits")


@pytest.mark.parametrize("wrong", [
    {"min_saving": float("nan")}, {"max_success_drop": float("inf")}, {"max_p95_ms": float("inf")}, {"max_p95_ms": 0}])
def test_a_limit_that_limits_nothing_is_refused(wrong: dict[str, float]) -> None:
    with pytest.raises(ValueError, match=next(iter(wrong))):
        Limits(**{"min_saving": 0.1, "max_success_drop": 0.0, "max_p95_ms": 1000, **wrong})


def test_no_success_has_no_price() -> None:
    measured = compare(_pairs(candidate={"result": "failure"}))[0]["measured"]
    assert measured["candidate_tokens_per_success"] is None and measured["saving"] is None


def test_providers_caches_and_classes_are_kept_apart() -> None:
    records: list[Record] = []
    for n, change in enumerate(({}, {"provider": "y"}, {"model": None}, {"cache_state": "warm"}, {"task_class": "large"})):
        records += _attempt(f"f{n}", "fixed", case="c", **change)
        records += _attempt(f"c{n}", "candidate", case="c", order=2, **change)
    groups = {(g["task_class"], g["provider"], g["model"], g["cache_state"]): g["pairs"] for g in compare(records)}
    assert groups == {
        ("small", "x", "m", "cold"): 1, ("small", "y", "m", "cold"): 1, ("small", "x", "unknown", "cold"): 1,
        ("small", "x", "m", "warm"): 1, ("large", "x", "m", "cold"): 1}
    mixed = _attempt("f", "fixed", case="c") + _attempt("c", "candidate", case="c", cache_state="warm")
    assert compare(mixed)[0]["cache_state"] == "mixed"


def test_only_paired_held_out_cases_are_compared() -> None:
    records = _attempt("a", "fixed", case="alone") + _attempt("b", "fixed") + _attempt("c", "candidate")
    records += _attempt("d", "candidate", evaluation={"case_id": "alone", "order": 1, "split": "train"})
    [group] = compare(records)
    assert (group["pairs"], group["unpaired_runs"], group["measured"]["saving"]) == (0, 1, None)
    assert compare([]) == []
    # A run that did not get its partner may be the one that went wrong.
    [group] = compare(_pairs() + _attempt("x", "candidate", case="more"), limits=LIMITS)
    assert (group["pairs"], group["unpaired_runs"], group["verdict"]) == (30, 1, "insufficient_evidence")


def test_unused_material() -> None:
    def rows(records: list[Record]) -> dict[str, Any]:
        [row] = unused(records, min_samples=2)
        return row

    records = _attempt("a", "fixed") + _attempt("b", "deployment", used_ids=[], verified_ids=["b"])
    assert rows(records) == {
        "task_class": "small", "attempts": 2, "use_known": 2, "use_unknown": 0, "without_context": 0,
        "optional_tokens_estimated": 800, "used_tokens_estimated": 400, "unused_share": 0.5}
    more = _attempt("c", "fixed", used_ids=None) + _attempt("d", "fixed", retrieved=False)
    more += _attempt("e", "candidate") + _attempt("f", "fixed", case="c1")
    row = rows(records + more)
    assert (row["attempts"], row["use_known"], row["use_unknown"], row["without_context"]) == (4, 2, 1, 1)
    assert row["unused_share"] == 0.5
    assert rows(_attempt("a", "fixed"))["unused_share"] is None  # too few


def test_the_command(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (tmp_path / ".ncp").mkdir()
    file = tmp_path / ".ncp" / "config.toml"
    file.write_text('[intelligence]\nenabled = true\nworkspace_id = "w1"\nproject_id = "demo"\n')
    ledger = Ledger(tmp_path / ".ncp" / "intelligence.db")
    for record in _pairs(2):
        ledger.add(record, Caller("local", "w1", "demo"))
    assert main(["--project", str(tmp_path)]) == 0
    told = json.loads(capsys.readouterr().out)
    assert told["records"] == 8 and told["comparison"][0]["verdict"] == "exploratory"
    assert main(["--project", str(tmp_path), "--principal", "bob"]) == 0
    assert json.loads(capsys.readouterr().out)["records"] == 0
    with pytest.raises(SystemExit):
        main(["--project", str(tmp_path), "--min-saving", "0.1"])
    limits = ["--min-saving", "0.1", "--max-success-drop", "0"]
    with pytest.raises(SystemExit):
        main(["--project", str(tmp_path), *limits])
    assert "belong together" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        main(["--project", str(tmp_path), *limits, "--max-p95-ms", "nan"])
    for ceiling, verdict in (("10", "meets_limits"), ("9", "misses_limits")):
        assert main(["--project", str(tmp_path), "--min-pairs", "2", *limits, "--max-p95-ms", ceiling]) == 0
        assert json.loads(capsys.readouterr().out)["comparison"][0]["verdict"] == verdict
    file.write_text("")
    with pytest.raises(SystemExit):
        main(["--project", str(tmp_path)])
