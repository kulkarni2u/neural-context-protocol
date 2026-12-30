"""The published fixtures are the contract: the code must say the same as they do."""

from __future__ import annotations

import hashlib
import json
import stat
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from ncp.intelligence import KINDS, RESERVED_KINDS, RecordError, parse_record
from ncp.intelligence.ledger import Caller, Ledger
from ncp.intelligence.tracing import report

FIXTURES = Path(__file__).parents[1] / "fixtures" / "intelligence_v1"


def _load(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


RECORDS, F01, F02, MANIFEST = (
    _load(name) for name in ("records.json", "f01_baseline.json", "f02_missing_input.json", "manifest.json"))
CALLER = Caller("alice", "w1", "demo")
RETRIEVAL, OUTCOME = (F01["deliveries"][i]["record"] for i in (0, 1))


def _refused(record: object, ledger: Ledger | None = None) -> str:
    with pytest.raises(RecordError) as caught:
        parsed = parse_record(record)
        CALLER.require(parsed, "pr-review")
        if ledger is not None:
            ledger.add(parsed, CALLER)
    return caught.value.code


def _changed(record: dict[str, Any], *, payload: dict[str, Any] | None = None, **envelope: Any) -> dict[str, Any]:
    return {**record, **envelope, "payload": {**record["payload"], **(payload or {})}}


@pytest.fixture
def ledger(tmp_path: Path) -> Ledger:
    ledger = Ledger(tmp_path / "x" / "intelligence.db")
    assert ledger.add(parse_record(RETRIEVAL), CALLER) == "accepted"
    return ledger


def test_the_manifest_lists_every_file_as_it_is() -> None:
    listed = {**MANIFEST["sha256"]}
    assert {p.name for p in FIXTURES.iterdir()} == {*listed, "manifest.json", "README.md"}
    assert {name: hashlib.sha256((FIXTURES / name).read_bytes()).hexdigest() for name in listed} == listed
    assert set(MANIFEST["kinds"]) == set(KINDS) and tuple(MANIFEST["reserved_kinds"]) == RESERVED_KINDS


@pytest.mark.parametrize("kind", sorted(KINDS))
def test_the_published_schema_is_that_of_the_model(kind: str) -> None:
    published = _load(MANIFEST["kinds"][kind]["schema"])
    model = KINDS[kind].model_json_schema()
    assert {k: v for k, v in published.items() if k in model} == model


@pytest.mark.parametrize("case", RECORDS["accepted"], ids=lambda c: c["name"])
def test_accepted(case: dict[str, Any]) -> None:
    record = parse_record(case["record"])
    CALLER.require(record, "pr-review")
    kept = json.dumps(record.model_dump(mode="json"))
    assert "added later" not in kept
    assert parse_record(json.loads(kept)) == record


@pytest.mark.parametrize("case", RECORDS["refused"] + RECORDS["refused_by_rule"], ids=lambda c: c["name"])
def test_refused(case: dict[str, Any]) -> None:
    assert _refused(case["record"]) == case["error"]


@pytest.mark.parametrize("version", [True, 1.0, "1", None, 0, 2])
def test_only_the_number_one_is_version_one(version: object) -> None:
    code = _refused({**OUTCOME, "schema_version": version})
    assert code == ("invalid_record" if version is None else "unsupported_major_version")


def test_a_refusal_repeats_no_value() -> None:
    with pytest.raises(RecordError) as caught:
        parse_record(_changed(OUTCOME, payload={"retries": "SECRET"}, run_id="SECRET\n"))
    assert "SECRET" not in str(caught.value) and "payload.retries" in str(caught.value)


@pytest.mark.parametrize("record", [None, [], "x", {}, {"kind": ["outcome"]}, {**OUTCOME, "payload": {1, 2}},
                                    _changed(OUTCOME, payload={"elapsed_ms": float("nan")})])
def test_what_is_no_record_is_refused(record: object) -> None:
    assert _refused(record) in ("invalid_record", "unknown_kind")


# -- F01, and the rest of the ledger -----------------------------------------


def report_any(record: object, ledger: Ledger) -> dict[str, str]:
    """Like ``report``, but also for the records that only NCP writes."""
    try:
        return {"status": ledger.add(parse_record(record), CALLER)}
    except RecordError as exc:
        return {"status": "rejected", "error": exc.code}


def test_f01(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "intelligence.db")
    for delivery in F01["deliveries"]:
        answer = report_any(delivery["record"], ledger)
        assert answer == delivery["expect"], delivery["about"]
    kept = [r for r in ledger.records(caller=CALLER) if r.kind == "outcome"]
    assert [r.record_id for r in kept] == ["o1"]
    assert kept[0].payload.usage.input_tokens + kept[0].payload.usage.output_tokens == 1500  # type: ignore[union-attr]
    assert ledger.quarantined() == 2


@pytest.mark.parametrize("change, code", [
    ({"retrieval_ids": ["never"]}, "unknown_retrieval"),
    ({"used_ids": ["p1", "other"]}, "items_not_retrieved"),
    ({"verified_ids": ["other"]}, "items_not_retrieved"),
    ({"variant": "candidate"}, "retrieval_mismatch"),
    ({"task_class": "other"}, "retrieval_mismatch"),
])
def test_an_outcome_must_fit_what_was_retrieved(ledger: Ledger, change: dict[str, Any], code: str) -> None:
    assert _refused(_changed(OUTCOME, payload=change), ledger) == code
    assert [r.kind for r in ledger.records()] == ["retrieval"]


@pytest.mark.parametrize("envelope", [{"run_id": "r2"}, {"task_id": "t2"}])
def test_an_outcome_cannot_name_the_retrieval_of_another_run(ledger: Ledger, envelope: dict[str, str]) -> None:
    assert _refused(_changed(OUTCOME, **envelope), ledger) == "unknown_retrieval"


def test_another_principal_sees_and_joins_nothing(ledger: Ledger) -> None:
    bob = Caller("bob", "w1", "demo")
    with pytest.raises(RecordError, match="unknown_retrieval"):
        ledger.add(parse_record(OUTCOME), bob)
    assert ledger.records(caller=bob) == []


def test_the_same_outcome_at_the_same_time_counts_once(ledger: Ledger) -> None:
    record = parse_record(OUTCOME)
    with ThreadPoolExecutor(8) as pool:
        statuses = list(pool.map(lambda _: ledger.add(record, CALLER), range(16)))
    assert sorted(statuses) == ["accepted"] + ["duplicate"] * 15


def test_the_oldest_records_go_first_and_the_file_is_private(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "intelligence.db", max_records=5)
    for n in range(12):
        ledger.add(parse_record({**RETRIEVAL, "record_id": f"q{n}"}), CALLER)
    assert [r.record_id for r in ledger.records()] == [f"q{n}" for n in range(7, 12)]
    assert stat.S_IMODE(ledger.path.stat().st_mode) == 0o600


def test_reading_creates_no_file(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "none.db")
    assert (ledger.records(), ledger.quarantined(), ledger.optional_tokens_needed(CALLER, "x")) == ([], 0, [])
    assert not ledger.path.exists()


def test_what_optional_items_a_task_class_needed(ledger: Ledger) -> None:
    def attempt(n: int, retrieval: dict[str, Any] | None = None, **outcome: Any) -> list[int]:
        payload = {**RETRIEVAL["payload"], **(retrieval or {})}
        told = {**OUTCOME["payload"], "retrieval_ids": [f"q{n}"], **outcome}
        ledger.add(parse_record({**RETRIEVAL, "record_id": f"q{n}", "run_id": f"r{n}", "payload": payload}), CALLER)
        ledger.add(parse_record({**OUTCOME, "record_id": f"o{n}", "run_id": f"r{n}", "payload": told}), CALLER)
        return ledger.optional_tokens_needed(CALLER, "pr_review.small")

    assert attempt(2) == [142]  # f1, and 2 that belong to no item; p1 was required
    assert attempt(3, used_ids=[], verified_ids=[]) == [2, 142]  # known to be none
    assert attempt(4, used_ids=[], verified_ids=["f1"]) == [142, 2, 142]
    known = [142, 2, 142]
    assert attempt(5, used_ids=None, verified_ids=None) == known  # unknown is not none
    assert attempt(6, result="failure") == known
    assert attempt(7, evaluation={"case_id": "c", "order": 1}) == known  # an experiment
    for n, variant in ((8, "candidate"), (18, "deployment")):  # what a smaller budget left out cannot be seen
        assert attempt(n, {"variant": variant}, variant=variant) == known
    seen = [{**item, "seen": not item["required"]} for item in RETRIEVAL["payload"]["items"]]
    assert attempt(9, {"items": seen}) == known
    # An unused item that ranks before a used one needs its place too; one after it does not.
    items = [{**RETRIEVAL["payload"]["items"][1], "item_id": i, "estimated_tokens": n}
             for i, n in (("x", 30), ("f1", 40), ("y", 500))]
    unsized = {"items": items, "context_tokens": None}
    assert attempt(10, unsized, used_ids=["f1"], verified_ids=[]) == [70, *known]
    assert ledger.optional_tokens_needed(CALLER, "other") == []
    assert ledger.optional_tokens_needed(Caller("bob", "w1", "demo"), "pr_review.small") == []


def test_an_attempt_is_one_sample_however_many_contexts_it_had(ledger: Ledger) -> None:
    for name in ("q2", "q3"):
        ledger.add(parse_record({**RETRIEVAL, "record_id": name}), CALLER)
    ledger.add(parse_record(_changed(OUTCOME, payload={"retrieval_ids": ["q1", "q2", "q3"]})), CALLER)
    assert ledger.optional_tokens_needed(CALLER, "pr_review.small") == [142]


def test_another_run_may_use_the_same_record_id(ledger: Ledger) -> None:
    assert ledger.add(parse_record({**RETRIEVAL, "run_id": "r2"}), CALLER) == "accepted"
    assert ledger.add(parse_record({**RETRIEVAL, "run_id": "r2"}), CALLER) == "duplicate"


def test_a_client_cannot_write_a_retrieval_and_a_broken_file_is_an_answer(ledger: Ledger, tmp_path: Path) -> None:
    def send(record: object, to: Ledger = ledger) -> dict[str, Any]:
        return report(record, pipeline_id="pr-review", caller=CALLER, ledger=to)

    assert send(OUTCOME) == {"status": "accepted"}
    assert send({**RETRIEVAL, "record_id": "q9"})["error"] == "invalid_record"
    assert send({**OUTCOME, "project_id": "other"})["error"] == "scope_conflict"
    (tmp_path / "broken.db").write_text("this is no database, however long one looks at it" * 40)
    assert send(OUTCOME, Ledger(tmp_path / "broken.db")) == {"status": "unavailable", "error": "ledger_unavailable"}


# -- F02 ---------------------------------------------------------------------


def _decide(plan: list[dict[str, Any]], recorded: dict[str, Any], live: dict[str, Any]) -> dict[str, str]:
    """The least a reader of F02 has to do. The real one is the engine of the client."""
    decisions: dict[str, str] = {}
    for step in plan:
        used, wanted = recorded[step["step"]], step["declared_inputs"]
        before = [decisions[name] for name in step["depends_on"]]
        if "review" in before or any(used.get(k) is None or live.get(k) is None for k in wanted):
            decisions[step["step"]] = "review"
        elif "rerun" in before or any(used[k] != live[k] for k in wanted):
            decisions[step["step"]] = "rerun"
        else:
            decisions[step["step"]] = "reuse"
    return decisions


@pytest.mark.parametrize("case", F02["cases"], ids=lambda c: c["name"])
def test_f02_can_be_followed(case: dict[str, Any]) -> None:
    assert _decide(F02["plan"], case["recorded_inputs"], case["live_inputs"]) == case["expect"]
