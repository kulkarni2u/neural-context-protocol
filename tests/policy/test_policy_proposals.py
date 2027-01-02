"""One draft from confirmed incidents, and what is known of what was decided and what runs."""

from __future__ import annotations

import copy
import hashlib
import json
import os
import subprocess
import sys
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).parents[1] / "lifecycle"))

from lifecycle_helpers import REV_1, Repository, live, pgvector  # noqa: E402
from policy_scenarios import (  # noqa: E402
    A, B, EXCEPTION, FIXTURES, GROUP, NOW, PEOPLE, RULE, World, digests, incident, policy_change, refusals, scope,
)

from ncp.config import load_config  # noqa: E402
from ncp.intelligence import parse_record  # noqa: E402
from ncp.policy import PolicyRefused, PolicyService, PolicySession, lifecycle_evidence  # noqa: E402
from ncp.principals import PrincipalConfigError, hash_token, load_principals  # noqa: E402
from ncp.types import ImprovementAttempt, ImprovementProblem  # noqa: E402

TABLES = ("incidents", "proposals", "versions", "records", "scopes", "activations", "violations", "suggestions", "notices")
ROOT = Path(__file__).parents[2]
Make = Callable[..., World]


@pytest.fixture(params=["sqlite", pytest.param("pgvector", marks=live)])
def store_settings(request: pytest.FixtureRequest) -> Iterator[Callable[[], str]]:
    if request.param == "sqlite":
        yield lambda: ""
        return
    with pgvector() as configuration:
        yield configuration


@pytest.fixture
def make(store_settings: Callable[[], str], tmp_path: Path) -> Make:
    """Each call is a project of its own, on the store of this run."""
    return lambda name="demo", **kwargs: World(tmp_path / name, store_settings(), **kwargs)


@pytest.fixture
def world(make: Make) -> World:
    return make()


def everything(world: World) -> dict[str, list[dict[str, Any]]]:
    with world.service.transaction() as tables:
        return {name: sorted(tables.find(name), key=repr) for name in TABLES}


def refused(call: Callable[..., Any], *args: Any, **named: Any) -> str:
    with pytest.raises(PolicyRefused) as caught:
        call(*args, **named)
    return caught.value.code


def runs(world: World, cohort: str = A) -> tuple[str, int | None, list[str]]:
    told = world.sarathi.execution(scope(cohort))
    assert told["frozen"] == bool(told["reasons"])
    return told["policy_version"], told["active"] and told["active"]["version"], told["reasons"]


def error(answer: Mapping[str, Any]) -> str:
    assert answer["status"] in ("rejected", "quarantined"), answer
    return str(answer["error"])


def accepted(answer: Mapping[str, Any]) -> bool:
    return answer["status"] == "accepted"


# -- the fixtures ---------------------------------------------------------


def test_f06_is_what_the_service_answers(world: World) -> None:
    assert policy_change(world) == json.loads((FIXTURES / "f06_policy_change.json").read_text())


def test_the_refusals_are_what_the_service_answers(make: Make) -> None:
    assert refusals(make) == json.loads((FIXTURES / "proposals.json").read_text())["cases"]


def test_the_digest_vectors_can_be_made_without_ncp(world: World) -> None:
    told = json.loads((FIXTURES / "proposals.json").read_text())["digest"]
    assert digests(world.drafted()) == told["vectors"]
    for vector in told["vectors"]:
        canonical = json.dumps([told["domain"], vector["payload"]], sort_keys=True, separators=(",", ":"))
        assert canonical == vector["canonical"]
        assert hashlib.sha256(canonical.encode("ascii")).hexdigest() == vector["sha256"]


def test_the_records_in_the_fixtures_fit_their_schemas() -> None:
    jsonschema = pytest.importorskip("jsonschema")
    shapes = {kind: jsonschema.Draft202012Validator(json.loads((FIXTURES / f"{kind}.v1.schema.json").read_text()))
              for kind in ("proposal", "decision", "policy_event")}
    steps = json.loads((FIXTURES / "f06_policy_change.json").read_text())["steps"]
    records = [step["given"][0] for step in steps if step["call"] == "receive"]
    records += [step["answer"]["record"] for step in steps if step["call"] == "proposal"]
    for case in json.loads((FIXTURES / "proposals.json").read_text())["cases"]:
        if case["answer"].get("error") in ("invalid_record", "unsupported_major_version"):
            continue
        records.append(case["record"])
    assert {record["kind"] for record in records} == set(shapes)
    for record in records:
        shapes[record["kind"]].validate(record)
        parse_record(record)


# -- who ------------------------------------------------------------------


def test_who_sends_it_comes_before_what_is_known_of_it(world: World) -> None:
    draft = world.active()
    d1, e1 = world.decision("d1", draft), world.event("e1", draft)
    other = world.decision("d1", draft, "reject")
    before = everything(world)
    for who, record, code in (
            ("sarathi", d1, "access_denied"), ("sarathi", other, "access_denied"), ("rita", d1, "access_denied"),
            ("worker-1", e1, "access_denied"), ("olivia", e1, "access_denied"), ("admin", d1, "access_denied"),
            ("mallory", d1, "proposal_unavailable"), ("mallory", other, "proposal_unavailable"),
            ("olivia", {**d1, "payload": {**d1["payload"], "actor": "sarathi"}}, "actor_mismatch"),
            ("sarathi", {**e1, "workspace_id": "w2"}, "scope_conflict")):
        assert error(world.service.connect(who).receive(record)) == code, (who, code)
    # Nothing was learned, and nothing was counted.
    assert everything(world) == before
    assert world.olivia.receive(d1)["status"] == world.sarathi.receive(e1)["status"] == "duplicate"


def test_a_token_that_is_taken_away_ends_at_once(world: World) -> None:
    draft = world.drafted()
    olivia = world.olivia
    world.configure(without=("olivia",))
    assert refused(olivia.proposals) == "access_denied"
    assert error(olivia.receive(world.decision("d1", draft))) == "access_denied"
    sarathi = world.sarathi
    (world.root / ".ncp" / "config.toml").write_text("not toml [")
    assert refused(sarathi.proposals) == "access_denied"
    world.configure()
    assert olivia.proposals()


def test_nobody_decides_and_reports(make: Make) -> None:
    world = make(people={"both": 'capabilities = ["decide_policy", "report_policy"]'})
    with pytest.raises(PrincipalConfigError, match="both"):
        load_principals(load_config(cwd=world.root).principals_config)
    assert refused(world.service.connect, "both") == refused(world.service.connect, "olivia") == "access_denied"


def test_a_token_of_nobody_or_of_another_pipeline_gets_nothing(make: Make) -> None:
    world = make(people={"elsewhere": 'capabilities = ["decide_policy"]\npipelines = ["other"]'})
    assert refused(world.service.connect, "unknown") == "access_denied"
    assert refused(world.service.connect, "elsewhere") == "access_denied"


@pytest.mark.parametrize(("who", "call"), [
    ("olivia", lambda s: s.report_incident(incident("i", "r"))), ("worker-1", lambda s: s.review_incident("i", "confirm")),
    ("sarathi", lambda s: s.generate(GROUP, cohort=A, base_policy_version="pol_7")),
    ("worker-1", lambda s: s.revise("p", 1, {"cohort": B})), ("sarathi", lambda s: s.revise("p", 1, {"cohort": B})),
    ("olivia", lambda s: s.suggest("p", 1, {"cohort": B})), ("worker-1", lambda s: s.proposals()),
    ("worker-1", lambda s: s.execution(scope())), ("rita", lambda s: s.notices()), ("admin", lambda s: s.proposals())])
def test_each_call_needs_its_capability(world: World, who: str, call: Callable[[PolicySession], Any]) -> None:
    assert refused(call, world.service.connect(who)) == "access_denied"


def test_ncp_has_no_way_to_approve_or_activate() -> None:
    calls = {name for name in dir(PolicySession) if not name.startswith("_")}
    assert calls == {"report_incident", "review_incident", "generate", "suggest", "revise", "receive", "proposals",
                     "proposal", "history", "execution", "notices"}


# -- incidents ------------------------------------------------------------


def test_what_does_not_count(world: World) -> None:
    world.confirmed("r1", "r2")
    world.confirmed("old", "odd", "twin", "bad")
    world.rita.review_incident("inc_odd", "conflict", conflicts_with="inc_twin")
    world.rita.review_incident("inc_bad", "revoke")
    world.rita.review_incident("inc_old", "confirm", valid_until=world.iso(3600))
    world.worker_1.report_incident(incident("inc_new", "new"))
    world.confirmed("else", root_cause="another_cause")
    world.now += 7200
    assert world.generate() == {"created": False, "proposal_id": None}
    # An incident in conflict counts again once a reviewer has settled it.
    world.rita.review_incident("inc_twin", "confirm")
    told = world.generate()
    assert world.payload(told["proposal_id"])["incident_ids"] == ["inc_r1", "inc_r2", "inc_twin"]
    shown = world.olivia.history(told["proposal_id"])
    assert {one["incident_id"]: one["not_counted"] for one in shown["incidents"]} == {
        "inc_r1": None, "inc_r2": None, "inc_twin": None, "inc_odd": "conflicted", "inc_bad": "revoked",
        "inc_old": "expired", "inc_new": "unverified"}
    assert [flag for flag in shown["flags"] if flag["flag"] == "evidence_in_conflict"] == [
        {"flag": "evidence_in_conflict", "refs": ["inc_odd"]}]


def test_an_incident_is_reviewed_by_somebody_else_and_keeps_its_content(make: Make) -> None:
    world = make(people={"both": 'capabilities = ["record_outcome", "verify"]'})
    told = incident("inc_r1", "r1")
    world.both.report_incident(told)
    assert refused(world.both.review_incident, "inc_r1", "confirm") == "access_denied"
    assert refused(world.worker_1.report_incident, {**told, "origin_run_id": "r2"}) == "record_conflict"
    world.rita.review_incident("inc_r1", "confirm")
    assert world.worker_2.report_incident(told)["independent"] == 1
    world.rita.review_incident("inc_r1", "revoke")
    assert refused(world.rita.review_incident, "inc_r1", "confirm") == "invalid_transition"
    assert refused(world.rita.review_incident, "inc_r9", "confirm") == "incident_unavailable"
    secret = {**RULE, "text": "Use ghp_" + "a" * 36}
    assert refused(world.worker_1.report_incident, incident("inc_s", "s", correction=secret)) == "invalid_request"


def test_the_threshold_is_three_and_may_be_two(make: Make) -> None:
    world = make(policy="threshold = 2")
    world.confirmed("r1")
    assert not world.generate()["created"]
    world.confirmed("r2")
    assert world.generate()["created"]
    with pytest.raises(ValueError, match="threshold"):
        make("one", policy="threshold = 1")


def test_what_the_owner_is_warned_of(world: World) -> None:
    other = {**RULE, "requires": ["another_check"]}
    world.confirmed("r1", "r2", evidence_refs=["ev_same"])
    world.confirmed("r3", correction=other)
    first = world.generate()["proposal_id"]
    assert world.olivia.proposal(first)["flags"] == [
        {"flag": "corrections_differ", "refs": ["inc_r3"]}, {"flag": "evidence_shared", "refs": ["ev_same"]},
        {"flag": "no_counterexample", "refs": []}]
    world.confirmed("x1", "x2", "x3", root_cause="another_cause", correction=other)
    second = world.generate(root_cause="another_cause")["proposal_id"]
    assert {flag["flag"]: flag["refs"] for flag in world.olivia.proposal(second)["flags"]} == {
        "overlap": [first], "contradiction": [first], "no_counterexample": []}
    always = {**EXCEPTION, "applies_when": RULE["applies_when"]}
    world.olivia.revise(first, 1, {"exceptions": [always]})
    assert {"flag": "exception_covers_rule", "refs": ["documentation_only"]} in world.olivia.proposal(first)["flags"]


# -- one draft ------------------------------------------------------------


def workers(world: World, *calls: tuple[str, str, list[Any], dict[str, Any]], ending: str = "") -> list[Any]:
    """Every call in a process of its own, all let go at once. None for one that ended without an answer."""
    started = [subprocess.Popen(
        [sys.executable, str(Path(__file__).with_name("policy_worker.py")), str(world.root), str(world.now), who, method,
         json.dumps({"args": args, "named": named}), *([ending] if ending else [])],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env={**os.environ, "PYTHONPATH": str(ROOT)})
        for who, method, args, named in calls]
    for process in started:
        assert process.stdout is not None and process.stdout.readline() == "ready\n"
    for process in started:
        assert process.stdin is not None
        process.stdin.write("\n")
        process.stdin.flush()
    found = []
    for process in started:
        said, _ = process.communicate(timeout=60)
        assert process.returncode == (9 if ending else 0)
        found.append(None if ending else json.loads(said))
    return found


DRAW = ([GROUP], {"cohort": A, "base_policy_version": "pol_7"})


def test_workers_that_race_make_one_draft(world: World) -> None:
    world.confirmed("r1", "r2", "r3")
    told = workers(world, *(("worker-1" if n % 2 else "worker-2", "generate", *DRAW) for n in range(4)))
    assert [one["created"] for one in told].count(True) == 1 and len({one["proposal_id"] for one in told}) == 1
    assert len(everything(world)["versions"]) == 1


def test_a_worker_that_dies_leaves_all_or_nothing(world: World) -> None:
    world.confirmed("r1", "r2", "r3")
    workers(world, ("worker-1", "generate", *DRAW), ending="before_commit")
    assert everything(world)["proposals"] == []
    workers(world, ("worker-1", "generate", *DRAW), ending="after_commit")
    assert world.generate()["created"] is False and len(everything(world)["versions"]) == 1


def test_an_answer_that_was_lost_is_given_again(world: World) -> None:
    draft = world.active()
    undone = world.undo("e2", draft)
    workers(world, ("sarathi", "receive", [undone], {}), ending="before_commit")
    assert runs(world) == ("pol_8", 1, [])
    workers(world, ("sarathi", "receive", [undone], {}), ending="after_commit")
    world.restart()
    assert world.sarathi.receive(undone) == {"status": "duplicate", "prior": {"status": "accepted", "version": 1}}
    assert runs(world) == ("pol_7", None, [])


def test_two_reports_that_race_undo_it_once(world: World) -> None:
    draft = world.active()
    told = workers(world, *(("sarathi", "receive", [world.undo(f"u{n}", draft)], {}) for n in range(3)))
    assert sorted(one["status"] for one in told) == ["accepted", "rejected", "rejected"]
    assert runs(world) == ("pol_7", None, [])


def test_an_edit_and_an_approval_that_race_do_not_both_count(world: World) -> None:
    draft = world.drafted()
    edited, decided = workers(
        world, ("olivia", "revise", [draft["proposal_id"], 1, {"cohort": B}], {}),
        ("olivia", "receive", [world.decision("d1", draft)], {}))
    assert edited["version"] == 2
    assert decided["status"] == "accepted" or decided["error"] == "stale_version"
    assert world.olivia.proposal(draft["proposal_id"])["status"] == "draft"
    assert error(world.sarathi.receive(world.event("e1", draft))) == "stale_version"


def test_after_a_rejection_only_new_incidents_count(world: World) -> None:
    draft = world.drafted()
    assert accepted(world.olivia.receive(world.decision("d1", draft, "reject")))
    assert world.generate() == {"created": False, "proposal_id": None}
    # A retry of an old one is not new, under any id.
    world.worker_1.report_incident(incident("inc_r1_again", "r1"))
    world.rita.review_incident("inc_r1_again", "confirm")
    world.confirmed("r4", "r5")
    assert world.generate() == {"created": False, "proposal_id": None}
    world.confirmed("r6")
    told = world.generate()
    assert told["created"] and told["proposal_id"] != draft["proposal_id"]
    assert world.payload(told["proposal_id"])["incident_ids"] == ["inc_r4", "inc_r5", "inc_r6"]
    assert refused(world.olivia.revise, draft["proposal_id"], 1, {"cohort": B}) == "invalid_transition"


def reject_and_start_again(world: World) -> tuple[dict[str, Any], dict[str, Any]]:
    """What was rejected, and the draft from three new runs."""
    old = world.drafted()
    assert accepted(world.olivia.receive(world.decision("d0", old, "reject")))
    world.confirmed("r105", "r106", "r107")
    return old, world.payload(world.generate()["proposal_id"])


def test_an_edit_does_not_bring_back_what_was_spent(world: World) -> None:
    _, draft = reject_and_start_again(world)
    name = draft["proposal_id"]
    # Retries and mirrors of the old runs, reported before and after the edit.
    world.confirmed("again", origin_run_id="r1")
    world.confirmed("chat", mirror_of="inc_r1")
    told = world.worker_1.report_incident(incident("inc_r2_again", "r2"))
    assert told["independent"] == 3
    world.olivia.revise(name, 1, {"cohort": B})
    world.rita.review_incident("inc_r2_again", "confirm")
    fresh = ["inc_r105", "inc_r106", "inc_r107"]
    assert world.payload(name)["incident_ids"] == fresh
    shown = {one["incident_id"]: one["not_counted"] for one in world.olivia.history(name)["incidents"]}
    assert shown == {**dict.fromkeys(("inc_r1", "inc_r2", "inc_r3", "inc_again", "inc_r2_again"), "spent"),
                     **dict.fromkeys(fresh), "inc_chat": "mirror", "inc_doc1": "not_needed"}
    world.rita.review_incident("inc_r105", "revoke")
    assert not world.olivia.proposal(name)["eligible"]
    world.olivia.revise(name, 2, {"cohort": A})
    draft = world.payload(name)
    assert draft["incident_ids"] == fresh[1:] and not world.olivia.proposal(name)["eligible"]
    assert error(world.olivia.receive(world.decision("d1", draft))) == "evidence_ineligible"
    world.confirmed("r108")
    world.olivia.revise(name, 3, {"cohort": B})
    assert accepted(world.olivia.receive(world.decision("d2", world.payload(name))))


def test_spending_does_not_take_the_evidence_from_what_runs(world: World) -> None:
    v1 = world.active()
    name = v1["proposal_id"]
    world.olivia.revise(name, 1, {"cohort": B})
    # The newer draft is rejected, which ends the proposal. Its first version runs on.
    assert accepted(world.olivia.receive(world.decision("d2", world.payload(name), "reject")))
    world.confirmed("r105", "r106", "r107")
    second = world.generate(base="pol_8")["proposal_id"]
    assert runs(world) == ("pol_8", 1, [])
    assert {one["not_counted"] for one in world.olivia.history(name)["incidents"] if one["incident_id"] in v1["incident_ids"]
            } == {None}
    assert accepted(world.olivia.receive(world.decision("d3", world.payload(second), "reject")))
    assert runs(world) == ("pol_8", 1, [])
    world.rita.review_incident("inc_r1", "revoke")
    assert runs(world) == ("pol_8", 1, ["evidence_lost"])
    assert accepted(world.sarathi.receive(world.undo("e2", v1)))


# -- edits ----------------------------------------------------------------


def test_a_suggestion_changes_nothing(world: World) -> None:
    draft = world.drafted()
    before = world.olivia.proposal(draft["proposal_id"])
    name = world.worker_2.suggest(draft["proposal_id"], 1, {"cohort": B})
    assert world.worker_2.suggest(draft["proposal_id"], 1, {"cohort": B}) == name
    assert world.olivia.proposal(draft["proposal_id"]) == before
    assert [notice["kind"] for notice in world.olivia.notices()] == ["draft", "suggestion"]
    assert world.olivia.history(draft["proposal_id"])["suggestions"] == [
        {**name, "version": 1, "suggested_by": "worker-2", "changes": {"cohort": B}}]
    world.olivia.revise(draft["proposal_id"], 1, {"cohort": B})
    assert refused(world.worker_2.suggest, draft["proposal_id"], 1, {"cohort": B}) == "stale_version"


def test_only_the_owner_revises_and_a_version_never_changes(world: World) -> None:
    draft = world.drafted()
    name = draft["proposal_id"]
    assert refused(world.mallory.revise, name, 1, {"cohort": B}) == "proposal_unavailable"
    assert refused(world.olivia.revise, name, 1, {"cohort": "production"}) == "cohort_not_allowed"
    assert refused(world.olivia.revise, name, 1, {"owner": "mallory"}) == "invalid_request"
    assert refused(world.olivia.revise, name, 1, {}) == "invalid_request"
    told = world.olivia.revise(name, 1, {"cohort": B})
    assert world.olivia.revise(name, 1, {"cohort": B}) == told  # the answer was lost
    assert refused(world.olivia.revise, name, 1, {"rule": {**RULE, "requires": ["less"]}}) == "stale_version"
    shown = world.olivia.history(name)["versions"]
    assert shown[0]["record"]["payload"] == draft
    assert shown[1]["record"]["payload"] == {**draft, "version": 2, "scope": scope(B)}
    assert shown[0]["content_digest"] != shown[1]["content_digest"] == told["content_digest"]


# -- what runs is not what was drafted last -------------------------------


def test_what_runs_can_be_undone_after_an_edit_and_a_restart(world: World) -> None:
    v1 = world.active()
    name = v1["proposal_id"]
    world.olivia.revise(name, 1, {"rule": {**RULE, "requires": ["migration_evidence", "a_second_look"]}})
    assert runs(world) == ("pol_8", 1, [])
    world.restart()
    v2 = world.payload(name)
    assert v2["version"] == 2 and v2["base_policy_version"] == "pol_8"
    # The approval of version 1 is no approval of version 2, and is used up for version 1.
    for record in (world.event("x1", v2, prior_version="pol_8", policy_version="pol_9"),
                   world.event("x2", v1, prior_version="pol_8", policy_version="pol_9")):
        assert error(world.sarathi.receive(record)) in ("approval_missing", "stale_version")
    assert runs(world) == ("pol_8", 1, ["not_reconciled"])
    undone = world.undo("e2", v1)
    assert accepted(world.sarathi.receive(undone))
    world.restart()
    assert world.sarathi.receive(undone)["status"] == "duplicate"
    assert error(world.sarathi.receive(world.undo("e3", v1))) == "invalid_transition"
    assert runs(world) == ("pol_7", None, [])
    shown = world.olivia.history(name)
    assert (shown["status"], shown["record"]["payload"]["version"]) == ("draft", 2)
    assert [one["state"] for one in shown["activations"]] == ["rolled_back"]


def test_undoing_a_version_brings_back_the_one_before(world: World) -> None:
    v1 = world.active()
    world.olivia.revise(v1["proposal_id"], 1, {"expires_at": "2027-03-01T00:00:00.000000Z"})
    v2 = world.payload(v1["proposal_id"])
    assert accepted(world.olivia.receive(world.decision("d2", v2)))
    assert accepted(world.sarathi.receive(world.event(
        "e2", v2, decision_record_id="d2", prior_version="pol_8", policy_version="pol_9")))
    assert runs(world) == ("pol_9", 2, [])
    assert error(world.sarathi.receive(world.undo("e3", v1))) == "stale_version"
    world.sarathi.receive(world.observed("o1", v2, "pol_9"))
    assert accepted(world.sarathi.receive(world.undo(
        "e4", v2, decision_record_id="d2", prior_version="pol_9", policy_version="pol_8")))
    assert runs(world) == ("pol_8", 1, [])
    assert accepted(world.sarathi.receive(world.undo("e5", v1)))
    assert runs(world) == ("pol_7", None, [])


def test_what_is_retired_is_over(world: World) -> None:
    draft = world.active()
    assert accepted(world.sarathi.receive(world.event(
        "e2", draft, "retired", prior_version="pol_8", policy_version="pol_9")))
    assert runs(world) == ("pol_9", None, [])
    shown = world.olivia.proposal(draft["proposal_id"])
    assert not shown["open"] and world.generate() == {"created": False, "proposal_id": None}


# -- an approval is for one base ------------------------------------------


def test_an_approval_ends_when_another_policy_is_in_force(world: World) -> None:
    draft = world.drafted()
    name = draft["proposal_id"]
    assert accepted(world.olivia.receive(world.decision("d1", draft)))
    assert accepted(world.sarathi.receive(world.observed("o1", draft, "pol_9")))
    assert world.olivia.proposal(name)["status"] == "draft"
    assert [n["kind"] for n in world.sarathi.notices()] == ["approval_void"]
    moved = world.event("e1", draft, prior_version="pol_9", policy_version="pol_10")
    assert error(world.sarathi.receive(moved)) == "stale_policy_version"
    assert runs(world) == ("pol_9", None, ["not_reconciled"])
    assert world.olivia.history(name)["violations"][0]["code"] == "stale_policy_version"
    assert accepted(world.sarathi.receive(world.observed("o2", draft, "pol_9")))
    # Even with the old policy back, the old approval does not count.
    assert accepted(world.sarathi.receive(world.observed("o3", draft, "pol_7")))
    assert error(world.sarathi.receive(world.event("e2", draft))) == "approval_missing"
    assert accepted(world.sarathi.receive(world.observed("o4", draft, "pol_7")))
    assert accepted(world.olivia.receive(world.decision("d2", draft)))
    assert error(world.sarathi.receive(world.event("e3", draft))) == "approval_missing"  # by d1
    assert accepted(world.sarathi.receive(world.observed("o5", draft, "pol_7")))
    assert accepted(world.sarathi.receive(world.event("e4", draft, decision_record_id="d2")))


def test_an_activation_on_another_policy_ends_the_approval(world: World) -> None:
    draft = world.drafted()
    world.olivia.receive(world.decision("d1", draft))
    assert error(world.sarathi.receive(world.event("e1", draft, prior_version="pol_6"))) == "stale_policy_version"
    assert accepted(world.sarathi.receive(world.observed("o1", draft, "pol_7")))
    assert world.olivia.proposal(draft["proposal_id"])["status"] == "draft"
    assert error(world.sarathi.receive(world.event("e2", draft))) == "approval_missing"


def test_a_report_that_comes_after_expiry_is_kept_and_not_taken(world: World) -> None:
    draft = world.drafted()
    world.olivia.receive(world.decision("d1", draft))
    late = world.event("e1", draft)
    world.now += 31 * 86400
    assert error(world.sarathi.receive(late)) == "proposal_expired"
    assert runs(world) == ("pol_7", None, ["not_reconciled"])
    assert [one["code"] for one in world.olivia.history(draft["proposal_id"])["violations"]] == ["proposal_expired"]


def test_a_report_that_was_taken_in_time_is_still_known_after_expiry(world: World) -> None:
    draft = world.active()
    world.now += 31 * 86400
    world.restart()
    assert world.sarathi.receive(world.decision("x", draft))["error"] == "access_denied"
    told = world.olivia.history(draft["proposal_id"])["records"][1]["record"]
    assert world.sarathi.receive(told) == {"status": "duplicate", "prior": {"status": "accepted", "version": 1}}
    assert runs(world) == ("pol_8", 1, [])
    assert accepted(world.sarathi.receive(world.undo("e2", draft)))


# -- an approval is worth what its owner may do now -----------------------


def test_an_approval_ends_with_the_authority_of_its_owner(world: World) -> None:
    draft = world.drafted()
    world.olivia.receive(world.decision("d1", draft))
    world.configure(without=("olivia",))
    told = world.sarathi.proposal(draft["proposal_id"])
    assert (told["status"], told["open"]) == ("draft", True)
    assert ("approval_void", "authority_lost") in {(n["kind"], n["detail"]) for n in world.sarathi.notices()}
    world.configure()
    assert world.sarathi.proposal(draft["proposal_id"])["status"] == "draft"
    assert error(world.sarathi.receive(world.event("e1", draft))) == "approval_missing"
    assert accepted(world.sarathi.receive(world.observed("o1", draft, "pol_7")))
    assert accepted(world.olivia.receive(world.decision("d2", draft)))
    assert accepted(world.sarathi.receive(world.event("e2", draft, decision_record_id="d2")))


@pytest.mark.parametrize("olivia", ['capabilities = ["record_outcome"]', 'capabilities = []',
                                    'capabilities = ["decide_policy"]\npipelines = ["other"]'])
def test_an_activation_for_an_owner_who_may_not_decide_is_refused(world: World, olivia: str) -> None:
    """Nobody has asked NCP anything between the loss and the report."""
    draft = world.drafted()
    world.olivia.receive(world.decision("d1", draft))
    world.people["olivia"] = olivia
    world.configure()
    activated = world.event("e1", draft)
    assert error(world.sarathi.receive(activated)) == "authority_lost"
    assert runs(world) == ("pol_7", None, ["not_reconciled"])
    world.people["olivia"] = PEOPLE["olivia"]
    world.configure()
    assert error(world.sarathi.receive(activated)) == "authority_lost"  # its first answer
    assert accepted(world.sarathi.receive(world.observed("o1", draft, "pol_7")))
    assert runs(world) == ("pol_7", None, [])
    assert [one["code"] for one in world.olivia.history(draft["proposal_id"])["violations"]] == ["authority_lost"]


def test_what_runs_is_frozen_until_the_owner_is_back_and_has_undone_it(world: World) -> None:
    draft = world.active()
    world.configure(without=("olivia",))
    world.restart()
    assert runs(world) == ("pol_8", 1, ["authority_lost"])
    undone = world.undo("e2", draft)
    assert error(world.sarathi.receive(undone)) == "authority_lost"
    world.configure()
    assert "authority_lost" in runs(world)[2]
    assert [n["kind"] for n in world.olivia.notices()].count("execution_frozen") == 1
    assert accepted(world.sarathi.receive(undone))
    assert runs(world) == ("pol_7", None, [])


def test_evidence_and_authority_are_lost_apart_from_each_other(world: World) -> None:
    world.active()
    world.rita.review_incident("inc_r1", "revoke")
    assert runs(world) == ("pol_8", 1, ["evidence_lost"])
    world.configure(without=("olivia",))
    assert runs(world) == ("pol_8", 1, ["evidence_lost", "authority_lost"])


def test_a_configuration_that_cannot_be_read_takes_nothing_away(world: World) -> None:
    draft = world.active()
    sarathi = world.sarathi
    (world.root / ".ncp" / "config.toml").write_text("not toml [")
    assert refused(sarathi.execution, scope()) == "access_denied"
    world.configure()
    assert runs(world) == ("pol_8", 1, [])
    assert world.olivia.proposal(draft["proposal_id"])["status"] == "approved"


def test_a_recovery_that_sarathi_reports_freezes_until_the_owner_undoes_it(world: World) -> None:
    """Its own directory has lost the owner, and the one here has not."""
    draft = world.active()
    assert accepted(world.sarathi.receive(world.observed("o1", draft, "pol_7")))
    assert runs(world) == ("pol_8", 1, ["not_reconciled"])
    assert "unknown_policy_in_force" in {n["kind"] for n in world.olivia.notices()}
    assert accepted(world.sarathi.receive(world.undo("e2", draft)))
    assert runs(world) == ("pol_7", None, [])


# -- evidence, and reports that are refused -------------------------------


def test_lost_evidence_freezes_what_runs_until_it_is_undone(world: World) -> None:
    draft = world.active()
    world.rita.review_incident("inc_r1", "conflict", conflicts_with="inc_r2")
    assert runs(world) == ("pol_8", 1, ["evidence_lost"])
    assert {"execution_frozen", "evidence_lost"} <= {notice["kind"] for notice in world.olivia.notices()}
    for one in ("inc_r1", "inc_r2"):
        world.rita.review_incident(one, "confirm")
    # It could be approved anew. What runs is not started again by that.
    assert world.olivia.proposal(draft["proposal_id"])["eligible"]
    assert runs(world) == ("pol_8", 1, ["evidence_lost"])
    assert accepted(world.sarathi.receive(world.undo("e2", draft)))
    assert runs(world) == ("pol_7", None, [])


def test_evidence_that_expires_is_seen_without_a_message(world: World) -> None:
    world.counterexample()
    world.confirmed("r1", "r2", "r3")
    world.rita.review_incident("inc_r1", "confirm", valid_until=world.iso(3600))
    draft = world.payload(world.generate()["proposal_id"])
    world.olivia.receive(world.decision("d1", draft))
    world.sarathi.receive(world.event("e1", draft))
    assert runs(world) == ("pol_8", 1, [])
    world.now += 3601
    assert runs(world) == ("pol_8", 1, ["evidence_lost"])


def test_a_refused_report_freezes_until_sarathi_has_looked(world: World) -> None:
    draft = world.drafted()
    world.olivia.receive(world.decision("d1", draft))
    world.rita.review_incident("inc_r1", "revoke")
    claimed = world.event("e1", draft, note="ghp_" + "a" * 36)
    assert error(world.sarathi.receive(claimed)) == "evidence_ineligible"
    assert runs(world) == ("pol_7", None, ["not_reconciled"])
    assert world.sarathi.execution(scope())["reported_version"] == "pol_8"
    notices = [n["kind"] for n in world.olivia.notices()]
    assert error(world.sarathi.receive(claimed)) == "evidence_ineligible"  # says nothing new
    assert [n["kind"] for n in world.olivia.notices()] == notices and notices.count("report_refused") == 1
    (violation,) = world.olivia.history(draft["proposal_id"])["violations"]
    assert violation["code"] == "evidence_ineligible" and violation["reported_version"] == "pol_8"
    assert "ghp_" not in json.dumps(everything(world), default=str)
    # It is running after all. That is known now, and stays frozen.
    assert accepted(world.sarathi.receive(world.observed("o1", draft, "pol_8")))
    assert runs(world) == ("pol_7", None, ["not_reconciled"])
    assert accepted(world.sarathi.receive(world.observed("o2", draft, "pol_7")))
    assert runs(world) == ("pol_7", None, [])
    # A late repeat of the old report does not freeze it again.
    world.sarathi.receive(claimed)
    assert runs(world) == ("pol_7", None, [])


def test_only_looking_or_going_back_ends_a_freeze(world: World) -> None:
    draft = world.drafted()
    world.olivia.receive(world.decision("d1", draft))
    assert error(world.sarathi.receive(world.event("e0", draft, decision_record_id="d9"))) == "approval_missing"
    good = world.event("e1", draft)
    assert error(world.sarathi.receive(good)) == "not_reconciled"
    world.restart()
    assert runs(world) == ("pol_7", None, ["not_reconciled"])
    assert accepted(world.sarathi.receive(world.observed("o1", draft, "pol_7")))
    # Sarathi has looked since. That report is of before, and does not become true now.
    assert error(world.sarathi.receive(good)) == "not_reconciled"
    assert runs(world) == ("pol_7", None, [])
    assert accepted(world.sarathi.receive(world.event("e2", draft)))
    assert error(world.sarathi.receive(world.event(
        "e3", draft, decision_record_id="d9", prior_version="pol_8", policy_version="pol_9"))) == "stale_policy_version"
    retired = world.event("e4", draft, "retired", prior_version="pol_8", policy_version="pol_10")
    assert error(world.sarathi.receive(retired)) == "not_reconciled"
    assert runs(world) == ("pol_8", 1, ["not_reconciled"])
    assert accepted(world.sarathi.receive(world.undo("e5", draft)))
    assert runs(world) == ("pol_7", None, [])


def test_a_report_that_cannot_be_read_freezes_too(world: World) -> None:
    draft = world.active()
    broken = {**world.undo("e2", draft), "schema_version": 2}
    assert error(world.olivia.receive(broken)) == "access_denied"
    assert runs(world) == ("pol_8", 1, [])
    assert error(world.sarathi.receive(broken)) == "unsupported_major_version"
    assert runs(world) == ("pol_8", 1, ["not_reconciled"])
    assert accepted(world.sarathi.receive(world.observed("o1", draft, "pol_8")))
    assert runs(world) == ("pol_8", 1, [])
    without = copy.deepcopy(broken)
    del without["payload"]["scope"]
    world.sarathi.receive(without)
    assert [n["kind"] for n in world.olivia.notices()].count("report_refused") == 2
    for junk in (None, [], "x", {"kind": "policy_event"}, {"kind": "policy_event", "payload": {1, 2}}):
        assert world.sarathi.receive(junk)["status"] == "rejected"


def test_a_policy_that_sarathi_changed_by_itself_is_taken_over(world: World) -> None:
    draft = world.drafted()
    assert accepted(world.sarathi.receive(world.observed("o1", draft, "pol_9")))
    assert runs(world) == ("pol_9", None, [])
    assert error(world.olivia.receive(world.decision("d1", draft))) == "stale_policy_version"
    world.olivia.revise(draft["proposal_id"], 1, {"rule": RULE})
    v2 = world.payload(draft["proposal_id"])
    assert v2["base_policy_version"] == v2["rollback_version"] == "pol_9"
    assert accepted(world.olivia.receive(world.decision("d2", v2)))


def test_an_outage_of_the_evidence_stops_work_and_not_a_rollback(make: Make) -> None:
    down = False

    def states(refs: Any) -> dict[str, str]:
        if down:
            raise OSError("gone")
        return {}

    world = make(evidence=states)
    draft = world.active()
    down = True
    assert refused(world.sarathi.execution, scope()) == "evidence_unavailable"
    assert refused(world.generate, root_cause="another_cause") == "evidence_unavailable"
    assert world.olivia.history(draft["proposal_id"])["versions"]
    down = False
    assert runs(world) == ("pol_8", 1, [])  # An outage is no loss of evidence.
    down = True
    assert accepted(world.sarathi.receive(world.undo("e2", draft)))
    down = False
    assert runs(world) == ("pol_7", None, [])


def test_a_fact_that_is_withdrawn_takes_the_incident_with_it(store_settings: Callable[[], str], tmp_path: Path) -> None:
    extra = ('verified_findings = true\n[intelligence]\nenabled = true\nworkspace_id = "w1"\nproject_id = "demo"\n'
             f'[policy]\nenabled = true\ngenerate = true\nowner = "olivia"\ncohorts = ["{A}"]\n{store_settings()}')
    repository = Repository(tmp_path / "payments", extra=extra, principals={
        name: more for name, more in PEOPLE.items() if name != "rita"})
    facts = [repository.publish(f"Deployment {n} had no migration evidence.", paths=[f"deploy/{n}.toml"],
                                symbols=[], evidence=[{"kind": "test", "ref": f"tests/test_{n}.py"}]) for n in range(3)]
    config = load_config(cwd=repository.root)
    service = PolicyService(config, repository.store, clock=lambda: NOW, evidence=lifecycle_evidence(
        repository.service, "rita", lambda: REV_1))
    reporter, reviewer = service.connect("worker-1"), service.connect("rita")
    for n, fact in enumerate(facts):
        reporter.report_incident(incident(f"inc_r{n}", f"r{n}", evidence_refs=[fact, "log_1"]))
        assert reviewer.review_incident(f"inc_r{n}", "confirm")["independent"] == n + 1
    name = reporter.generate(GROUP, cohort=A, base_policy_version="pol_7")["proposal_id"]
    sarathi = service.connect("sarathi")
    assert sarathi.proposal(name)["eligible"]
    repository.review().revoke(facts[0])
    assert not sarathi.proposal(name)["eligible"]
    (lost,) = [n for n in sarathi.history(name)["incidents"] if n["not_counted"]]
    assert lost["incident_id"] == "inc_r0" and lost["not_counted"].startswith("evidence_")


# -- turning it off -------------------------------------------------------


def test_rollback_rehearsal(world: World) -> None:
    """Generation is turned off while a policy runs: everything can still be read, decided and undone."""
    draft = world.active()
    before = world.olivia.history(draft["proposal_id"])
    world.configure(generate=False)
    world.restart()
    assert world.olivia.history(draft["proposal_id"]) == before
    world.confirmed("x1", "x2", "x3", root_cause="another_cause")
    assert refused(world.generate, root_cause="another_cause") == "generation_disabled"
    assert world.generate()["proposal_id"] == draft["proposal_id"]
    assert accepted(world.sarathi.receive(world.undo("e2", draft)))
    assert runs(world) == ("pol_7", None, [])
    after = world.olivia.history(draft["proposal_id"])
    assert after["versions"] == before["versions"] and after["records"][:2] == before["records"]


def test_it_is_off_by_default(tmp_path: Path) -> None:
    (tmp_path / ".ncp").mkdir()
    (tmp_path / ".ncp" / "config.toml").write_text(
        f'[intelligence]\nworkspace_id = "w1"\nproject_id = "demo"\n[principals.a]\nagent_id = "a"\n'
        f'token_sha256 = "{hash_token("a")}"\n')
    config = load_config(cwd=tmp_path)
    assert not config.policy.enabled and not config.policy.generate and config.policy.threshold == 3
    assert refused(PolicyService, config, None) == "policy_disabled"


def test_the_old_improvement_history_is_left_alone(world: World) -> None:
    problem = world.store.upsert_improvement_problem(ImprovementProblem(
        problem_id="p1", scope="deploy.md", name="Migration evidence is missing.", opened_at=NOW))
    attempt = world.store.record_improvement_attempt(ImprovementAttempt(
        attempt_id="a1", problem_id=problem.problem_id, kind="manual", what="Ask for it.", created_at=NOW))
    world.active()
    world.restart()
    assert [one.attempt_id for one in world.store.list_improvement_attempts()] == [attempt.attempt_id]
    assert world.store.get_improvement_attempt(attempt.attempt_id) == attempt
