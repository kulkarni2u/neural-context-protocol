"""What the fixtures of ``proposal.v1``, ``decision.v1`` and ``policy_event.v1`` say, asked of the real service.

``python tests/policy/policy_scenarios.py`` writes them, with the schemas and the
manifest. The tests run the same steps on both stores and compare. Everything in
them is made up, and nothing is deployed anywhere.
"""

from __future__ import annotations

import copy
import json
import sys
import tempfile
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parents[1] / "lifecycle"))

from finding_scenarios import FIXTURES, _dump, write_manifest  # noqa: E402

from ncp.config import load_config  # noqa: E402
from ncp.intelligence.records import PROPOSAL_DIGEST, Proposal, content_digest  # noqa: E402
from ncp.policy import PolicyService, PolicySession  # noqa: E402
from ncp.policy.evidence import Evidence  # noqa: E402
from ncp.principals import hash_token  # noqa: E402
from ncp.stores.factory import create_store  # noqa: E402

NOW = datetime.fromisoformat("2027-01-02T10:00:00Z").timestamp()
# The token of each is the name.
PEOPLE = {
    "worker-1": 'capabilities = ["record_outcome"]', "worker-2": 'capabilities = ["record_outcome"]',
    "rita": 'capabilities = ["verify"]', "olivia": 'capabilities = ["decide_policy"]',
    "sarathi": 'capabilities = ["report_policy"]', "mallory": 'capabilities = ["decide_policy"]',
    "admin": 'capabilities = ["admin"]'}
GROUP = {"root_cause": "migration_evidence_missing", "workflow": "deploy", "environment": "staging",
         "evidence_revision": "checklist_3"}
RULE: dict[str, Any] = {
    "rule_id": "require_migration_evidence",
    "text": "A staging schema change needs migration evidence before it is deployed.",
    "applies_when": [{"field": "environment", "equals": "staging"}, {"field": "change_kind", "equals": "schema_change"}],
    "requires": ["migration_evidence"]}
EXCEPTION: dict[str, Any] = {
    "exception_id": "documentation_only", "text": "A change to documentation alone needs none.",
    "applies_when": [{"field": "change_kind", "equals": "documentation_only"}], "evidence_refs": ["ev_doc1"]}
A, B = "synthetic-a", "synthetic-b"


def scope(cohort: str = A) -> dict[str, str]:
    return {"workspace_id": "w1", "project_id": "demo", "workflow": "deploy", "environment": "staging", "cohort": cohort}


def incident(name: str, run: str, **more: Any) -> dict[str, Any]:
    told = {"incident_id": name, "origin_run_id": run, **GROUP, "evidence_refs": [f"ev_{name}"], **more}
    return told if "rule_state" in told else {"correction": RULE, **told}


class World:
    """One project on disk with a store, and the time it is there."""

    def __init__(self, root: Path, extra: str = "", *, people: dict[str, str] | None = None, policy: str = "",
                 evidence: Evidence | None = None) -> None:
        self.root, self.extra, self.evidence, self.now = root, extra, evidence, NOW
        self.people = {**PEOPLE, **(people or {})}
        self.configure(policy)
        self.restart()

    def configure(self, policy: str = "", *, generate: bool = True, without: tuple[str, ...] = ()) -> None:
        (self.root / ".ncp").mkdir(parents=True, exist_ok=True)
        (self.root / ".ncp" / "config.toml").write_text(
            '[embedding]\nenabled = false\n[intelligence]\nworkspace_id = "w1"\nproject_id = "demo"\n'
            f'[policy]\nenabled = true\ngenerate = {str(generate).lower()}\nowner = "olivia"\n'
            f'cohorts = ["{A}", "{B}"]\n{policy}\n{self.extra}\n' + "".join(
                f'[principals.{name}]\nagent_id = "{name}"\ntoken_sha256 = "{hash_token(name)}"\n{more}\n'
                for name, more in self.people.items() if name not in without))

    def restart(self) -> None:
        """Another process, as far as memory is concerned."""
        config = load_config(cwd=self.root)
        self.store = create_store(config)
        self.service = PolicyService(config, self.store, evidence=self.evidence, clock=lambda: self.now)

    def __getattr__(self, name: str) -> PolicySession:
        """``world.olivia``, ``world.worker_1``."""
        if name.replace("_", "-") not in self.__dict__.get("people", ()):
            raise AttributeError(name)
        return self.service.connect(name.replace("_", "-"))

    # -- whole steps -------------------------------------------------------

    def confirmed(self, *runs: str, **more: Any) -> None:
        for run in runs:
            self.worker_1.report_incident(incident(f"inc_{run}", run, **more))
            self.rita.review_incident(f"inc_{run}", "confirm")

    def counterexample(self) -> None:
        self.confirmed("doc1", rule_state="not_needed", exception=EXCEPTION, evidence_refs=["ev_doc1"])

    def generate(self, who: PolicySession | None = None, *, cohort: str = A, base: str = "pol_7",
                 **group: str) -> dict[str, Any]:
        return (who or self.worker_1).generate({**GROUP, **group}, cohort=cohort, base_policy_version=base)

    def drafted(self) -> dict[str, Any]:
        """The payload of a first version."""
        self.counterexample()
        self.confirmed("r1", "r2", "r3")
        return self.payload(self.generate()["proposal_id"])

    def payload(self, proposal_id: str) -> dict[str, Any]:
        return self.olivia.proposal(proposal_id)["record"]["payload"]

    def iso(self, after: float = 0) -> str:
        return datetime.fromtimestamp(self.now + after).astimezone().astimezone(
            tz=datetime.fromisoformat("2027-01-01T00:00:00Z").tzinfo).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    def _record(self, kind: str, record_id: str, draft: dict[str, Any], told: dict[str, Any], more: dict[str, Any]
                ) -> dict[str, Any]:
        envelope = {key: more.pop(key) for key in ("workspace_id", "project_id", "pipeline_id", "schema_version", "run_id")
                    if key in more}
        return {"kind": kind, "schema_version": 1, "record_id": record_id, "workspace_id": "w1", "project_id": "demo",
                "pipeline_id": "demo:policy", "task_id": "policy", "run_id": "s1", "occurred_at": self.iso(), **envelope,
                "payload": {
                    "proposal_id": draft["proposal_id"], "version": draft["version"],
                    "content_digest": content_digest(Proposal.model_validate_json(json.dumps(draft))),
                    "scope": draft["scope"], **told, **more}}

    def decision(self, record_id: str, draft: dict[str, Any], decision: str = "approve", **more: Any) -> dict[str, Any]:
        return self._record("decision", record_id, draft, {
            "replay_id": f"replay_{draft['version']}", "actor": "olivia", "decision": decision,
            "decision_time": self.iso(), "prior_version": draft["base_policy_version"]}, more)

    def event(self, record_id: str, draft: dict[str, Any], event: str = "activated", **more: Any) -> dict[str, Any]:
        return self._record("policy_event", record_id, draft, {
            "event": event, "decision_record_id": "d1", "actor": "olivia", "event_time": self.iso(),
            "prior_version": "pol_7", "policy_version": "pol_8", **more}, {
                key: more.pop(key) for key in tuple(more) if key in ("workspace_id", "project_id", "pipeline_id")})

    def undo(self, record_id: str, draft: dict[str, Any], **more: Any) -> dict[str, Any]:
        return self.event(record_id, draft, "rolled_back", **{"prior_version": "pol_8", "policy_version": "pol_7", **more})

    def observed(self, record_id: str, draft: dict[str, Any], found: str) -> dict[str, Any]:
        return self.event(record_id, draft, "observed", decision_record_id=None, actor=None, policy_version=found)

    def active(self) -> dict[str, Any]:
        """A first version that was approved and runs."""
        draft = self.drafted()
        assert self.olivia.receive(self.decision("d1", draft)) == {"status": "accepted", "version": 1}
        assert self.sarathi.receive(self.event("e1", draft)) == {"status": "accepted", "version": 1}
        return draft


class Story:
    def __init__(self, world: World) -> None:
        self.world = world
        self.steps: list[dict[str, Any]] = []

    def call(self, name: str, about: str, who: str, method: str, *given: Any, **named: Any) -> Any:
        self.world.now += 60
        answer = getattr(self.world.service.connect(who), method)(*given, **named)
        self.steps.append(copy.deepcopy({"name": name, "about": about, "principal": who, "call": method,
                                         "given": [*given, *([named] if named else [])], "answer": answer}))
        return answer

    def happened(self, name: str, about: str, told: dict[str, Any], *, verdict: str | None = "confirm") -> None:
        """An incident is handed in, and a reviewer says something about it."""
        answer = self.call(name, about, "worker-1", "report_incident", told)
        if verdict is not None:
            answer = self.call(f"{name}_{verdict}", "A reviewer, who did not report it.", "rita", "review_incident",
                               told["incident_id"], verdict)
        del answer

    def send(self, name: str, about: str, who: str, record: dict[str, Any], *, cohort: str = A) -> dict[str, Any]:
        """A record, the answer, and what is in force after it."""
        answer = self.call(name, about, who, "receive", record)
        self.steps[-1]["then"] = self.world.sarathi.execution(scope(cohort))
        return answer


def policy_change(world: World) -> dict[str, Any]:
    """F06."""
    story, ask = Story(world), {"cohort": A, "base_policy_version": "pol_7"}
    story.happened("r1", "A staging schema change was deployed without migration evidence. Once confirmed, it counts.",
                   incident("inc_r1", "r1"))
    for n, name in enumerate(("inc_r1", "inc_r1_again", "inc_r1_once_more"), 1):
        story.happened(f"r1_retry_{n}", "r1 is tried again. origin_run_id stays r1, so it counts once, under any id.",
                       incident(name, "r1"))
    story.happened("r1_mirror", "A chat message about r1 is no incident of its own.",
                   incident("inc_chat", "r9", mirror_of="inc_r1"))
    story.happened("mirror_of_unknown", "Nor is one about an incident that NCP does not know.",
                   incident("inc_chat_2", "r10", mirror_of="inc_r0"))
    story.happened("r2", "A second, independent deployment.", incident("inc_r2", "r2"))
    story.call("two_are_not_enough", "Two independent incidents give no draft.", "worker-1", "generate", GROUP, **ask)
    story.happened("rule_did_not_run", "The rule was there and its check did not run. That is a defect in code, and no "
                   "reason for a rule.", incident("inc_bug", "r5", rule_state="not_enforced"))
    story.happened("unverified", "Nobody has confirmed this one.", incident("inc_maybe", "r6"), verdict=None)
    story.happened("counterexample", "A change to documentation alone was deployed without migration evidence, and that "
                   "was right.", incident("inc_doc1", "r7", rule_state="not_needed", exception=EXCEPTION,
                                          evidence_refs=["ev_doc1"]))
    story.happened("r3", "The third independent deployment.", incident("inc_r3", "r3"))
    name = story.call("one_draft", "Three independent incidents give one draft.", "worker-1", "generate", GROUP, **ask)[
        "proposal_id"]
    story.call("second_worker", "A second worker with the same incidents gets the id of that draft.", "worker-2",
               "generate", GROUP, **ask)
    story.happened("r4", "A fourth incident names the draft, and makes no other version.", incident("inc_r4", "r4"))
    v1 = story.call("proposal_v1", "What Sarathi replays and shows to the owner.", "sarathi", "proposal", name)["record"][
        "payload"]
    d1 = world.decision("d1", v1)
    story.send("approve_v1", "The owner approves version 1 after a replay. Nothing is activated by that.", "olivia", d1)
    story.send("approve_v1_retry", "The answer was lost, and the decision is sent again.", "olivia", d1)
    story.send("approve_v1_by_service", "Sarathi cannot decide, nor repeat what the owner has decided.", "sarathi", d1)
    story.send("d1_says_something_else", "The same record_id with another decision is set aside.", "olivia",
               world.decision("d1", v1, "reject"))
    story.send("activate_v1", "Sarathi activated it for the synthetic cohort.", "sarathi", world.event("e1", v1))
    story.call("edit_scope", "The owner edits the cohort. That makes version 2, and version 1 runs on.", "olivia",
               "revise", name, 1, {"cohort": B})
    v2 = story.call("proposal_v2", "A draft again, and no approval of version 1 counts for it.", "sarathi", "proposal",
                    name)["record"]["payload"]
    world.restart()
    undone = world.undo("e2", v1)
    story.send("roll_back_v1", "After a restart. Version 1 is not the latest, but it is what runs, so it can be undone.",
               "sarathi", undone)
    story.send("roll_back_v1_retry", "The same report again undoes nothing twice.", "sarathi", undone)
    story.send("roll_back_v1_twice", "Another report of it is refused. The policy that it names is in force already, so "
               "nothing is frozen.", "sarathi", world.undo("e3", v1))
    story.send("activate_v2_unapproved", "The approval of version 1 does not count for version 2. Sarathi may have "
               "activated it all the same, so that cohort is frozen.", "sarathi", world.event("e4", v2), cohort=B)
    story.send("reconcile", "Sarathi has looked: the policy before is in force. Now that cohort may run again.",
               "sarathi", world.observed("e5", v2, "pol_7"), cohort=B)
    story.send("approve_v2_old_replay", "That replay was of version 1.", "olivia",
               world.decision("d3", v2, replay_id="replay_1"), cohort=B)
    story.send("approve_v2", "A new replay and a new approval.", "olivia", world.decision("d2", v2), cohort=B)
    story.send("activate_v2", "Now it can be activated.", "sarathi", world.event("e6", v2, decision_record_id="d2"),
               cohort=B)
    story.call("r1_withdrawn", "A reviewer withdraws inc_r1, which is one of the four that version 2 rests on.", "rita",
               "review_incident", "inc_r1", "revoke")
    story.call("three_are_left", "Three of them still count, so it runs on.", "sarathi", "execution", scope(B))
    story.call("r2_withdrawn", "With r2 gone as well, two are left. That r1 was reported under other ids does not help: "
               "the owner has approved these four.", "rita", "review_incident", "inc_r2", "revoke")
    story.call("evidence_lost", "The policy is still in force, and nothing may run under it.", "sarathi", "execution",
               scope(B))
    story.call("told", "What Sarathi is told. It does not depend on this: the answer before says the same.", "sarathi",
               "notices")
    story.send("roll_back_v2", "The policy before is back, and the cohort may run again.", "sarathi",
               world.undo("e7", v2, decision_record_id="d2"), cohort=B)
    world.configure(generate=False)
    world.restart()
    told = story.call("generation_off", "No more drafts. Everything that was said can still be read.", "olivia", "history",
                      name)
    assert len(told["versions"]) == 2
    return {"scenario": "F06", "about": "Three independent incidents give one draft. An approval is for one exact version, "
            "and what runs is not what was drafted last.", "threshold": 3, "steps": story.steps}


# name -> what came before, in words; what does it; who sends; the record.
Case = tuple[str, Callable[[World, dict[str, Any]], Any], str, Callable[[World, dict[str, Any]], dict[str, Any]]]


def _approve(world: World, draft: dict[str, Any]) -> None:
    assert world.olivia.receive(world.decision("d1", draft))["status"] == "accepted"


def _run(world: World, draft: dict[str, Any]) -> None:
    _approve(world, draft)
    assert world.sarathi.receive(world.event("e1", draft))["status"] == "accepted"


def _nothing(world: World, draft: dict[str, Any]) -> None:
    pass


def _withdraw(world: World, draft: dict[str, Any]) -> None:
    world.rita.review_incident("inc_r1", "revoke")


def _later(world: World, draft: dict[str, Any]) -> None:
    world.now += 31 * 86400


def _both(*steps: Callable[[World, dict[str, Any]], Any]) -> Callable[[World, dict[str, Any]], Any]:
    return lambda world, draft: [step(world, draft) for step in steps]


def _drift(world: World, draft: dict[str, Any]) -> None:
    assert world.sarathi.receive(world.observed("o1", draft, "pol_9"))["status"] == "accepted"


def _refused(world: World, draft: dict[str, Any]) -> None:
    told = world.sarathi.receive(world.event("e0", draft, decision_record_id="d9"))
    assert told == {"status": "rejected", "error": "approval_missing"}


DRAFT, APPROVED, RUNS = "a draft", "version 1 is approved by d1", "version 1 is approved by d1 and activated by e1 as pol_8"
CASES: dict[str, Case] = {
    "another_workspace": (DRAFT, _nothing, "olivia", lambda w, d: w.decision("d1", d, workspace_id="w2")),
    "another_pipeline": (DRAFT, _nothing, "olivia", lambda w, d: w.decision("d1", d, pipeline_id="payments:PAY-1")),
    "scope_in_payload_differs": (DRAFT, _nothing, "olivia", lambda w, d: w.decision("d1", d, scope=scope(B))),
    "major_version_2": (DRAFT, _nothing, "olivia", lambda w, d: w.decision("d1", d, schema_version=2)),
    "proposal_handed_in": (DRAFT, _nothing, "olivia", lambda w, d: w.olivia.proposal(d["proposal_id"])["record"]),
    "approve_without_replay": (DRAFT, _nothing, "olivia", lambda w, d: w.decision("d1", d, replay_id=None)),
    "activation_sent_as_decision": (DRAFT, _nothing, "olivia", lambda w, d: w.decision("d1", d, "activated")),
    "decision_by_the_service": (DRAFT, _nothing, "sarathi", lambda w, d: w.decision("d1", d)),
    "decision_by_an_admin": (DRAFT, _nothing, "admin", lambda w, d: w.decision("d1", d)),
    "decision_by_another_owner": (DRAFT, _nothing, "mallory", lambda w, d: w.decision("d1", d, actor="mallory")),
    "forged_actor": (DRAFT, _nothing, "olivia", lambda w, d: w.decision("d1", d, actor="somebody")),
    "repeat_by_another_owner": (APPROVED, _approve, "mallory", lambda w, d: w.decision("d1", d)),
    "repeat_by_the_service": (APPROVED, _approve, "sarathi", lambda w, d: w.decision("d1", d)),
    "digest_of_something_else": (DRAFT, _nothing, "olivia", lambda w, d: w.decision("d1", d, content_digest="0" * 64)),
    "version_that_is_not_there": (DRAFT, _nothing, "olivia", lambda w, d: w.decision("d1", d, version=2)),
    "unknown_proposal": (DRAFT, _nothing, "olivia", lambda w, d: w.decision("d1", d, proposal_id="prop_9")),
    "too_late": ("31 days later", _later, "olivia", lambda w, d: w.decision("d1", d)),
    "policy_moved_on": (DRAFT, _nothing, "olivia", lambda w, d: w.decision("d1", d, prior_version="pol_6")),
    "evidence_revoked": ("inc_r1 is revoked", _withdraw, "olivia", lambda w, d: w.decision("d1", d)),
    "approve_after_reject": ("version 1 is rejected by d0", lambda w, d: w.olivia.receive(w.decision("d0", d, "reject")),
                             "olivia", lambda w, d: w.decision("d1", d)),
    "additive_field_is_no_authority": (DRAFT, _nothing, "olivia", lambda w, d: w.decision("d1", d, auto_activate=True)),
    "activate_a_draft": (DRAFT, _nothing, "sarathi", lambda w, d: w.event("e1", d)),
    "activation_by_the_owner": (APPROVED, _approve, "olivia", lambda w, d: w.event("e1", d)),
    "activation_names_another_actor": (APPROVED, _approve, "sarathi", lambda w, d: w.event("e1", d, actor="mallory")),
    "activation_names_the_service": (APPROVED, _approve, "sarathi", lambda w, d: w.event("e1", d, actor="sarathi")),
    "activate_with_another_approval": (APPROVED, _approve, "sarathi",
                                       lambda w, d: w.event("e1", d, decision_record_id="d9")),
    "activate_over_another_policy": (APPROVED, _approve, "sarathi", lambda w, d: w.event("e1", d, prior_version="pol_6")),
    "activate_what_is_there": (APPROVED, _approve, "sarathi", lambda w, d: w.event("e1", d, policy_version="pol_7")),
    "activate_after_expiry": (f"{APPROVED}, 31 days ago", _both(_approve, _later), "sarathi", lambda w, d: w.event("e1", d)),
    "activation_reported_after_expiry": (
        f"{APPROVED}; the event says that it was in time, and comes 31 days later", _both(_approve, _later), "sarathi",
        lambda w, d: w.event("e1", d, event_time=d["expires_at"].replace("-02-01T", "-01-03T"))),
    "activate_over_a_policy_that_was_not_reviewed": (
        f"{APPROVED}, then pol_9 is observed", _both(_approve, _drift), "sarathi",
        lambda w, d: w.event("e1", d, prior_version="pol_9", policy_version="pol_10")),
    "activate_before_it_is_reconciled": (
        f"{APPROVED}, then the activation e0 is refused", _both(_approve, _refused), "sarathi", lambda w, d: w.event("e1", d)),
    "roll_back_before_it_is_reconciled": (
        f"{RUNS}, then the activation e0 is refused", _both(_run, lambda w, d: w.sarathi.receive(
            w.event("e0", d, decision_record_id="d9", prior_version="pol_8", policy_version="pol_9"))), "sarathi",
        lambda w, d: w.undo("e2", d)),
    "retire_before_it_is_reconciled": (
        f"{RUNS}, then the activation e0 is refused", _both(_run, lambda w, d: w.sarathi.receive(
            w.event("e0", d, decision_record_id="d9", prior_version="pol_8", policy_version="pol_9"))), "sarathi",
        lambda w, d: w.event("e2", d, "retired", prior_version="pol_8", policy_version="pol_10")),
    "activate_when_evidence_is_gone": (f"{APPROVED}, then inc_r1 is revoked", _both(_approve, _withdraw), "sarathi",
                                       lambda w, d: w.event("e1", d)),
    "activate_twice": (RUNS, _run, "sarathi", lambda w, d: w.event("e2", d, prior_version="pol_8", policy_version="pol_9")),
    "roll_back_what_does_not_run": (APPROVED, _approve, "sarathi", lambda w, d: w.undo("e1", d)),
    "roll_back_to_something_else": (RUNS, _run, "sarathi", lambda w, d: w.undo("e2", d, policy_version="pol_6")),
    "roll_back_from_something_else": (RUNS, _run, "sarathi", lambda w, d: w.undo("e2", d, prior_version="pol_9")),
    "roll_back_with_another_approval": (RUNS, _run, "sarathi", lambda w, d: w.undo("e2", d, decision_record_id="d9")),
    "reject_what_runs": (RUNS, _run, "olivia", lambda w, d: w.decision("d2", d, "reject")),
}


def refusals(new: Callable[[str], World]) -> list[dict[str, Any]]:
    found = []
    for name, (given, prepare, who, record) in CASES.items():
        world = new(name)
        draft = world.drafted()
        prepare(world, draft)
        sent = record(world, draft)
        answer = world.service.connect(who).receive(sent)
        found.append({"name": name, "given": given, "principal": who, "record": sent, "answer": answer,
                      "then": world.sarathi.execution(scope())})
    return found


def digests(draft: dict[str, Any]) -> list[dict[str, Any]]:
    """Written out here with nothing of NCP: this is what the other side has to do as well."""
    hard = copy.deepcopy(draft)
    hard["rule"]["text"] = "Évidence \"required\" \\ 10\u202fMB \U0001f6a7 é\u2028\tend"
    return [{"name": name, "payload": payload, "canonical": json.dumps(
        [PROPOSAL_DIGEST, payload], sort_keys=True, separators=(",", ":"), ensure_ascii=True),
        "sha256": content_digest(Proposal.model_validate_json(json.dumps(payload)))}
        for name, payload in (("f06_version_1", draft), ("escapes_and_unicode", hard))]


def write() -> None:
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        (FIXTURES / "f06_policy_change.json").write_text(_dump(policy_change(World(root / "f06"))))
        (FIXTURES / "proposals.json").write_text(_dump({
            "digest": {"domain": PROPOSAL_DIGEST, "about": "SHA-256 of canonical, which is ASCII. Two spellings of é in "
                       "the second one stay two.", "vectors": digests(World(root / "digests").drafted())},
            "cases": refusals(lambda name: World(root / name))}))
    write_manifest(("proposal", "decision", "policy_event"), {"F06": "f06_policy_change.json"})


if __name__ == "__main__":
    write()
