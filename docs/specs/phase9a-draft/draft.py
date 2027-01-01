"""Phase 9A draft contract: shapes, a reference model of the rules, and the F06 examples made by running it.

Design material. Nothing in ``ncp`` imports it, and it changes nothing there. Ids, times and texts are made up.

  python docs/specs/phase9a-draft/draft.py           write the files beside this one
  python docs/specs/phase9a-draft/draft.py --check   fail if a file differs from what the model says
"""

from __future__ import annotations

import copy
import hashlib
import json
import sys
from pathlib import Path
from typing import Annotated, Any, Literal, Self

from pydantic import Field, ValidationError, field_validator, model_validator

from ncp.consistency.state import digest
from ncp.intelligence.records import Id, Name, Time, _Envelope, _Shape, is_a_time

HERE = Path(__file__).parent
DOMAIN = "ncp-policy-proposal/1"
THRESHOLD = 3
Text = Annotated[str, Field(min_length=1, max_length=2000)]
Version = Annotated[int, Field(ge=1, le=2**53 - 1)]
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


# -- shapes ---------------------------------------------------------------


def _sorted_once(ids: tuple[str, ...]) -> tuple[str, ...]:
    """A set has one spelling, so one content has one digest."""
    if list(ids) != sorted(set(ids)):
        raise ValueError("not sorted, or repeated")
    return ids


class Condition(_Shape):
    field: Name
    equals: Id


class Rule(_Shape):
    rule_id: Name
    text: Text
    applies_when: Annotated[tuple[Condition, ...], Field(min_length=1, max_length=20)]
    requires: Annotated[tuple[Name, ...], Field(min_length=1, max_length=20)]


class PolicyException(_Shape):
    exception_id: Name
    text: Text
    applies_when: Annotated[tuple[Condition, ...], Field(min_length=1, max_length=20)]
    # The counterexample that shows why it is needed.
    evidence_refs: Annotated[tuple[Id, ...], Field(min_length=1, max_length=50)]

    _once = field_validator("evidence_refs")(_sorted_once)


class Scope(_Shape):
    """Repeats workspace and project, because the digest covers the payload and not the envelope."""

    workspace_id: Id
    project_id: Id
    workflow: Name
    environment: Name
    cohort: Id


class Impact(_Shape):
    metric: Name
    direction: Literal["decrease", "increase", "unchanged"]


class Proposal(_Shape):
    """``proposal.v1``. Every field here is covered by the digest, and no field that is not here."""

    proposal_id: Id
    version: Version
    base_policy_version: Id
    rule: Rule
    exceptions: Annotated[tuple[PolicyException, ...], Field(max_length=20)]
    scope: Scope
    incident_ids: Annotated[tuple[Id, ...], Field(min_length=1, max_length=1000)]
    evidence_refs: Annotated[tuple[Id, ...], Field(min_length=1, max_length=1000)]
    owner: Id
    expires_at: Time
    expected_impact: Impact
    rollback_version: Id

    _once = field_validator("incident_ids", "evidence_refs")(_sorted_once)
    _time = field_validator("expires_at")(is_a_time)


class _About(_Shape):
    proposal_id: Id
    version: Version
    content_digest: Digest
    scope: Scope


class Decision(_About):
    """``decision.v1``: what the owner decided about one exact version. It activates nothing."""

    replay_id: Id | None
    actor: Id
    decision: Literal["approve", "request_revision", "reject"]
    decision_time: Time
    # The policy version that was in force when the owner decided.
    prior_version: Id

    _time = field_validator("decision_time")(is_a_time)

    @model_validator(mode="after")
    def _approval_rests_on_a_replay(self) -> Self:
        if self.decision == "approve" and self.replay_id is None:
            raise ValueError("approve needs replay_id")
        return self


class PolicyEvent(_About):
    """``policy_event.v1``: what Sarathi did with an approved version. NCP mirrors it."""

    event: Literal["activated", "rolled_back", "retired"]
    decision_record_id: Id
    actor: Id
    event_time: Time
    prior_version: Id
    policy_version: Id

    _time = field_validator("event_time")(is_a_time)


class ProposalRecord(_Envelope):
    kind: Literal["proposal"]
    payload: Proposal


class DecisionRecord(_Envelope):
    kind: Literal["decision"]
    payload: Decision


class PolicyEventRecord(_Envelope):
    kind: Literal["policy_event"]
    payload: PolicyEvent


KINDS: dict[str, Any] = {"proposal": ProposalRecord, "decision": DecisionRecord, "policy_event": PolicyEventRecord}


def canonical(payload: dict[str, Any]) -> str:
    """Written out here and not taken from ``ncp``: this is what the other side has to write as well."""
    return json.dumps([DOMAIN, payload], sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def content_digest(payload: dict[str, Any]) -> str:
    known = Proposal.model_validate_json(json.dumps(payload)).model_dump(mode="json")
    found = hashlib.sha256(canonical(known).encode("ascii")).hexdigest()
    assert found == digest(DOMAIN, known), "NCP's own digest() has to give the same"
    return found


# -- the rules, in memory ---------------------------------------------------


class Refused(Exception):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class Model:
    """One workspace. In NCP each public method is one transaction."""

    def __init__(self, scope: dict[str, str], *, owner: str, policy: str) -> None:
        self.scope, self.owner, self.policy, self.generating = scope, owner, policy, True
        self.incidents: dict[str, dict[str, Any]] = {}
        self.proposals: dict[str, list[dict[str, Any]]] = {}  # every version, never changed
        self.open: dict[tuple[str, ...], str] = {}  # the unique index: group -> the one open proposal
        self.status: dict[str, str] = {}
        self.records: dict[tuple[str, str], str] = {}
        self.replays: dict[str, str] = {}
        self.approved: dict[str, tuple[str, str]] = {}
        self.quarantined = 0

    # incidents

    def report(self, incident: dict[str, Any]) -> dict[str, Any]:
        self.incidents.setdefault(incident["incident_id"], {"state": "confirmed", "mirror_of": None, "rule_state": "missing", **incident})
        return self._answer(incident)

    def _group(self, incident: dict[str, Any]) -> tuple[str, ...]:
        return tuple(incident[k] for k in ("root_cause", "workflow", "environment", "evidence_revision"))

    def eligible(self, group: tuple[str, ...]) -> dict[str, str]:
        """origin run -> the incident that stands for it.

        A mirror never counts, whatever became of its original. Nor does anything but a confirmed missing rule.
        """
        found: dict[str, str] = {}
        for incident_id, incident in sorted(self.incidents.items()):
            if (incident["state"] == "confirmed" and incident["rule_state"] == "missing"
                    and incident["mirror_of"] is None and self._group(incident) == group):
                found.setdefault(incident["origin_run_id"], incident_id)
        return found

    def _answer(self, incident: dict[str, Any]) -> dict[str, Any]:
        known = self.incidents[incident["incident_id"]]
        if known["rule_state"] == "not_enforced":
            return {"route": "code_fix", "independent": 0, "proposal_id": None}
        group = self._group(known)
        return {"route": "proposal", "independent": len(self.eligible(group)), "proposal_id": self.open.get(group)}

    # proposals

    def generate(self, group: tuple[str, ...], content: dict[str, Any], name: str) -> dict[str, Any]:
        if group in self.open:  # Whoever comes second gets the one that is there.
            return {"created": False, "proposal_id": self.open[group]}
        origins = self.eligible(group)
        if not self.generating or len(origins) < THRESHOLD:
            return {"created": False, "proposal_id": None}
        ids = sorted(origins.values())
        payload = {"proposal_id": name, "version": 1, "base_policy_version": self.policy, **content, "scope": self.scope,
                   "incident_ids": ids, "evidence_refs": sorted(f"ev_{i}" for i in ids), "owner": self.owner,
                   "rollback_version": self.policy}
        self.open[group], self.proposals[name], self.status[name] = name, [payload], "draft"
        return {"created": True, "proposal_id": name}

    def revise(self, proposal_id: str, version: int, changes: dict[str, Any]) -> dict[str, Any]:
        latest = self.proposals[proposal_id][-1]
        if version != latest["version"]:
            raise Refused("stale_version")
        self.proposals[proposal_id].append({**copy.deepcopy(latest), **changes, "version": version + 1})
        self.status[proposal_id] = "draft"
        return self.proposals[proposal_id][-1]

    def eligibility(self, proposal_id: str) -> dict[str, Any]:
        latest = self.proposals[proposal_id][-1]
        standing = [i for i in latest["incident_ids"] if self.incidents[i]["state"] == "confirmed"]
        return {"proposal_id": proposal_id, "version": latest["version"], "eligible": len(standing) >= THRESHOLD,
                "reason": None if len(standing) >= THRESHOLD else "evidence_withdrawn", "standing": len(standing)}

    # decisions and events

    def receive(self, record: dict[str, Any], principal: str) -> dict[str, str]:
        kind = record.get("kind")
        if kind not in ("decision", "policy_event"):  # NCP writes proposals; nobody hands one in.
            return {"status": "rejected", "error": "unknown_kind"}
        if record.get("schema_version") != 1 or type(record.get("schema_version")) is not int:
            return {"status": "rejected", "error": "unsupported_major_version"}
        try:
            parsed = KINDS[kind].model_validate_json(json.dumps(record))
        except ValidationError:
            return {"status": "rejected", "error": "invalid_record"}
        known = parsed.model_dump(mode="json")
        key, said = (kind, parsed.record_id), digest("ncp-intelligence-record/1", known)
        if (known["workspace_id"], known["project_id"]) != (self.scope["workspace_id"], self.scope["project_id"]):
            return {"status": "rejected", "error": "scope_conflict"}
        if key in self.records:  # Before the state is looked at: a retry is answered as it was, whatever came after.
            if self.records[key] == said:
                return {"status": "duplicate"}
            self.quarantined += 1
            return {"status": "quarantined"}
        try:
            self._apply(kind, parsed.record_id, known["payload"], principal)
        except Refused as exc:
            return {"status": "rejected", "error": exc.code}
        self.records[key] = said
        return {"status": "accepted"}

    def _apply(self, kind: str, record_id: str, told: dict[str, Any], principal: str) -> None:
        versions = self.proposals.get(told["proposal_id"])
        if versions is None or principal not in (self.owner, "sarathi"):
            raise Refused("proposal_unavailable")  # Unknown and not yours look the same.
        latest = versions[-1]
        if told["version"] != latest["version"]:
            raise Refused("stale_version")
        if told["scope"] != latest["scope"]:
            raise Refused("scope_conflict")
        if told["content_digest"] != content_digest(latest):
            raise Refused("digest_mismatch")
        name, status = told["proposal_id"], self.status[told["proposal_id"]]
        if kind == "decision":
            if not told["actor"] == principal == latest["owner"]:
                raise Refused("actor_not_authorized")
            if status != "draft":
                raise Refused("invalid_transition")
            if told["decision"] == "approve":
                if told["decision_time"] >= latest["expires_at"]:
                    raise Refused("proposal_expired")
                if not self.eligibility(name)["eligible"]:
                    raise Refused("evidence_ineligible")
                if told["prior_version"] != latest["base_policy_version"]:
                    raise Refused("stale_policy_version")
                if self.replays.setdefault(told["replay_id"], told["content_digest"]) != told["content_digest"]:
                    raise Refused("replay_mismatch")
                self.approved[name] = (record_id, told["content_digest"])
            self.status[name] = {"approve": "approved", "request_revision": "revision_requested", "reject": "rejected"}[told["decision"]]
            return
        if told["event"] == "activated":
            # The digest binds the approval to these bytes: one for an earlier version counts for nothing here.
            if status != "approved" or self.approved.get(name) != (told["decision_record_id"], told["content_digest"]):
                raise Refused("approval_missing")
            if told["event_time"] >= latest["expires_at"]:
                raise Refused("proposal_expired")
            if not self.eligibility(name)["eligible"]:
                raise Refused("evidence_ineligible")
            self.policy, self.status[name] = told["policy_version"], "active"
        elif status != "active":
            raise Refused("invalid_transition")
        else:
            self.policy, self.status[name] = told["policy_version"], told["event"]


# -- F06 --------------------------------------------------------------------

SCOPE = {"workspace_id": "w1", "project_id": "demo", "workflow": "deploy", "environment": "staging", "cohort": "synthetic-a"}
GROUP = ("migration_evidence_missing", "deploy", "staging", "pol_7")
CONTENT = {
    "rule": {"rule_id": "require_migration_evidence", "text": "A staging schema change needs migration evidence before it is deployed.",
             "applies_when": [{"field": "environment", "equals": "staging"}, {"field": "change_kind", "equals": "schema_change"}],
             "requires": ["migration_evidence"]},
    "exceptions": [{"exception_id": "documentation_only", "text": "A change to documentation alone needs none.",
                    "applies_when": [{"field": "change_kind", "equals": "documentation_only"}], "evidence_refs": ["ev_doc1"]}],
    "expires_at": "2027-02-01T00:00:00.000000Z",
    "expected_impact": {"metric": "deployments_without_migration_evidence", "direction": "decrease"}}


def incident(incident_id: str, run: str, **more: Any) -> dict[str, Any]:
    return {"incident_id": incident_id, "origin_run_id": run, "root_cause": GROUP[0], "workflow": GROUP[1],
            "environment": GROUP[2], "evidence_revision": GROUP[3], **more}


class Story:
    def __init__(self) -> None:
        self.ncp, self.steps = Model(SCOPE, owner="olivia", policy="pol_7"), []

    def tell(self, name: str, about: str, **step: Any) -> Any:
        self.steps.append(copy.deepcopy({"name": name, "about": about, **step}))
        return step.get("expect")

    def report(self, name: str, about: str, **given: Any) -> None:
        self.tell(name, about, incident=given, expect=self.ncp.report(given))

    def work(self, name: str, about: str, worker: str) -> None:
        self.tell(name, about, generate={"worker": worker}, expect={**self.ncp.generate(GROUP, CONTENT, "prop_1"),
                                                                    "drafts": len(self.ncp.proposals)})

    def record(self, kind: str, record_id: str, payload: dict[str, Any], at: str) -> dict[str, Any]:
        return {"schema_version": 1, "record_id": record_id, "workspace_id": "w1", "project_id": "demo", "pipeline_id": "payments:policy",
                "task_id": "policy", "run_id": "s1", "occurred_at": at, "kind": kind, "payload": payload}

    def proposal(self, name: str, about: str) -> dict[str, Any]:
        payload = self.ncp.proposals["prop_1"][-1]
        record = self.record("proposal", f"prop_1:{payload['version']}", payload, "2027-01-02T10:00:00.000000Z") | {"run_id": "worker-1"}
        ProposalRecord.model_validate_json(json.dumps(record))
        self.tell(name, about, direction="ncp_to_sarathi", record=record, content_digest=content_digest(payload))
        return payload

    def about(self, payload: dict[str, Any], **more: Any) -> dict[str, Any]:
        return {"proposal_id": "prop_1", "version": payload["version"], "content_digest": content_digest(payload),
                "scope": payload["scope"], **more}

    def decision(self, record_id: str, payload: dict[str, Any], **more: Any) -> dict[str, Any]:
        at = more.pop("at", "2027-01-02T11:00:00.000000Z")
        return self.record("decision", record_id, self.about(payload, **({
            "replay_id": "replay_1", "actor": "olivia", "decision": "approve", "decision_time": at, "prior_version": "pol_7"} | more)), at)

    def event(self, record_id: str, payload: dict[str, Any], **more: Any) -> dict[str, Any]:
        at = more.pop("at", "2027-01-02T12:00:00.000000Z")
        return self.record("policy_event", record_id, self.about(payload, **({
            "event": "activated", "decision_record_id": "d2", "actor": "olivia", "event_time": at, "prior_version": "pol_7",
            "policy_version": "pol_8"} | more)), at)

    def send(self, name: str, about: str, record: dict[str, Any], principal: str = "olivia", *, want: str) -> None:
        got = self.ncp.receive(record, principal)
        assert got.get("error", got["status"]) == want, (name, got)
        self.tell(name, about, direction="sarathi_to_ncp", principal=principal, record=record, expect=got,
                  then={"proposal_status": self.ncp.status.get("prop_1"), "policy_in_force": self.ncp.policy})


def f06() -> dict[str, Any]:
    s = Story()
    s.report("r1", "A staging schema change was deployed without migration evidence. A reviewer confirmed the cause.", **incident("inc_r1", "r1"))
    for n, name in enumerate(("inc_r1", "inc_r1_again", "inc_r1_once_more"), 1):
        s.report(f"r1_retry_{n}", "r1 is tried again. origin_run_id stays r1, so it counts once, under any id.", **incident(name, "r1"))
    s.report("r1_mirror", "A chat message about r1 is no incident of its own.", **incident("inc_chat", "r9", mirror_of="inc_r1"))
    s.report("mirror_of_unknown", "Nor is one about an incident that NCP does not know.", **incident("inc_chat_2", "r10", mirror_of="inc_r0"))
    s.report("r2", "A second, independent deployment.", **incident("inc_r2", "r2"))
    s.work("two_are_not_enough", "Two independent incidents give no draft.", "worker-1")
    s.report("rule_did_not_run", "The rule was there and its check did not run. That is a defect in code and no reason for a rule.",
             **incident("inc_bug", "r5", rule_state="not_enforced"))
    s.report("unverified", "Nobody has confirmed this one.", **incident("inc_maybe", "r6", state="unverified"))
    s.tell("counterexample", "A change to documentation alone was deployed without migration evidence, and that was right.",
           counterexample={"evidence_ref": "ev_doc1", "change_kind": "documentation_only"})
    s.report("r3", "The third independent deployment.", **incident("inc_r3", "r3"))
    s.work("one_draft", "Three independent incidents give one draft.", "worker-1")
    s.work("second_worker", "A second worker with the same incidents gets the id of that draft.", "worker-2")
    s.report("r3_retry", "A retry after the draft names the draft, and makes no other version.", **incident("inc_r3", "r3"))
    v1 = s.proposal("proposal_v1", "What Sarathi receives.")
    s.send("approve_v1", "The owner approves version 1 after a replay.", s.decision("d1", v1), want="accepted")
    s.send("approve_v1_retry", "The acknowledgement was lost and the decision is sent again.", s.decision("d1", v1), want="duplicate")
    s.send("d1_says_something_else", "The same record_id with another decision is set aside.", s.decision("d1", v1, decision="reject"), want="quarantined")
    wider = {"scope": {**SCOPE, "cohort": "synthetic-b"}}
    v2 = s.ncp.revise("prop_1", 1, wider)
    s.tell("edit_scope", "The owner edits the scope. That makes version 2; version 1 and its approval are history.",
           revise={"proposal_id": "prop_1", "version": 1, "changes": wider}, expect={"version": 2, "proposal_status": "draft"})
    s.proposal("proposal_v2", "What Sarathi receives now.")
    s.send("activate_v2_unapproved", "The approval of version 1 does not count for version 2.", s.event("e1", v2, decision_record_id="d1"), "sarathi", want="approval_missing")
    s.send("activate_v1_late", "Version 1 was approved, and is no longer the version there is.", s.event("e2", v1, decision_record_id="d1"), "sarathi", want="stale_version")
    s.send("approve_v2_old_replay", "The replay was of version 1.", s.decision("d3", v2, replay_id="replay_1"), want="replay_mismatch")
    s.send("approve_v2_old_digest", "Version 2 with the digest of version 1.", _with(s.decision("d4", v2, replay_id="replay_2"), content_digest=content_digest(v1)), want="digest_mismatch")
    s.send("approve_v2", "A new replay and a new approval.", s.decision("d2", v2, replay_id="replay_2"), want="accepted")
    s.send("activate_v2", "Sarathi activated it for the synthetic cohort, and NCP keeps that for the audit.", s.event("e3", v2), "sarathi", want="accepted")
    s.ncp.incidents["inc_r2"]["state"] = "revoked"
    s.tell("r2_withdrawn", "A reviewer withdraws r2. NCP says that the proposal has lost its ground, and changes no policy.",
           withdrawn="inc_r2", expect=s.ncp.eligibility("prop_1"),
           then={"proposal_status": s.ncp.status["prop_1"], "policy_in_force": s.ncp.policy})
    s.send("roll_back", "The owner goes back to the version before.", s.event("e4", v2, event="rolled_back", prior_version="pol_8", policy_version="pol_7"), "sarathi", want="accepted")
    s.ncp.generating = False
    s.tell("generation_off", "No more drafts. Everything above can still be read.", setting={"generate": False},
           expect={"versions_readable": [p["version"] for p in s.ncp.proposals["prop_1"]], "decisions_kept": sorted(k[1] for k in s.ncp.records)})
    return {"scenario": "F06", "status": "draft", "about": "Three independent incidents give one draft. An approval is for one exact version.",
            "threshold": THRESHOLD, "steps": s.steps}


def _with(record: dict[str, Any], **payload: Any) -> dict[str, Any]:
    return {**record, "payload": {**record["payload"], **payload}}


def negative() -> dict[str, Any]:
    """Each case alone, against a draft in version 1 that nobody has decided about."""
    def fresh() -> tuple[Story, dict[str, Any]]:
        s = Story()
        for n in (1, 2, 3):
            s.ncp.report(incident(f"inc_r{n}", f"r{n}"))
        s.ncp.generate(GROUP, CONTENT, "prop_1")
        return s, s.ncp.proposals["prop_1"][0]

    cases: list[dict[str, Any]] = []

    def case(name: str, want: str, change: Any, principal: str = "olivia", before: Any = None, given: str | None = None) -> None:
        s, v1 = fresh()
        if before:
            before(s, v1)
        record = change(s, v1)
        got = s.ncp.receive(record, principal)
        assert got.get("error", got["status"]) == want, (name, got)
        cases.append({"name": name, "given": given or "a draft", "principal": principal, "record": record, "expect": got})

    def d(**more: Any) -> Any:
        return lambda s, v1: s.decision("d1", v1, **more)

    case("another_workspace", "scope_conflict", lambda s, v: {**s.decision("d1", v), "workspace_id": "w2"})
    case("scope_in_payload_differs", "scope_conflict", lambda s, v: _with(s.decision("d1", v), scope={**SCOPE, "environment": "production"}))
    case("major_version_2", "unsupported_major_version", lambda s, v: {**s.decision("d1", v), "schema_version": 2})
    case("proposal_handed_in", "unknown_kind", lambda s, v: s.record("proposal", "prop_9:1", v, "2027-01-02T10:00:00.000000Z"))
    case("approve_without_replay", "invalid_record", d(replay_id=None))
    case("activation_sent_as_decision", "invalid_record", d(decision="activated"))
    case("actor_is_not_the_sender", "actor_not_authorized", d(), principal="sarathi")
    case("sender_is_not_the_owner", "proposal_unavailable", d(actor="mallory"), principal="mallory")
    case("digest_of_something_else", "digest_mismatch", lambda s, v: _with(s.decision("d1", v), content_digest="0" * 64))
    case("version_that_is_not_there", "stale_version", lambda s, v: _with(s.decision("d1", v), version=2))
    case("unknown_proposal", "proposal_unavailable", lambda s, v: _with(s.decision("d1", v), proposal_id="prop_9"))
    case("too_late", "proposal_expired", d(at="2027-02-01T00:00:00.000000Z"))
    case("policy_moved_on", "stale_policy_version", d(prior_version="pol_8"))
    case("evidence_revoked", "evidence_ineligible", d(), before=lambda s, v: s.ncp.incidents["inc_r1"].update(state="revoked"),
         given="inc_r1 revoked")
    case("activate_a_draft", "approval_missing", lambda s, v: s.event("e1", v), principal="sarathi")
    def approved(s: Story, v1: dict[str, Any]) -> None:
        assert s.ncp.receive(s.decision("d2", v1), "olivia") == {"status": "accepted"}

    def approved_then_revoked(s: Story, v1: dict[str, Any]) -> None:
        approved(s, v1)
        s.ncp.incidents["inc_r1"].update(state="revoked")

    case("activate_after_expiry", "proposal_expired", lambda s, v: s.event("e1", v, at="2027-02-01T00:00:00.000000Z"), principal="sarathi", before=approved,
         given="version 1 approved by decision d2")
    case("activate_when_evidence_is_gone", "evidence_ineligible", lambda s, v: s.event("e1", v), principal="sarathi", before=approved_then_revoked,
         given="version 1 approved by decision d2, then inc_r1 revoked")
    case("activate_with_another_approval", "approval_missing", lambda s, v: s.event("e1", v, decision_record_id="d9"), principal="sarathi", before=approved,
         given="version 1 approved by decision d2")
    case("roll_back_what_is_not_active", "invalid_transition", lambda s, v: s.event("e1", v, event="rolled_back"), principal="sarathi")
    case("approve_after_reject", "invalid_transition", d(), before=lambda s, v: s.ncp.receive(s.decision("d0", v, decision="reject"), "olivia"),
         given="version 1 rejected by decision d0")
    case("additive_field_is_no_authority", "accepted", lambda s, v: _with(s.decision("d1", v), auto_activate=True))
    return {"status": "draft", "about": "One decision or event each. Version 1 rests on inc_r1, inc_r2 and inc_r3; given says what else came before.", "cases": cases}


def vectors() -> dict[str, Any]:
    plain = Story()
    for n in (1, 2, 3):
        plain.ncp.report(incident(f"inc_r{n}", f"r{n}"))
    plain.ncp.generate(GROUP, CONTENT, "prop_1")
    v1 = plain.ncp.proposals["prop_1"][0]
    hard = copy.deepcopy(v1)
    hard["rule"]["text"] = "Évidence \"required\" \\ 10\u202fMB \U0001f6a7 é\u2028\tend"  # quotes, escapes, two spellings of é, an astral character
    found = []
    for name, payload in (("f06_version_1", v1), ("escapes_and_unicode", hard)):
        found.append({"name": name, "payload": payload, "canonical": canonical(payload), "sha256": content_digest(payload)})
    assert content_digest({**v1, "note": "added later"}) == content_digest(v1), "a field that is not known is not covered"
    return {"status": "draft", "domain": DOMAIN, "about": "canonical is ASCII. Hash its bytes.", "vectors": found}


def files() -> dict[str, str]:
    made: dict[str, Any] = {f"{kind}.v1.schema.json": {"$schema": "https://json-schema.org/draft/2020-12/schema", **model.model_json_schema()}
                            for kind, model in KINDS.items()}
    made |= {"f06_policy_change.json": f06(), "negative_cases.json": negative(), "digest_vectors.json": vectors()}
    return {name: json.dumps(value, indent=2, ensure_ascii=False) + "\n" for name, value in made.items()}


if __name__ == "__main__":
    made = files()
    if "--check" in sys.argv:
        wrong = [name for name, text in made.items() if not (HERE / name).is_file() or (HERE / name).read_text(encoding="utf-8") != text]
        sys.exit(f"differs: {wrong}" if wrong else None)
    for name, text in made.items():
        (HERE / name).write_text(text, encoding="utf-8")
        print(hashlib.sha256(text.encode()).hexdigest(), name)
