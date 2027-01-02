"""Incidents, the one draft they lead to, and a mirror of what was decided and done about it.

Every call says who makes it with a token, which is looked up again each time.
Every call is one transaction, and no other is open for the same workspace and
project, on any host. So of two workers with the same incidents one makes the
draft, and the other gets its id.

What the owner reads next (the latest version) and what runs (the activation in
a scope) are kept apart. A new version says nothing about the one that runs.

NCP does not see what runs. It knows what Sarathi reports. A report that it
refuses may still be about something that happened, so the scope is frozen until
Sarathi has looked and said what is in force.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime, timezone
from typing import Annotated, Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from ncp.config import NCPConfig
from ncp.consistency.access import ConfigDirectory
from ncp.consistency.state import digest, dumps
from ncp.intelligence.records import (
    Condition, Decision, DecisionRecord, Id, Impact, Name, PolicyEvent, PolicyEventRecord, PolicyException, PolicyScope,
    Proposal, ProposalRecord, RecordError, Rule, Time, _describe, _sorted_once, content_digest, is_a_time, parse_record,
)
from ncp.lifecycle.redact import redact
from ncp.policy.evidence import Evidence
from ncp.principals import CAP_DECIDE_POLICY, CAP_RECORD_OUTCOME, CAP_REPORT_POLICY, CAP_VERIFY, Principal
from ncp.stores.policy_common import PolicyTables

logger = logging.getLogger("ncp")
MAX_RECORD = 64 * 1024
# Not a name: what runs in the scope of a report that could not be read.
UNREADABLE = "?"
# May read what there is. Everybody else gets no answer.
_READERS = (CAP_DECIDE_POLICY, CAP_REPORT_POLICY, CAP_VERIFY)
# What a scope has lost, in its column ``evidence_lost``. An older version stops at either.
_EVIDENCE, _AUTHORITY = 1, 2


class PolicyRefused(ValueError):
    """Nothing was changed. ``code`` is stable; the text names fields and repeats no value."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        super().__init__(f"{code}: {detail}" if detail else code)


class _Told(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class Incident(_Told):
    """One thing that went wrong, or (``not_needed``) a case that was right without the rule.

    ``origin_run_id`` is the run it first happened in, and a retry keeps it. ``mirror_of`` is for a report of, or
    something that followed from, another incident. ``not_enforced``: the rule was there and did not run.
    """

    incident_id: Id
    origin_run_id: Id
    root_cause: Name
    workflow: Name
    environment: Name
    evidence_revision: Id
    evidence_refs: Annotated[tuple[Id, ...], Field(min_length=1, max_length=50)]
    rule_state: Literal["missing", "not_enforced", "not_needed"] = "missing"
    mirror_of: Id | None = None
    # The correction that the reviewer confirms with the incident.
    correction: Rule | None = None
    exception: PolicyException | None = None

    _once = field_validator("evidence_refs")(_sorted_once)

    @model_validator(mode="after")
    def _says_what_to_do(self) -> Self:
        if (self.correction is not None) != (self.rule_state == "missing"):
            raise ValueError("correction goes with rule_state missing")
        if (self.exception is not None) != (self.rule_state == "not_needed"):
            raise ValueError("exception goes with rule_state not_needed")
        return self

    @property
    def group(self) -> dict[str, str]:
        return {key: getattr(self, key) for key in ("root_cause", "workflow", "environment", "evidence_revision")}


class Changes(_Told):
    """An edit. What is left out stays. Workflow and environment are those of the incidents, so only the cohort moves."""

    rule: Rule | None = None
    exceptions: Annotated[tuple[PolicyException, ...], Field(max_length=20)] | None = None
    cohort: Id | None = None
    expires_at: Time | None = None
    expected_impact: Impact | None = None

    _time = field_validator("expires_at")(is_a_time)


class PolicyService:
    """One project. :meth:`connect` is the only way in."""

    def __init__(self, config: NCPConfig, store: Any, *, evidence: Evidence | None = None,
                 clock: Callable[[], float] = time.time) -> None:
        self.settings = config.policy
        if not self.settings.enabled:
            raise PolicyRefused("policy_disabled")
        self.scope = (config.intelligence.workspace_id, config.intelligence.project_id)
        if not all(self.scope):
            raise PolicyRefused("policy_disabled", "[intelligence] names no workspace_id and project_id")
        self.pipeline_id = f"{self.scope[1]}:policy"
        self._store = store
        self._directory = ConfigDirectory(config.project_root, "policy")
        self._evidence = evidence
        self.clock = clock

    def connect(self, token: str) -> PolicySession:
        """The calls of whoever has this token."""
        session = PolicySession(self, token)
        self.principal(token)
        return session

    def principal(self, token: str) -> Principal:
        registry = self._directory.registry()
        found = None if registry is None else registry.resolve_token(token)
        # The one shared token of a server has no agent_id, and is nobody in particular.
        if found is None or found.agent_id is None or not found.pipeline_allowed(self.pipeline_id):
            raise PolicyRefused("access_denied")
        return found

    def decides(self, name: str) -> bool:
        """Whether the principal of this name may decide now. ``[principals]`` is the only place that says so.

        While that cannot be read nobody gets in, and nobody has lost anything.
        """
        registry = self._directory.registry()
        if registry is None:
            raise PolicyRefused("access_denied")
        return any(one.name == name and one.has(CAP_DECIDE_POLICY) and one.pipeline_allowed(self.pipeline_id)
                   for one in registry.principals)

    def transaction(self) -> Any:
        return self._store.policy_transaction(*self.scope)

    def states(self, refs: list[str]) -> tuple[Mapping[str, str], bool]:
        """What is known of these, and whether it could be asked. Nothing counts that could not."""
        try:
            return ({} if self._evidence is None or not refs else self._evidence(refs)), True
        except Exception as exc:  # somebody else's code, and a rollback has to be recorded all the same
            logger.warning("policy: the evidence could not be looked up (%s)", type(exc).__name__)
            return dict.fromkeys(refs, "unknown"), False


class PolicySession:
    """What one principal can do. There is no method that approves or activates: a record of the owner or of Sarathi
    says that it was done, and is checked."""

    def __init__(self, service: PolicyService, token: str) -> None:
        self._service = service
        self._token = token

    def _who(self, *capabilities: str) -> Principal:
        found = self._service.principal(self._token)
        if not any(found.has(capability) for capability in capabilities):
            raise PolicyRefused("access_denied")
        return found

    # -- incidents ---------------------------------------------------------

    def report_incident(self, incident: Mapping[str, Any]) -> dict[str, Any]:
        """Hand in an incident. It counts once a reviewer has confirmed it. The same one again changes nothing."""
        who, told = self._who(CAP_RECORD_OUTCOME), _parse(Incident, incident)
        content, now = dumps(told.model_dump(mode="json")), self._service.clock()
        if redact(content)[1]:
            raise PolicyRefused("invalid_request", "it looks like it has a secret in it")
        with self._service.transaction() as tables:
            known = tables.one("incidents", incident_id=told.incident_id)
            if known is None:
                tables.add("incidents", incident_id=told.incident_id, seq=tables.next("incidents"),
                           group_key=_key(told.group), origin_run_id=told.origin_run_id, content=content,
                           state="unverified", reported_by=who.name, created_at=now)
            elif known["content"] != content:
                raise PolicyRefused("record_conflict", "incident_id is taken by another incident")
            return self._routed(tables, told)

    def review_incident(self, incident_id: str, decision: Literal["confirm", "reject", "revoke", "conflict"], *,
                        conflicts_with: str | None = None, valid_until: str | None = None) -> dict[str, Any]:
        """What a reviewer says about an incident that somebody else has reported.

        ``conflict`` takes the other incident as well: neither counts until each is confirmed or revoked. Nothing is
        deleted. Whatever rests on an incident that does not count any more is ineligible from now on. An incident
        that ends at some time still does when it is confirmed again, unless ``valid_until`` says otherwise.
        """
        who, now = self._who(CAP_VERIFY), self._service.clock()
        state = {"confirm": "confirmed", "reject": "rejected", "revoke": "revoked", "conflict": "conflicted"}[decision]
        if (conflicts_with is not None) != (decision == "conflict") or (valid_until and decision != "confirm"):
            raise PolicyRefused("invalid_request", "conflicts_with goes with conflict, valid_until with confirm")
        with self._service.transaction() as tables:
            ids = [incident_id] if conflicts_with is None else [incident_id, conflicts_with]
            if len(set(ids)) != len(ids):
                raise PolicyRefused("invalid_request", "an incident is not in conflict with itself")
            rows = [tables.one("incidents", incident_id=one) for one in ids]
            for row in rows:
                if row is None:
                    raise PolicyRefused("incident_unavailable")
                if row["reported_by"] == who.name:
                    raise PolicyRefused("access_denied", "nobody reviews an incident of their own")
                if row["state"] != state and row["state"] in ("rejected", "revoked"):
                    raise PolicyRefused("invalid_transition")
                ends = row["valid_until"] if valid_until is None else _time(valid_until)
                if decision == "confirm" and ends is not None and ends <= now:
                    raise PolicyRefused("invalid_request", "its time is over: valid_until says how long it holds now")
                other = None if decision != "conflict" else next(one for one in ids if one != row["incident_id"])
                tables.change("incidents", {"incident_id": row["incident_id"]}, state=state, reviewed_by=who.name,
                              reviewed_at=now, conflicts_with=other, valid_until=ends)
            self._recheck(tables)
            return {"state": state, **self._routed(tables, _incident(rows[0]))}

    def _routed(self, tables: PolicyTables, told: Incident) -> dict[str, Any]:
        """What becomes of it: a defect in code is not repaired with another rule."""
        if told.rule_state == "not_enforced":
            return {"route": "code_fix", "independent": 0, "proposal_id": None}
        group = _key(told.group)
        known = tables.one("proposals", group_key=group, is_open=1)
        return {"route": "proposal" if told.rule_state == "missing" else "exception",
                "independent": len(self._standing(tables).origins(group)),
                "proposal_id": None if known is None else known["proposal_id"]}

    # -- drafts ------------------------------------------------------------

    def generate(self, group: Mapping[str, str], *, cohort: str, base_policy_version: str) -> dict[str, Any]:
        """The draft for a group of incidents, if there are enough of them: the one there is, or else a new one."""
        who, now, settings = self._who(CAP_RECORD_OUTCOME), self._service.clock(), self._service.settings
        group = {key: str(group.get(key, "")) for key in ("root_cause", "workflow", "environment", "evidence_revision")}
        with self._service.transaction() as tables:
            known = tables.one("proposals", group_key=_key(group), is_open=1)
            if known is not None:
                return {"created": False, "proposal_id": known["proposal_id"]}
            if not settings.generate:
                raise PolicyRefused("generation_disabled")
            standing = self._standing(tables)
            if not standing.asked:
                raise PolicyRefused("evidence_unavailable")
            origins = standing.origins(_key(group))
            if len(origins) < settings.threshold:
                return {"created": False, "proposal_id": None}
            self._cohort(cohort)
            rules = [_incident(standing.rows[incident_id]).correction for incident_id in origins.values()]
            exceptions = standing.exceptions(_key(group))
            scope = PolicyScope(workspace_id=self._service.scope[0], project_id=self._service.scope[1],
                                workflow=group["workflow"], environment=group["environment"], cohort=cohort)
            in_force = self._scope(tables, scope, base_policy_version)
            if in_force["policy_version"] != base_policy_version:
                raise PolicyRefused("stale_policy_version")
            earlier = len(tables.find("proposals", group_key=_key(group)))
            proposal_id = f"prop_{digest('ncp-policy-proposal-id/1', *self._service.scope, group, earlier)[:24]}"
            rule = rules[0]
            assert rule is not None
            proposal = self._valid(dict(
                proposal_id=proposal_id, version=1, base_policy_version=base_policy_version, rule=rule,
                exceptions=exceptions, scope=scope, **_grounds(standing, origins, exceptions), owner=settings.owner,
                expires_at=_iso(now + settings.expires_days * 86400.0),
                expected_impact=Impact(metric=group["root_cause"], direction="decrease"),
                rollback_version=base_policy_version))
            tables.add("proposals", proposal_id=proposal_id, seq=tables.next("proposals"), group_key=_key(group),
                       group_json=dumps(group), owner=settings.owner, threshold=settings.threshold, latest_version=1,
                       status="draft", is_open=1, eligible=1, created_by=who.name, created_at=now)
            self._add_version(tables, proposal, _key(group), standing, who, now)
            self._notify(tables, "owner", "draft", proposal_id, 1)
            return {"created": True, "proposal_id": proposal_id}

    def suggest(self, proposal_id: str, version: int, changes: Mapping[str, Any]) -> dict[str, Any]:
        """An edit that the owner may make. It changes nothing itself."""
        who, told = self._who(CAP_RECORD_OUTCOME), _parse(Changes, changes)
        text = dumps(told.model_dump(mode="json", exclude_none=True))
        if redact(text)[1]:
            raise PolicyRefused("invalid_request", "it looks like it has a secret in it")
        with self._service.transaction() as tables:
            known = self._proposal(tables, proposal_id)
            if version != known["latest_version"]:
                raise PolicyRefused("stale_version")
            name = f"sug_{digest('ncp-policy-suggestion/1', proposal_id, version, who.name, text)[:24]}"
            if tables.one("suggestions", suggestion_id=name) is None:
                tables.add("suggestions", suggestion_id=name, seq=tables.next("suggestions"), proposal_id=proposal_id,
                           version=version, changes=text, suggested_by=who.name, created_at=self._service.clock())
                self._notify(tables, "owner", "suggestion", proposal_id, version, name)
            return {"suggestion_id": name}

    def revise(self, proposal_id: str, version: int, changes: Mapping[str, Any]) -> dict[str, Any]:
        """The owner's next version of ``version``. No approval of an earlier one counts for it.

        It rests on the incidents that count now. What runs, runs on, under the approval it had.
        """
        who, told, now = self._who(CAP_DECIDE_POLICY), _parse(Changes, changes), self._service.clock()
        if redact(dumps(told.model_dump(mode="json")))[1]:
            raise PolicyRefused("invalid_request", "it looks like it has a secret in it")
        with self._service.transaction() as tables:
            known = self._proposal(tables, proposal_id, owner=who)
            if not known["is_open"]:
                raise PolicyRefused("invalid_transition")
            if version not in (known["latest_version"], known["latest_version"] - 1) or version < 1:
                raise PolicyRefused("stale_version")
            old = self._version(tables, proposal_id, version)
            edit = {name: value for name, value in told if value is not None}
            if (cohort := edit.pop("cohort", None)) is not None:
                self._cohort(cohort)
                edit["scope"] = old.scope.model_copy(update={"cohort": cohort})
            if version != known["latest_version"]:  # an answer that was lost, or somebody else's edit
                latest = self._version(tables, proposal_id, known["latest_version"])
                if old.model_copy(update=edit).model_dump(exclude=_FOLLOWS) != latest.model_dump(exclude=_FOLLOWS):
                    raise PolicyRefused("stale_version")
                return {"version": latest.version, "content_digest": content_digest(latest)}
            if not edit:
                raise PolicyRefused("invalid_request", "nothing is changed")
            standing = self._standing(tables)
            group = known["group_key"]
            # With too few left it can still be edited, and not approved.
            origins = standing.origins(group) or {i: i for i in old.incident_ids}
            scope = edit.get("scope", old.scope)
            base = self._scope(tables, scope, old.base_policy_version)["policy_version"]
            draft = self._valid({
                **dict(old), **edit, "version": version + 1, "base_policy_version": base, "rollback_version": base,
                **_grounds(standing, origins, edit.get("exceptions", old.exceptions))})
            self._add_version(tables, draft, group, standing, who, now)
            tables.change("proposals", {"proposal_id": proposal_id}, latest_version=draft.version, status="draft")
            self._recheck(tables)
            return {"version": draft.version, "content_digest": content_digest(draft)}

    def _cohort(self, cohort: str) -> None:
        if cohort not in self._service.settings.cohorts:
            raise PolicyRefused("cohort_not_allowed")

    def _valid(self, content: dict[str, Any]) -> Proposal:
        try:
            return Proposal.model_validate_json(dumps(_plain(content)))
        except ValidationError as exc:
            raise PolicyRefused("invalid_request", _describe(exc)) from None

    def _add_version(self, tables: PolicyTables, draft: Proposal, group: str, standing: _Standing, who: Principal,
                     now: float) -> None:
        tables.add("versions", proposal_id=draft.proposal_id, version=draft.version, content_digest=content_digest(draft),
                   payload=dumps(draft.model_dump(mode="json")), flags=dumps(self._flags(tables, draft, group, standing)),
                   created_by=who.name, created_at=now)

    def _flags(self, tables: PolicyTables, draft: Proposal, group: str, standing: _Standing) -> list[dict[str, Any]]:
        """What the owner should look at before deciding. Nothing here is resolved for them."""
        rows = [row for row in standing.rows.values() if row["group_key"] == group]
        counted = [_incident(standing.rows[i]) for i in draft.incident_ids]
        others = [i for i in counted if i.correction is not None and (
            i.correction.applies_when, i.correction.requires) != (draft.rule.applies_when, draft.rule.requires)]
        refs = [ref for i in counted for ref in i.evidence_refs]
        found = [
            ("corrections_differ", [i.incident_id for i in others]),
            ("evidence_in_conflict", [row["incident_id"] for row in rows if row["state"] == "conflicted"]),
            # Two incidents with one piece of evidence may be one that nobody has called a mirror.
            ("evidence_shared", sorted({ref for ref in refs if refs.count(ref) > 1})),
            ("exception_covers_rule", [e.exception_id for e in draft.exceptions
                                       if set(e.applies_when) <= set(draft.rule.applies_when)]),
        ]
        overlap, contradiction = [], []
        for other in self._other_rules(tables, draft):
            if not _can_both_hold(other.rule.applies_when, draft.rule.applies_when):
                continue
            overlap.append(other.proposal_id)
            if other.rule.rule_id == draft.rule.rule_id and other.rule != draft.rule or any(
                    set(e.applies_when) <= set(rule.applies_when) for e, rule in (
                        *((e, draft.rule) for e in other.exceptions), *((e, other.rule) for e in draft.exceptions))):
                contradiction.append(other.proposal_id)
        flags = [{"flag": name, "refs": sorted(refs)} for name, refs in (
            *found, ("overlap", overlap), ("contradiction", contradiction)) if refs]
        return flags if draft.exceptions else [*flags, {"flag": "no_counterexample", "refs": []}]

    def _other_rules(self, tables: PolicyTables, draft: Proposal) -> list[Proposal]:
        """The latest version of every other open proposal, and what runs, for the same workflow and environment."""
        wanted = {(row["proposal_id"], row["latest_version"]) for row in tables.find("proposals", is_open=1)}
        for scope in tables.find("scopes"):
            wanted |= {(row["proposal_id"], row["version"]) for row in self._in_force(tables, scope)}
        found = [self._version(tables, *one) for one in sorted(wanted) if one[0] != draft.proposal_id]
        return [other for other in found if (other.scope.workflow, other.scope.environment) == (
            draft.scope.workflow, draft.scope.environment)]

    # -- what the owner decides and Sarathi reports ------------------------

    def receive(self, record: object) -> dict[str, Any]:
        """Take a ``decision`` or a ``policy_event``. A refusal is an answer, and never an exception.

        Who sends it, and about which scope, comes first. Only then is it looked up whether it is known already, and
        only then what state the proposal is in: a repeated record gets its first answer, whatever came after it.
        """
        try:
            self._who(CAP_DECIDE_POLICY, CAP_REPORT_POLICY)
            try:
                given = json.dumps(record, ensure_ascii=False)
                if len(given) > MAX_RECORD:
                    raise RecordError("invalid_record", "too large")
                told = parse_record(record)
            except (TypeError, ValueError) as exc:
                code = exc.code if isinstance(exc, RecordError) else "invalid_record"
                self._unreadable(record, code)
                raise RecordError(code, "it cannot be read") from None
            if not isinstance(told, (DecisionRecord, PolicyEventRecord)):
                raise RecordError("invalid_record", "kind: nobody hands one of these in here")
            deciding = isinstance(told, DecisionRecord)
            who = self._who(CAP_DECIDE_POLICY if deciding else CAP_REPORT_POLICY)
            scope = told.payload.scope
            if (told.workspace_id, told.project_id) != self._service.scope or (
                    scope.workspace_id, scope.project_id) != self._service.scope or (
                    told.pipeline_id != self._service.pipeline_id):
                raise PolicyRefused("scope_conflict")
            with self._service.transaction() as tables:
                return self._take(tables, told, who, json.loads(given))
        except (RecordError, PolicyRefused) as exc:
            return {"status": "rejected", "error": exc.code}

    def _take(self, tables: PolicyTables, told: DecisionRecord | PolicyEventRecord, who: Principal,
              given: dict[str, Any]) -> dict[str, Any]:
        about, now = told.payload, self._service.clock()
        proposal = tables.one("proposals", proposal_id=about.proposal_id)
        if isinstance(about, Decision):
            # Unknown, and somebody else's, look the same.
            if proposal is None or proposal["owner"] != who.name:
                raise PolicyRefused("proposal_unavailable")
            if about.actor != who.name:
                raise PolicyRefused("actor_mismatch")
        known = tables.one("records", kind=told.kind, record_id=told.record_id)
        if known is not None and known["record_digest"] == told.digest():
            return {"status": "duplicate", "prior": json.loads(known["answer"])}
        if isinstance(about, PolicyEvent) and about.event == "activated" and (
                earlier := tables.find("violations", "seq", kind=told.kind, record_digest=told.digest())):
            # It was refused, and what came of it may be settled by now. If it is sent again, that is no news of today.
            return _refusal(earlier[0]["code"])
        try:
            if known is not None:
                raise PolicyRefused("record_conflict")
            if proposal is None:
                raise PolicyRefused("proposal_unavailable")
            # Everything is checked in here before the first change.
            if isinstance(about, Decision):
                self._decide(tables, about, proposal, now)
            else:
                self._event(tables, about, proposal, told.record_id, who)
        except PolicyRefused as exc:
            self._violation(tables, told, who, exc.code, proposal, now)
            return _refusal(exc.code)
        answer = {"status": "accepted", "version": about.version}
        tables.add("records", kind=told.kind, record_id=told.record_id, seq=tables.next("records"),
                   record_digest=told.digest(), sender=who.name, proposal_id=about.proposal_id, version=about.version,
                   content_digest=about.content_digest, replay_id=getattr(about, "replay_id", None),
                   record=dumps(told.model_dump(mode="json")), additional=_additional(given, told), answer=dumps(answer),
                   created_at=now)
        self._recheck(tables)
        return answer

    def _exact(self, tables: PolicyTables, about: Decision | PolicyEvent, version: int) -> Proposal:
        """``version`` of the proposal, if the record is about nothing else."""
        if about.version != version:
            raise PolicyRefused("stale_version")
        found = self._version(tables, about.proposal_id, version)
        if about.scope != found.scope:
            raise PolicyRefused("scope_conflict")
        if about.content_digest != content_digest(found):
            raise PolicyRefused("digest_mismatch")
        return found

    def _decide(self, tables: PolicyTables, told: Decision, proposal: dict[str, Any], now: float) -> None:
        draft = self._exact(tables, told, proposal["latest_version"])
        runs = {row["version"] for row in tables.find("activations", proposal_id=told.proposal_id)
                if row["state"] in ("active", "replaced")}
        # An approval can be taken back while nothing runs on it.
        allowed = ("draft",) if told.decision != "reject" else ("draft", "revision_requested", "approved")
        if proposal["status"] not in allowed or told.version in runs:
            raise PolicyRefused("invalid_transition")
        if told.decision == "approve":
            if max(_at(told.decision_time), now) >= _at(draft.expires_at):
                raise PolicyRefused("proposal_expired")
            if not self._eligible(self._standing(tables), proposal, draft):
                raise PolicyRefused("evidence_ineligible")
            in_force = self._scope(tables, draft.scope, draft.base_policy_version)["policy_version"]
            if not told.prior_version == draft.base_policy_version == in_force:
                raise PolicyRefused("stale_policy_version")
            if any(row["content_digest"] != told.content_digest
                   for row in tables.find("records", kind="decision", replay_id=told.replay_id)):
                raise PolicyRefused("replay_mismatch")
        status = {"approve": "approved", "request_revision": "revision_requested", "reject": "rejected"}[told.decision]
        tables.change("proposals", {"proposal_id": told.proposal_id}, status=status)
        if told.decision == "reject":
            self._close(tables, proposal)

    def _event(self, tables: PolicyTables, told: PolicyEvent, proposal: dict[str, Any], record_id: str,
               who: Principal) -> None:
        if told.event == "observed":
            return self._observed(tables, told)
        # The person who asked for it, who is the owner, and not the service that says so.
        if told.actor != proposal["owner"] or told.actor == who.name:
            raise PolicyRefused("actor_mismatch")
        if not self._service.decides(proposal["owner"]):
            # Nothing is done in the name of somebody who may not decide any more, and nothing undone either.
            raise PolicyRefused("authority_lost")
        key = _key(told.scope.model_dump())
        if told.event == "activated":
            draft = self._exact(tables, told, proposal["latest_version"])
            before = self._scope(tables, draft.scope, draft.base_policy_version)
            # What was replayed and approved is this content on top of that policy, and on no other.
            if not told.prior_version == draft.base_policy_version == before["policy_version"]:
                raise PolicyRefused("stale_policy_version")
            decisions = tables.find("records", "seq", kind="decision", proposal_id=told.proposal_id)
            # Only the last decision counts, and "approved" says that it was to approve the latest version.
            if proposal["status"] != "approved" or decisions[-1]["record_id"] != told.decision_record_id or (
                    decisions[-1]["content_digest"] != told.content_digest) or (
                    json.loads(decisions[-1]["record"])["payload"]["prior_version"] != told.prior_version) or (
                    tables.one("activations", decision_record_id=told.decision_record_id) is not None):
                raise PolicyRefused("approval_missing")
            # A report that comes late is not taken for its own time.
            if max(_at(told.event_time), self._service.clock()) >= _at(draft.expires_at):
                raise PolicyRefused("proposal_expired")
            if not self._eligible(self._standing(tables), proposal, draft):
                raise PolicyRefused("evidence_ineligible")
            if told.policy_version in (told.prior_version, draft.rollback_version):
                raise PolicyRefused("target_mismatch")
            if before["reported_version"] is not None:  # one activation does not explain another
                raise PolicyRefused("not_reconciled")
            if before["activation_id"] is not None:
                tables.change("activations", {"activation_id": before["activation_id"]}, state="replaced")
            tables.add("activations", activation_id=record_id, scope_key=key, proposal_id=told.proposal_id,
                       version=told.version, content_digest=told.content_digest, decision_record_id=told.decision_record_id,
                       prior_version=told.prior_version, policy_version=told.policy_version,
                       replaced_id=before["activation_id"], state="active")
            self._in_force_is(tables, key, told.policy_version, record_id)
            return None
        # Undone is what runs, which need not be the latest version.
        runs = tables.one("scopes", scope_key=key)
        active = None if runs is None or runs["activation_id"] is None else tables.one(
            "activations", activation_id=runs["activation_id"])
        if runs is None or active is None or active["proposal_id"] != told.proposal_id:
            raise PolicyRefused("invalid_transition")
        self._exact(tables, told, active["version"])
        if told.decision_record_id != active["decision_record_id"]:
            raise PolicyRefused("approval_missing")
        if told.prior_version != runs["policy_version"]:
            raise PolicyRefused("stale_policy_version")
        back = told.event == "rolled_back"
        if (told.policy_version != active["prior_version"]) if back else (told.policy_version == told.prior_version):
            raise PolicyRefused("target_mismatch")
        if not back and runs["reported_version"] is not None:
            # Going back is checked against what was there before. This goes to a policy that nobody has seen.
            raise PolicyRefused("not_reconciled")
        tables.change("activations", {"activation_id": active["activation_id"]}, state=told.event)
        if active["replaced_id"] is not None:
            tables.change("activations", {"activation_id": active["replaced_id"]}, state="active")
        self._in_force_is(tables, key, told.policy_version, active["replaced_id"])
        if not back and proposal["latest_version"] == told.version:
            self._close(tables, proposal)
        return None

    def _observed(self, tables: PolicyTables, told: PolicyEvent) -> None:
        """Sarathi has looked. If it is what NCP knew, the scope runs again; if not, a person has to sort it out."""
        key = _key(told.scope.model_dump())
        runs = tables.one("scopes", scope_key=key)
        if runs is None:
            raise PolicyRefused("invalid_transition")
        if told.policy_version == runs["policy_version"]:
            tables.change("scopes", {"scope_key": key}, reported_version=None)
        elif runs["activation_id"] is None and runs["reported_version"] is None:
            # Nothing of NCP runs here, and nobody has claimed so: somebody has changed the policy without a proposal.
            tables.change("scopes", {"scope_key": key}, policy_version=told.policy_version)
            self._void(tables, key, told.policy_version)
        else:
            if runs["reported_version"] != told.policy_version:
                self._notify(tables, "owner", "unknown_policy_in_force", told.proposal_id, told.version,
                             told.policy_version)
            tables.change("scopes", {"scope_key": key}, reported_version=told.policy_version)

    def _in_force_is(self, tables: PolicyTables, key: str, policy_version: str, activation_id: str | None) -> None:
        # Whether the evidence of what runs now still counts is looked at right after this.
        tables.change("scopes", {"scope_key": key}, policy_version=policy_version, activation_id=activation_id,
                      evidence_lost=0, reported_version=None)
        self._void(tables, key, policy_version)

    def _void(self, tables: PolicyTables, key: str, policy_version: str | None = None) -> None:
        """Take back the approvals in a scope that were for another policy underneath than ``policy_version``.

        They do not come back with that policy: the owner decides again. One that was used is history.
        """
        for row in tables.find("proposals", "seq", status="approved", is_open=1):
            draft = self._version(tables, row["proposal_id"], row["latest_version"])
            if _key(draft.scope.model_dump()) != key or draft.base_policy_version == policy_version or (
                    tables.one("activations", proposal_id=draft.proposal_id, version=draft.version) is not None):
                continue
            tables.change("proposals", {"proposal_id": draft.proposal_id}, status="draft")
            for audience in ("owner", "service"):
                self._notify(tables, audience, "approval_void", draft.proposal_id, draft.version, policy_version)

    def _close(self, tables: PolicyTables, proposal: dict[str, Any]) -> None:
        """The same incidents do not lead to another draft. That takes new ones."""
        tables.change("proposals", {"proposal_id": proposal["proposal_id"]}, is_open=0)
        for row in tables.find("incidents", group_key=proposal["group_key"]):
            if row["spent_seq"] is None:
                tables.change("incidents", {"incident_id": row["incident_id"]}, spent_seq=proposal["seq"])

    def _violation(self, tables: PolicyTables, told: DecisionRecord | PolicyEventRecord, who: Principal, code: str,
                   proposal: dict[str, Any] | None, now: float) -> None:
        """Keep that a record was refused, without what it says. An event may have happened all the same, so its
        scope is frozen as well. Only if something else than an activation names the policy that is known to be in force,
        there is nothing to clear up."""
        about = told.payload
        event = about if isinstance(about, PolicyEvent) else None
        known = None if proposal is None else proposal["proposal_id"]
        new = self._kept(tables, told.kind, told.digest(), code, who, now, proposal_id=known, version=about.version,
                         event=None if event is None else event.event,
                         reported_version=None if event is None else event.policy_version)
        if event is None:
            return
        key = _key(event.scope.model_dump())
        runs = tables.one("scopes", scope_key=key)
        if runs is None:
            # What was in force is not known, only what Sarathi says it was.
            runs = self._scope(tables, event.scope, event.prior_version)
        if not new:  # a repeat of something that may be settled by now
            return
        if event.event == "activated" or event.policy_version != runs["policy_version"]:
            tables.change("scopes", {"scope_key": key}, reported_version=event.policy_version)
        for audience in ("owner", "service"):
            self._notify(tables, audience, "report_refused", known, about.version, code)
        if event.event == "activated" and code == "stale_policy_version":
            # Sarathi put it, or wanted to put it, on top of a policy that it was not replayed on.
            self._void(tables, key)

    def _kept(self, tables: PolicyTables, kind: str, record: str, code: str, who: Principal, now: float,
              **about: Any) -> bool:
        """Whether this refusal is a new one."""
        name = digest("ncp-policy-violation/1", kind, record, code)
        if tables.one("violations", violation_id=name) is not None:
            return False
        tables.add("violations", violation_id=name, seq=tables.next("violations"), code=code, kind=kind,
                   record_digest=record, sender=who.name, created_at=now, **about)
        return True

    def _unreadable(self, record: object, code: str) -> None:
        """Sarathi reports something, and it cannot be read. If at least the scope can, that is frozen."""
        if not isinstance(record, Mapping) or record.get("kind") != "policy_event":
            return
        who, now = self._who(CAP_REPORT_POLICY), self._service.clock()
        if any(record.get(name, ours) != ours for name, ours in zip(("workspace_id", "project_id"), self._service.scope)):
            return
        try:
            scope = _parse(PolicyScope, record["payload"]["scope"])
        except (KeyError, TypeError, PolicyRefused):
            scope = None
        if scope is not None and (scope.workspace_id, scope.project_id) != self._service.scope:
            return
        with self._service.transaction() as tables:
            # repr, because it may not even be JSON.
            if self._kept(tables, "policy_event", digest("ncp-policy-unreadable/1", repr(record)), code, who, now):
                if scope is not None and (key := _key(scope.model_dump())) and (
                        tables.one("scopes", scope_key=key) is not None):
                    tables.change("scopes", {"scope_key": key}, reported_version=UNREADABLE)
                for audience in ("owner", "service"):
                    self._notify(tables, audience, "report_refused", None, None, code)

    # -- reading -----------------------------------------------------------

    def proposals(self) -> list[dict[str, Any]]:
        """Every proposal in its latest version, newest first."""
        self._who(*_READERS)
        with self._service.transaction() as tables:
            self._recheck(tables)
            return [self._shown(tables, row) for row in tables.find("proposals", "seq DESC")]

    def proposal(self, proposal_id: str) -> dict[str, Any]:
        """The latest version as a ``proposal.v1`` record, its digest, and where it stands."""
        self._who(*_READERS)
        with self._service.transaction() as tables:
            self._recheck(tables)
            return self._shown(tables, self._proposal(tables, proposal_id))

    def history(self, proposal_id: str) -> dict[str, Any]:
        """Everything that was ever said about it. It is there whether or not ``generate`` is on."""
        self._who(*_READERS)
        with self._service.transaction() as tables:
            self._recheck(tables)
            row, standing = self._proposal(tables, proposal_id), self._standing(tables)
            return {
                **self._shown(tables, row),
                "versions": [{"record": self._record(one), "content_digest": one["content_digest"],
                              "flags": json.loads(one["flags"]), "created_by": one["created_by"]}
                             for one in tables.find("versions", "version", proposal_id=proposal_id)],
                "records": [{"record": json.loads(one["record"]), "sender": one["sender"],
                             # What the sender added and nobody here understands. It was not acted on.
                             "additional": None if one["additional"] is None else json.loads(one["additional"]),
                             "answer": json.loads(one["answer"])}
                            for one in tables.find("records", "seq", proposal_id=proposal_id)],
                "activations": [{key: one[key] for key in (
                    "activation_id", "version", "decision_record_id", "prior_version", "policy_version", "state")}
                                for one in tables.find("activations", "activation_id", proposal_id=proposal_id)],
                "violations": [{key: one[key] for key in (
                    "code", "kind", "sender", "version", "event", "reported_version", "record_digest")}
                               for one in tables.find("violations", "seq", proposal_id=proposal_id)],
                "suggestions": [{"suggestion_id": one["suggestion_id"], "version": one["version"],
                                 "suggested_by": one["suggested_by"], "changes": json.loads(one["changes"])}
                                for one in tables.find("suggestions", "seq", proposal_id=proposal_id)],
                "incidents": [{"incident_id": one["incident_id"], "origin_run_id": one["origin_run_id"],
                               "state": one["state"], "conflicts_with": one["conflicts_with"],
                               "not_counted": standing.why_not(one, row["seq"])}
                              for one in standing.rows.values() if one["group_key"] == row["group_key"]],
            }

    def execution(self, scope: Mapping[str, Any]) -> dict[str, Any]:
        """What is in force in a scope, and whether anything may run under it. Ask right before running something.

        ``frozen``: nothing may run until the policy before it is back, or Sarathi has said what is in force. An error
        means the same.
        """
        self._who(*_READERS)
        wanted = _parse(PolicyScope, scope)
        with self._service.transaction() as tables:
            if not self._recheck(tables):
                raise PolicyRefused("evidence_unavailable")
            runs = tables.one("scopes", scope_key=_key(wanted.model_dump()))
            if runs is None or (wanted.workspace_id, wanted.project_id) != self._service.scope:
                raise PolicyRefused("scope_unknown")
            return self._runs(tables, runs)

    def notices(self, after: int = 0) -> list[dict[str, Any]]:
        """What the owner or the service should know, in order. A hint: the state itself is in the other answers."""
        who = self._who(CAP_DECIDE_POLICY, CAP_REPORT_POLICY)
        with self._service.transaction() as tables:
            self._recheck(tables)
            audience = "owner" if who.has(CAP_DECIDE_POLICY) else "service"
            return [{key: row[key] for key in ("seq", "kind", "proposal_id", "version", "detail")}
                    for row in tables.find("notices", "seq", audience=audience) if row["seq"] > after]

    def _runs(self, tables: PolicyTables, runs: dict[str, Any]) -> dict[str, Any]:
        active = None if runs["activation_id"] is None else tables.one("activations", activation_id=runs["activation_id"])
        reasons = [*(["evidence_lost"] if runs["evidence_lost"] & _EVIDENCE else []),
                   *(["authority_lost"] if runs["evidence_lost"] & _AUTHORITY else []),
                   *(["not_reconciled"] if runs["reported_version"] is not None else [])]
        return {"scope": json.loads(runs["scope"]), "policy_version": runs["policy_version"],
                "active": None if active is None else {key: active[key] for key in (
                    "proposal_id", "version", "content_digest", "decision_record_id")},
                "frozen": bool(reasons), "reasons": reasons, "reported_version": runs["reported_version"]}

    def _shown(self, tables: PolicyTables, row: dict[str, Any]) -> dict[str, Any]:
        latest = tables.one("versions", proposal_id=row["proposal_id"], version=row["latest_version"])
        assert latest is not None
        runs = [scope for scope in tables.find("scopes", "scope_key") if any(
            one["proposal_id"] == row["proposal_id"] for one in self._in_force(tables, scope))]
        return {"record": self._record(latest), "content_digest": latest["content_digest"], "status": row["status"],
                "open": bool(row["is_open"]), "eligible": bool(row["eligible"]), "flags": json.loads(latest["flags"]),
                "in_force": [self._runs(tables, scope) for scope in runs]}

    def _record(self, version: dict[str, Any]) -> dict[str, Any]:
        workspace, project = self._service.scope
        return ProposalRecord.model_validate_json(dumps({
            "kind": "proposal", "schema_version": 1, "record_id": f"{version['proposal_id']}:{version['version']}",
            "workspace_id": workspace, "project_id": project, "pipeline_id": self._service.pipeline_id,
            "task_id": "policy", "run_id": version["created_by"], "occurred_at": _iso(version["created_at"]),
            "payload": json.loads(version["payload"])})).model_dump(mode="json")

    # -- what everything rests on ------------------------------------------

    def _standing(self, tables: PolicyTables) -> _Standing:
        rows = {row["incident_id"]: row for row in tables.find("incidents", "seq")}
        refs = {ref for row in rows.values() for ref in _incident(row).evidence_refs}
        return _Standing(rows, *self._service.states(sorted(refs)), self._service.clock())

    def _eligible(self, standing: _Standing, proposal: dict[str, Any], draft: Proposal) -> bool:
        origins = {standing.rows[i]["origin_run_id"] for i in draft.incident_ids
                   if standing.why_not(standing.rows[i], proposal["seq"]) is None}
        return len(origins) >= proposal["threshold"]

    def _recheck(self, tables: PolicyTables) -> bool:
        """Mark what has lost its evidence or its owner. This changes no policy; it freezes the scopes that run on one.

        False, and nothing is marked, if the evidence cannot be looked up now.
        """
        proposals = {row["proposal_id"]: row for row in tables.find("proposals")}
        scopes = [scope for scope in tables.find("scopes") if scope["activation_id"] is not None]
        if not scopes and not any(row["is_open"] for row in proposals.values()):
            return True
        self._recheck_owners(tables, proposals, scopes)
        standing = self._standing(tables)
        if not standing.asked:
            return False
        for name, row in proposals.items():
            if row["is_open"]:
                fits = self._eligible(standing, row, self._version(tables, name, row["latest_version"]))
                if fits != bool(row["eligible"]):
                    tables.change("proposals", {"proposal_id": name}, eligible=int(fits))
                    if not fits:
                        for audience in ("owner", "service"):
                            self._notify(tables, audience, "evidence_lost", name, row["latest_version"])
        for scope in scopes:
            if scope["evidence_lost"] & _EVIDENCE:
                continue  # Evidence that comes back does not start anything again.
            lost = [one for one in self._in_force(tables, scope) if not self._eligible(
                standing, proposals[one["proposal_id"]], self._version(tables, one["proposal_id"], one["version"]))]
            if lost:
                tables.change("scopes", {"scope_key": scope["scope_key"]},
                              evidence_lost=scope["evidence_lost"] | _EVIDENCE)
                for audience in ("owner", "service"):
                    self._notify(tables, audience, "execution_frozen", lost[0]["proposal_id"], lost[0]["version"],
                                 scope["policy_version"])
        return True

    def _recheck_owners(self, tables: PolicyTables, proposals: Mapping[str, dict[str, Any]],
                        scopes: Iterable[dict[str, Any]]) -> None:
        """An approval is worth what its owner may do now. Neither it nor what runs on it comes back with the owner."""
        gone = {owner for owner in {row["owner"] for row in proposals.values()} if not self._service.decides(owner)}
        if not gone:
            return
        for name, row in proposals.items():
            if row["owner"] in gone and row["status"] == "approved" and row["is_open"] and (
                    tables.one("activations", proposal_id=name, version=row["latest_version"]) is None):
                tables.change("proposals", {"proposal_id": name}, status="draft")
                for audience in ("owner", "service"):
                    self._notify(tables, audience, "approval_void", name, row["latest_version"], "authority_lost")
        for scope in scopes:
            lost = [one for one in self._in_force(tables, scope) if proposals[one["proposal_id"]]["owner"] in gone]
            if lost and not scope["evidence_lost"] & _AUTHORITY:
                scope["evidence_lost"] |= _AUTHORITY
                tables.change("scopes", {"scope_key": scope["scope_key"]}, evidence_lost=scope["evidence_lost"])
                for audience in ("owner", "service"):
                    self._notify(tables, audience, "execution_frozen", lost[0]["proposal_id"], lost[0]["version"],
                                 scope["policy_version"])

    def _in_force(self, tables: PolicyTables, scope: dict[str, Any]) -> list[dict[str, Any]]:
        """The activation in a scope and those it was put on top of, each proposal once: their rules are in there too."""
        found: dict[str, dict[str, Any]] = {}
        name = scope["activation_id"]
        while name is not None:
            row = tables.one("activations", activation_id=name)
            assert row is not None
            found.setdefault(row["proposal_id"], row)
            name = row["replaced_id"]
        return list(found.values())

    def _scope(self, tables: PolicyTables, scope: PolicyScope, policy_version: str) -> dict[str, Any]:
        """What is known to be in force in a scope. At first that is what the caller says."""
        key = _key(scope.model_dump())
        if tables.one("scopes", scope_key=key) is None:
            tables.add("scopes", scope_key=key, scope=dumps(scope.model_dump()), policy_version=policy_version)
        found = tables.one("scopes", scope_key=key)
        assert found is not None
        return found

    def _proposal(self, tables: PolicyTables, proposal_id: str, owner: Principal | None = None) -> dict[str, Any]:
        found = tables.one("proposals", proposal_id=proposal_id)
        if found is None or (owner is not None and found["owner"] != owner.name):
            raise PolicyRefused("proposal_unavailable")
        return found

    def _version(self, tables: PolicyTables, proposal_id: str, version: int) -> Proposal:
        found = tables.one("versions", proposal_id=proposal_id, version=version)
        assert found is not None
        return Proposal.model_validate_json(found["payload"])

    def _notify(self, tables: PolicyTables, audience: str, kind: str, proposal_id: str | None, version: int | None,
                detail: str | None = None) -> None:
        tables.add("notices", seq=tables.next("notices"), audience=audience, kind=kind, proposal_id=proposal_id,
                   version=version, detail=detail, created_at=self._service.clock())


class _Standing:
    """Which incidents count, at one moment."""

    def __init__(self, rows: Mapping[str, dict[str, Any]], states: Mapping[str, str], asked: bool,
                 now: float) -> None:
        self.rows = rows
        self.asked = asked
        self._states = states
        self._now = now
        # (group, origin run) -> the first proposal that is over and had it. Another id for the run does not help.
        self._spent: dict[tuple[str, str], int] = {}
        for row in rows.values():
            if row["spent_seq"] is not None:
                run = (row["group_key"], row["origin_run_id"])
                self._spent[run] = min(row["spent_seq"], self._spent.get(run, row["spent_seq"]))

    def why_not(self, row: dict[str, Any], proposal_seq: int | None = None) -> str | None:
        """None if it counts for this proposal, or else for the next one.

        A proposal does not count what an earlier one of its group had. What it had itself goes on to count for it when
        it is over, because it may still run.
        """
        told = _incident(row)
        if told.mirror_of is not None:  # whatever became of the other one
            return "mirror"
        if told.rule_state != "missing":
            return told.rule_state
        spent = self._spent.get((row["group_key"], row["origin_run_id"]))
        if spent is not None and (proposal_seq is None or spent < proposal_seq):
            return "spent"
        return self._not_good(row)

    def _not_good(self, row: dict[str, Any]) -> str | None:
        if row["state"] != "confirmed":
            return str(row["state"])
        if row["valid_until"] is not None and row["valid_until"] <= self._now:
            return "expired"
        return next((f"evidence_{state}" for ref in _incident(row).evidence_refs
                     if (state := self._states.get(ref, "current")) != "current"), None)

    def origins(self, group: str) -> dict[str, str]:
        """origin run -> the first incident that stands for it, for the open proposal of a group or else the next one."""
        found: dict[str, str] = {}
        for row in self.rows.values():
            if row["group_key"] == group and self.why_not(row) is None:
                found.setdefault(row["origin_run_id"], row["incident_id"])
        return found

    def exceptions(self, group: str) -> tuple[PolicyException, ...]:
        found: dict[str, PolicyException] = {}
        for row in self.rows.values():
            told = _incident(row)
            if row["group_key"] == group and told.exception is not None and told.mirror_of is None and (
                    self._not_good(row) is None):
                found.setdefault(told.exception.exception_id, told.exception)
        return tuple(found[name] for name in sorted(found))


# What a new version gets from the moment it is made, and not from the edit.
_FOLLOWS = {"version", "base_policy_version", "rollback_version", "incident_ids", "evidence_refs"}


def _grounds(standing: _Standing, origins: Mapping[str, str], exceptions: Iterable[PolicyException]) -> dict[str, Any]:
    ids = sorted(origins.values())
    refs = {ref for i in ids for ref in _incident(standing.rows[i]).evidence_refs}
    return {"incident_ids": ids, "evidence_refs": sorted(refs | {ref for e in exceptions for ref in e.evidence_refs})}


def _can_both_hold(one: Iterable[Condition], other: Iterable[Condition]) -> bool:
    fixed = {condition.field: condition.equals for condition in one}
    return all(fixed.get(condition.field, condition.equals) == condition.equals for condition in other)


def _incident(row: Mapping[str, Any]) -> Incident:
    return Incident.model_validate_json(row["content"])


def _parse(model: Any, given: Mapping[str, Any]) -> Any:
    try:
        # From JSON, where an array is an array: in strict mode a Python list is no tuple.
        return model.model_validate_json(json.dumps(given, allow_nan=False))
    except ValidationError as exc:
        raise PolicyRefused("invalid_request", _describe(exc)) from None
    except (TypeError, ValueError):
        raise PolicyRefused("invalid_request", "not JSON") from None


def _plain(value: Any) -> Any:
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    if isinstance(value, Mapping):
        return {key: _plain(one) for key, one in value.items()}
    return [_plain(one) for one in value] if isinstance(value, (list, tuple)) else value


def _refusal(code: str) -> dict[str, Any]:
    return {"status": "quarantined" if code == "record_conflict" else "rejected", "error": code}


def _additional(given: Mapping[str, Any], told: BaseModel) -> str | None:
    """The fields that are not known here, where they were."""
    def left(one: Any, known: Any) -> Any:
        if not isinstance(one, Mapping) or not isinstance(known, Mapping):
            return None
        found = {key: value if key not in known else left(value, known[key]) for key, value in one.items()}
        return {key: value for key, value in found.items() if key not in known or value is not None} or None

    found = left(given, told.model_dump(mode="json"))
    if found is None:
        return None
    text = dumps(found)
    return dumps({"withheld": "it looks like it has a secret in it"}) if redact(text)[1] else text


def _key(value: Mapping[str, Any]) -> str:
    return digest("ncp-policy-key/1", dict(value))


def _at(when: str) -> float:
    return datetime.fromisoformat(when).timestamp()


def _time(when: str) -> float:
    try:
        at = datetime.fromisoformat(when)
    except ValueError:
        raise PolicyRefused("invalid_request", "valid_until is no time") from None
    if at.tzinfo is None:
        raise PolicyRefused("invalid_request", "valid_until needs a time zone")
    return at.timestamp()


def _iso(at: float) -> str:
    return datetime.fromtimestamp(at, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
