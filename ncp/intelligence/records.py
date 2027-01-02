"""The records of ``intelligence_v1``: their shapes, and what makes one valid.

A record names things and counts them. It has no field for text that somebody
wrote: no excerpt, prompt, answer or note. The exceptions are the claim of a
finding, which NCP fills in for a reader it has authorized, at that moment, and
the wording of a proposed rule, which its owner has to read.
Fields that are not known here are ignored and never kept, so a newer sender
cannot put one in either. Only :mod:`ncp.policy` keeps them, beside the record.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Annotated, Any, Literal, Self, Union

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from ncp.consistency.state import digest

SCHEMA_VERSION = 1

# Opaque: compared for equality only.
Id = Annotated[str, Field(min_length=1, max_length=512, pattern=r"^[^\x00-\x1f\x7f]+$")]
# A name out of a small vocabulary that may grow.
Name = Annotated[str, Field(min_length=1, max_length=64, pattern=r"^[a-z][a-z0-9_]*$")]
Label = Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[^\x00-\x1f\x7f]+$")]
Count = Annotated[int, Field(ge=0, le=2**53 - 1)]
Ids = Annotated[tuple[Id, ...], Field(max_length=1000)]

ErrorCode = Literal[
    "unknown_kind", "unsupported_major_version", "invalid_record", "scope_conflict", "unknown_retrieval",
    "items_not_retrieved", "retrieval_mismatch",
]


class RecordError(ValueError):
    """A record that is not taken. The message names fields and never repeats their values."""

    def __init__(self, code: ErrorCode, detail: str = "") -> None:
        self.code: ErrorCode = code
        super().__init__(f"{code}: {detail}" if detail else code)


class _Shape(BaseModel):
    model_config = ConfigDict(extra="ignore", strict=True, frozen=True, allow_inf_nan=False)


# -- retrieval ------------------------------------------------------------


class RetrievedItem(_Shape):
    """One item that was in the context."""

    item_id: Id
    # The id and what tells its versions apart, so it may be longer.
    revision: Annotated[str, Field(min_length=1, max_length=1024, pattern=r"^[^\x00-\x1f\x7f]+$")]
    required: bool
    reason: Name
    estimated_tokens: Count
    # The session had it already, so the context only refers to it.
    seen: bool = False
    # Cut down to fit. ``revision`` is that of the whole text.
    shortened: bool = False


class Retrieval(_Shape):
    policy_version: Label
    budget_tokens: Annotated[int, Field(ge=1, le=2**53 - 1)]
    estimate_method: Label
    items: Annotated[tuple[RetrievedItem, ...], Field(max_length=1000)]
    variant: Name | None = None
    task_class: Label | None = None
    remaining_tokens: Count | None = None
    # The agent's own block and the header, which are always there, and the whole context.
    fixed_tokens: Count | None = None
    context_tokens: Count | None = None
    # Found but left out. Not named: a reader that needs one asks for it.
    evicted_count: Count | None = None

    @field_validator("items")
    @classmethod
    def _once(cls, items: tuple[RetrievedItem, ...]) -> tuple[RetrievedItem, ...]:
        if len({item.item_id for item in items}) != len(items):
            raise ValueError("an item_id is repeated")
        return items


# -- outcome --------------------------------------------------------------


class _KnownUsage(_Shape):
    """``input_tokens`` has all of them; ``cache_*`` say how many of those were read from or written to a cache."""

    input_tokens: Count
    output_tokens: Count
    cache_read_tokens: Count | None = None
    cache_write_tokens: Count | None = None

    @model_validator(mode="after")
    def _cached_is_part_of_input(self) -> Self:
        if (self.cache_read_tokens or 0) + (self.cache_write_tokens or 0) > self.input_tokens:
            raise ValueError("cached tokens exceed input_tokens")
        return self


class MeasuredUsage(_KnownUsage):
    """What the provider reported."""

    mode: Literal["measured"]


class EstimatedUsage(_KnownUsage):
    """Not reported, or not all of it."""

    mode: Literal["estimated"]
    estimate_method: Label


class UnavailableUsage(_Shape):
    """Not known. A number would be a guess, so there is none, and not a zero either."""

    mode: Literal["unavailable"]
    input_tokens: None = None
    output_tokens: None = None
    cache_read_tokens: None = None
    cache_write_tokens: None = None


class Evaluation(_Shape):
    """The attempt belongs to an experiment. It is compared, and never used to choose a budget."""

    case_id: Id
    order: Annotated[int, Field(ge=1, le=1000)]
    split: Literal["train", "holdout"] = "holdout"


class Outcome(_Shape):
    retrieval_ids: Annotated[tuple[Id, ...], Field(max_length=100)]
    task_class: Label
    variant: Name
    attempt_id: Id
    result: Literal["success", "failure", "paused", "escalated", "cancelled", "timed_out"]
    # null: nobody knows. []: known to be none.
    used_ids: Ids | None
    verified_ids: Ids | None
    retries: Count
    corrections: Count
    elapsed_ms: Annotated[float, Field(ge=0)]
    usage: Annotated[Union[MeasuredUsage, EstimatedUsage, UnavailableUsage], Field(discriminator="mode")]
    provider: Label | None = None
    model: Label | None = None
    cache_state: Literal["cold", "warm", "unknown"] = "unknown"
    evaluation: Evaluation | None = None

    @field_validator("retrieval_ids", "used_ids", "verified_ids")
    @classmethod
    def _once(cls, ids: tuple[str, ...] | None) -> tuple[str, ...] | None:
        if ids is not None and len(set(ids)) != len(ids):
            raise ValueError("an id is repeated")
        return ids


# -- finding --------------------------------------------------------------


Sha = Annotated[str, Field(pattern=r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")]
Time = Annotated[str, Field(pattern=r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,6})?Z$")]
FindingStatus = Literal["current", "stale", "superseded", "expired", "uncertain", "unresolved"]
# With one of these the claim is there. An unresolved one is shown so that both sides can be compared, not used.
_WITH_CLAIM = ("current", "unresolved")


def is_a_time(value: str | None) -> str | None:
    if value is not None:
        datetime.fromisoformat(value)
    return value


class FindingSource(_Shape):
    """One thing the finding rests on, itself or through a finding or fact it was made from."""

    # Names the source in this workspace and project, whatever its revision.
    source_id: Id
    kind: Literal["test", "file", "commit"]
    ref: Annotated[str, Field(min_length=1, max_length=512, pattern=r"^[^\x00-\x1f\x7f]+$")]
    # The commit it was read at.
    revision: Sha


class Origins(_Shape):
    """How many separate origins say this, among those the reader may see. Verifications are never one."""

    count: Annotated[int, Field(ge=1, le=2**53 - 1)]
    # ``shared``: several reports, one origin. ``unknown``: not every report could be followed to its evidence.
    independence: Literal["single", "shared", "independent", "unknown"]


class FindingState(_Shape):
    """The state for this reader at ``occurred_at``. The envelope names the reader's task; ``record_id`` the finding."""

    status: FindingStatus
    # null unless the status is ``current`` or ``unresolved``.
    claim: Annotated[str, Field(min_length=1, max_length=2000)] | None
    subject: Id | None = None
    sources: Annotated[tuple[FindingSource, ...], Field(max_length=200)]
    origin_run_id: Id
    # How the origin came to it. ``review``: a reviewer published it.
    verification_method: Literal["test", "source_read", "commit", "review", "none"]
    effective_at: Time | None = None
    valid_until: Time | None = None
    # Only what the reader may read as well.
    superseded_by: Id | None = None
    conflicts_with: Annotated[tuple[Id, ...], Field(max_length=100)] = ()
    origins: Origins

    _times = field_validator("effective_at", "valid_until")(is_a_time)

    @model_validator(mode="after")
    def _claim_fits_the_status(self) -> Self:
        if (self.claim is not None) != (self.status in _WITH_CLAIM):
            raise ValueError("claim does not fit the status")
        if len({source.source_id for source in self.sources}) != len(self.sources):
            raise ValueError("a source_id is repeated")
        return self


# -- verification ---------------------------------------------------------


class CheckedRevision(_Shape):
    source_id: Id
    # The commit at which the verifier looked at the source.
    revision: Sha


class Verification(_Shape):
    """What one run found when it checked a finding itself. It has no text: ``reason`` is a code."""

    finding_id: Id
    decision: Literal["accepted", "rejected", "unresolved"]
    checked_revisions: Annotated[tuple[CheckedRevision, ...], Field(max_length=200)]
    verifier_run_id: Id
    # Opaque names of what the verifier ran or read. NCP keeps them and does not follow them.
    evidence_refs: Annotated[tuple[Id, ...], Field(max_length=50)]
    reason: Name

    @model_validator(mode="after")
    def _accepted_means_checked(self) -> Self:
        if len({checked.source_id for checked in self.checked_revisions}) != len(self.checked_revisions):
            raise ValueError("a source_id is repeated")
        if len(set(self.evidence_refs)) != len(self.evidence_refs):
            raise ValueError("an evidence_ref is repeated")
        if self.decision == "accepted" and not (self.checked_revisions and self.evidence_refs):
            raise ValueError("accepted needs checked_revisions and evidence_refs")
        return self


# -- proposal, decision, policy event --------------------------------------


Text = Annotated[str, Field(min_length=1, max_length=2000)]
Version = Annotated[int, Field(ge=1, le=2**53 - 1)]
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
# Names the serialization that a content digest is made of.
PROPOSAL_DIGEST = "ncp-policy-proposal/1"


def _sorted_once(ids: tuple[str, ...]) -> tuple[str, ...]:
    """A set has one spelling, so one content has one digest."""
    if list(ids) != sorted(set(ids)):
        raise ValueError("not sorted, or repeated")
    return ids


class Condition(_Shape):
    field: Name
    equals: Id


class Rule(_Shape):
    """``requires`` names the evidence there has to be where all of ``applies_when`` hold."""

    rule_id: Name
    text: Text
    applies_when: Annotated[tuple[Condition, ...], Field(min_length=1, max_length=20)]
    requires: Annotated[tuple[Name, ...], Field(min_length=1, max_length=20)]


class PolicyException(_Shape):
    """Where the rule does not apply. ``evidence_refs`` names the counterexample that shows why."""

    exception_id: Name
    text: Text
    applies_when: Annotated[tuple[Condition, ...], Field(min_length=1, max_length=20)]
    evidence_refs: Annotated[tuple[Id, ...], Field(min_length=1, max_length=50)]

    _once = field_validator("evidence_refs")(_sorted_once)


class PolicyScope(_Shape):
    """Where a policy applies. It repeats workspace and project: the digest covers the payload, not the envelope."""

    workspace_id: Id
    project_id: Id
    workflow: Name
    environment: Name
    cohort: Id


class Impact(_Shape):
    metric: Name
    direction: Literal["decrease", "increase", "unchanged"]


class Proposal(_Shape):
    """One version of a proposed policy. :func:`content_digest` covers every field here, and no field that is not."""

    proposal_id: Id
    version: Version
    base_policy_version: Id
    rule: Rule
    exceptions: Annotated[tuple[PolicyException, ...], Field(max_length=20)]
    scope: PolicyScope
    incident_ids: Annotated[tuple[Id, ...], Field(min_length=1, max_length=1000)]
    # Opaque names. Whoever wants to read one has to be authorized where it is kept.
    evidence_refs: Annotated[tuple[Id, ...], Field(min_length=1, max_length=1000)]
    owner: Id
    expires_at: Time
    expected_impact: Impact
    rollback_version: Id

    _once = field_validator("incident_ids", "evidence_refs")(_sorted_once)
    _time = field_validator("expires_at")(is_a_time)


def content_digest(proposal: Proposal) -> str:
    """What an approval is bound to: SHA-256 of ``[PROPOSAL_DIGEST, payload]`` as JSON.

    Keys sorted, no whitespace, ``\\uXXXX`` for everything outside ASCII, and no Unicode normalization.
    """
    return digest(PROPOSAL_DIGEST, proposal.model_dump(mode="json"))


class _AboutVersion(_Shape):
    proposal_id: Id
    version: Version
    content_digest: Digest
    scope: PolicyScope


class Decision(_AboutVersion):
    """What the owner decided about one exact version. It activates nothing."""

    replay_id: Id | None
    actor: Id
    decision: Literal["approve", "request_revision", "reject"]
    decision_time: Time
    # The policy that was in force when the owner decided.
    prior_version: Id

    _time = field_validator("decision_time")(is_a_time)

    @model_validator(mode="after")
    def _approval_rests_on_a_replay(self) -> Self:
        if self.decision == "approve" and self.replay_id is None:
            raise ValueError("approve needs replay_id")
        return self


class PolicyEvent(_AboutVersion):
    """What Sarathi did with an approved version, or found to be in force. NCP mirrors it."""

    # ``observed``: nothing was done. ``policy_version`` is what Sarathi found in force when it looked.
    event: Literal["activated", "rolled_back", "retired", "observed"]
    # The approval the activation rested on, and the person who asked for this. Not who sent the record.
    decision_record_id: Id | None
    actor: Id | None
    event_time: Time
    prior_version: Id
    # In force since.
    policy_version: Id

    _time = field_validator("event_time")(is_a_time)

    @model_validator(mode="after")
    def _somebody_asked_for_it(self) -> Self:
        if self.event != "observed" and (self.decision_record_id is None or self.actor is None):
            raise ValueError("decision_record_id and actor are missing")
        return self


# -- the envelope ---------------------------------------------------------


class _Envelope(_Shape):
    schema_version: Literal[1]
    record_id: Id
    workspace_id: Id
    project_id: Id
    pipeline_id: Id
    task_id: Id
    run_id: Id
    occurred_at: Annotated[str, Field(pattern=r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,6})?Z$")]

    @field_validator("occurred_at")
    @classmethod
    def _is_a_time(cls, value: str) -> str:
        datetime.fromisoformat(value)
        return value

    def digest(self) -> str:
        """Equal for two records that say the same, whatever fields they have that are not known here."""
        return digest("ncp-intelligence-record/1", self.model_dump(mode="json"))


class RetrievalRecord(_Envelope):
    """``retrieval.v1``: what one ``ncp_get_context`` put into the context. NCP to Sarathi."""

    kind: Literal["retrieval"]
    payload: Retrieval


class OutcomeRecord(_Envelope):
    """``outcome.v1``: how one attempt went. Sarathi to NCP."""

    kind: Literal["outcome"]
    payload: Outcome


class FindingRecord(_Envelope):
    """``finding.v1``: a finding as one reader may see it now. NCP to Sarathi, on request, and kept nowhere."""

    kind: Literal["finding"]
    payload: FindingState


class VerificationRecord(_Envelope):
    """``verification.v1``: what a run found when it checked a finding. Sarathi to NCP."""

    kind: Literal["verification"]
    payload: Verification

    @model_validator(mode="after")
    def _by_the_run_that_sends_it(self) -> Self:
        if self.payload.verifier_run_id != self.run_id:
            raise ValueError("verifier_run_id is not run_id")
        return self


class ProposalRecord(_Envelope):
    """``proposal.v1``: one version of a proposed policy. NCP to Sarathi."""

    kind: Literal["proposal"]
    payload: Proposal


class DecisionRecord(_Envelope):
    """``decision.v1``: what the owner decided about it. Sarathi to NCP, with the owner's own token."""

    kind: Literal["decision"]
    payload: Decision


class PolicyEventRecord(_Envelope):
    """``policy_event.v1``: what became of it. Sarathi to NCP, with the token of the service."""

    kind: Literal["policy_event"]
    payload: PolicyEvent


# What the ledger of ``[intelligence]`` keeps.
Record = Union[RetrievalRecord, OutcomeRecord]
AnyRecord = Union[RetrievalRecord, OutcomeRecord, FindingRecord, VerificationRecord, ProposalRecord, DecisionRecord,
                  PolicyEventRecord]
KINDS: dict[str, type[AnyRecord]] = {
    "retrieval": RetrievalRecord, "outcome": OutcomeRecord, "finding": FindingRecord,
    "verification": VerificationRecord, "proposal": ProposalRecord, "decision": DecisionRecord,
    "policy_event": PolicyEventRecord}
# Names for a later phase, refused until they have a schema. There are none now.
RESERVED_KINDS: tuple[str, ...] = ()


def parse_record(data: object) -> AnyRecord:
    """The record in ``data``, or :class:`RecordError`. Kind and version are looked at before anything else."""
    if not isinstance(data, Mapping):
        raise RecordError("invalid_record", "a record is a JSON object")
    kind, version = data.get("kind"), data.get("schema_version")
    model = KINDS.get(kind) if isinstance(kind, str) else None
    if model is None:
        raise RecordError("unknown_kind")
    if version is None:
        raise RecordError("invalid_record", "schema_version: missing")
    if type(version) is not int or version != SCHEMA_VERSION:  # True and 1.0 equal 1, but are not it.
        raise RecordError("unsupported_major_version")
    try:
        # From JSON, where an array is an array: in strict mode a Python list is no tuple.
        return model.model_validate_json(_dumps(data))
    except ValidationError as exc:
        raise RecordError("invalid_record", _describe(exc)) from None


def _dumps(data: Mapping[str, Any]) -> str:
    import json

    try:
        return json.dumps(data, allow_nan=False)
    except (TypeError, ValueError):
        raise RecordError("invalid_record", "not JSON") from None


def _describe(exc: ValidationError) -> str:
    problems = exc.errors(include_input=False, include_url=False, include_context=False)
    return "; ".join(dict.fromkeys(
        f"{'.'.join(map(str, problem['loc'])) or 'record'}: {problem['type']}" for problem in problems[:10]))
