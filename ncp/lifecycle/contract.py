"""Version 1 of the harness contract: the events, their payloads and results.

Five events tell NCP what a harness does. ``resolve_finding`` and
``verify_finding`` are for the findings of other tasks, and answer
``capability_unavailable`` unless ``[lifecycle] verified_findings`` is on. What
they carry are the records of :mod:`ncp.intelligence.records`.

A request is ``{version, event, request_id, payload}``. A response is
``{version, request_id, status, result | error, replayed}``. The Python SDK, the
stdio server and the MCP tool all go through these shapes, so they cannot drift.

The caller's identity is not a field. It comes from the process or connection.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from datetime import datetime
from importlib import resources
from pathlib import PurePosixPath
from typing import Annotated, Any, Literal, Self

from pydantic import (
    AfterValidator, BaseModel, ConfigDict, Field, StringConstraints, ValidationError, model_validator,
)

from ncp.intelligence.records import FindingRecord, Id, Time, is_a_time
from ncp.lifecycle.errors import ERROR_CODES, LifecycleError

MAJOR, MINOR = 1, 0
VERSION = f"{MAJOR}.{MINOR}"
MAX_TEXT = 20_000
MAX_FINDINGS = 20
_VERSION = re.compile(r"(\d{1,4})\.(\d{1,4})\Z")

_TOKEN = r"^[^\s\x00-\x1f\x7f]+$"


def repository_path(value: str) -> str:
    """A path relative to the root of the repository, in one spelling."""
    if value.startswith("/") or "\\" in value or any(ord(c) < 32 or ord(c) == 127 for c in value):
        raise ValueError("must be a relative path with forward slashes")
    parts = PurePosixPath(value).parts
    if not parts or ".." in parts:
        raise ValueError("must stay inside the repository")
    return "/".join(parts)


Token = Annotated[str, StringConstraints(min_length=1, max_length=256, pattern=_TOKEN)]
RepositoryId = Annotated[
    str, StringConstraints(min_length=1, max_length=200, pattern=r"^[A-Za-z0-9][A-Za-z0-9._/-]*$"),
    Field(description="Stable and chosen by the operator. Not a folder, a branch or an issue key.")]
Revision = Annotated[
    str, StringConstraints(pattern=r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$"),
    Field(description="A full commit SHA. A branch name does not say which revision it is.")]
RepoPath = Annotated[
    str, StringConstraints(min_length=1, max_length=512), AfterValidator(repository_path),
    Field(description="Relative to the root of the repository, with forward slashes, without '..'.")]
Symbol = Annotated[str, StringConstraints(min_length=1, max_length=200, pattern=_TOKEN)]
Paths = Annotated[list[RepoPath], Field(max_length=500)]
Symbols = Annotated[list[Symbol], Field(max_length=500)]
Ids = Annotated[list[Token], Field(max_length=200)]
Count = Annotated[int, Field(ge=0, le=2**53 - 1)]


class _Shape(BaseModel):
    # An unknown field is refused: a misspelt required_item_ids must not pass as "nothing is required".
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, allow_inf_nan=False)


class HostCapabilities(_Shape):
    modify_input: bool = Field(
        default=False, description="The host itself puts the context into the outbound request. "
        "Without it the integration is manual, whatever the transport.")
    report_delivery: bool = Field(
        default=False, description="The host can tell which items were in the request it sent.")


class Host(_Shape):
    name: Token
    version: Token | None = None
    capabilities: HostCapabilities = HostCapabilities()


class TaskStart(_Shape):
    repository_id: RepositoryId
    revision: Revision
    task_id: Token = Field(description="The issue key or another name of the task. It selects the pipeline.")
    host: Host
    workspace: str | None = Field(
        default=None, max_length=4096, description="Where the host works. It has to be the bound project.")
    run_id: Token | None = Field(
        default=None, description="Names this run of the task, for findings and verifications. Left out: NCP makes one "
                                  "up. The same run that is resumed has the same one.")


class BeforeModelCall(_Shape):
    task_handle: Token
    turn_id: Token
    attempt_id: Token
    text: str = Field(max_length=MAX_TEXT, description="What the turn is about. Only a digest of it is kept.")
    paths: Paths = Field(default_factory=list, description="Files the task changes or reads.")
    symbols: Symbols = Field(default_factory=list)
    max_tokens: int = Field(ge=1, le=1_000_000, description="What the host has left for this context.")
    required_item_ids: Ids = Field(
        default_factory=list, description="Must be in the context, whole. Otherwise the call is blocked.")
    revision: Revision | None = Field(default=None, description="If the task has moved on since it was started.")


class Usage(_Shape):
    source: Literal["measured", "estimated", "unavailable"]
    input_tokens: Count | None = None
    output_tokens: Count | None = None
    cache_read_tokens: Count = 0
    model: Token | None = None

    @model_validator(mode="after")
    def _numbers(self) -> Self:
        counted = self.input_tokens is not None and self.output_tokens is not None
        if counted == (self.source == "unavailable"):
            raise ValueError("measured and estimated need both token counts, unavailable has none")
        return self


Outcome = Literal["success", "failure", "cancelled", "timed_out", "unknown"]


class AfterModelCall(_Shape):
    task_handle: Token
    receipt_id: Token
    attempt_id: Token
    dispatch: Literal["sent", "not_sent", "unknown"]
    outcome: Outcome
    delivered_ids: Ids | None = Field(
        description="Items that were in the request as it was sent. null: not known. []: none.")
    used_ids: Ids | None = Field(
        default=None, description="null: nobody knows. []: known to be none. Delivery is not use.")
    verified_ids: Ids | None = Field(default=None, description="Checked by something other than the model.")
    usage: Usage = Usage(source="unavailable")
    summary: str | None = Field(
        default=None, max_length=2000, description="Kept, redacted, as the turn's private record. Optional.")

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if self.outcome == "success" and self.dispatch != "sent":
            raise ValueError("a call that was not sent has no success")
        if self.dispatch == "not_sent" and (self.delivered_ids or self.used_ids):
            raise ValueError("nothing is delivered or used by a call that was not sent")
        return self


class Evidence(_Shape):
    kind: Literal["test", "file", "commit"]
    ref: str = Field(
        min_length=1, max_length=512, pattern=_TOKEN,
        description="test: path::name. file: path, or path#anchor. commit: a full SHA.")
    revision: Revision

    @model_validator(mode="after")
    def _names_a_place(self) -> Self:
        if self.kind == "commit":
            if re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", self.ref) is None:
                raise ValueError("a commit is named by its full SHA")
        else:
            repository_path(self.path or "")
        return self

    @property
    def path(self) -> str | None:
        if self.kind == "commit":
            return None
        return self.ref.partition("::" if self.kind == "test" else "#")[0]


class Finding(_Shape):
    key: Token = Field(description="Names the finding within this task. The same key is the same finding.")
    text: str = Field(min_length=1, max_length=1000)
    evidence: list[Evidence] = Field(default_factory=list, max_length=10)
    paths: Paths = Field(default_factory=list, description="What the finding depends on.")
    symbols: Symbols = Field(default_factory=list)
    derived_from: Ids = Field(
        default_factory=list, description="Items out of this task's receipts that the text was made from. "
                                          "It is withheld as soon as one of them no longer holds.")
    propose: bool = Field(default=True, description="Queue it for a reviewer if it is eligible.")
    # The rest needs verified_findings.
    subject: Token | None = Field(
        default=None, description="What it is about, in words both sides use. Two findings that hold, have the same "
                                  "subject and state different values contradict each other.")
    effective_at: Time | None = Field(default=None, description="Since when it is so, in UTC. Left out: since now.")
    valid_until: Time | None = Field(default=None, description="It expires then.")

    @model_validator(mode="after")
    def _ends_after_it_begins(self) -> Self:
        is_a_time(self.effective_at)
        is_a_time(self.valid_until)
        if self.effective_at is not None and self.valid_until is not None and (
                datetime.fromisoformat(self.valid_until) <= datetime.fromisoformat(self.effective_at)):
            raise ValueError("valid_until is not after effective_at")
        return self


class TaskComplete(_Shape):
    task_handle: Token
    outcome: Outcome
    findings: list[Finding] = Field(default_factory=list, max_length=MAX_FINDINGS)

    @model_validator(mode="after")
    def _one_each(self) -> Self:
        if len({finding.key for finding in self.findings}) != len(self.findings):
            raise ValueError("findings: keys must differ")
        return self


class RepositoryChange(_Shape):
    repository_id: RepositoryId
    old_revision: Revision
    new_revision: Revision
    affected_paths: Annotated[list[RepoPath], Field(max_length=100_000)] | None = Field(
        description="Every path that differs. null: not known, so nothing is assumed to be unchanged.")
    kind: Literal["merge", "revision"] = "merge"


class ResolveFinding(_Shape):
    """Only an opaque id and where it belongs. Asking keeps nothing and changes nothing; each answer is made anew."""

    task_handle: Token
    finding_id: Token
    workspace_id: Id
    project_id: Id
    revision: Revision | None = Field(default=None, description="If the task has moved on since it was started.")


class VerifyFinding(_Shape):
    task_handle: Token
    record: dict[str, Any] = Field(
        description="verification.v1. Its envelope names the scope, the pipeline, the task and the run of this handle.")
    revision: Revision | None = Field(default=None, description="The one it was resolved for, if that was given then.")


EVENTS: dict[str, type[_Shape]] = {
    "on_task_start": TaskStart,
    "before_model_call": BeforeModelCall,
    "after_model_call": AfterModelCall,
    "on_task_complete": TaskComplete,
    "on_repository_change": RepositoryChange,
    "resolve_finding": ResolveFinding,
    "verify_finding": VerifyFinding,
}
# Those that need verified_findings.
FINDING_EVENTS = ("resolve_finding", "verify_finding")


# -- results --------------------------------------------------------------


class FindingCapability(_Shape):
    """The versions of the records this server speaks, and the scope they have here."""

    finding: Literal[1]
    verification: Literal[1]
    workspace_id: Id
    project_id: Id


class EffectiveCapabilities(_Shape):
    delivery: Literal["automatic", "manual"]
    report_delivery: bool
    knowledge: bool
    repository_change: bool
    findings: FindingCapability | None = Field(
        default=None, description="Left out unless this server resolves and verifies findings.")


class TaskStarted(_Shape):
    task_handle: Token
    repository_id: RepositoryId
    revision: Revision
    pipeline_id: Token
    principal: Token
    capabilities: EffectiveCapabilities
    max_context_tokens: int
    timeout_ms: int
    run_id: Token | None = Field(default=None, description="Left out unless capabilities.findings is there.")


class ReceiptItem(_Shape):
    item_id: Token
    item_revision: str = Field(description="Changes when the text of the item does.")
    scope: Literal["pipeline", "global"]
    required: bool
    reasons: list[str]
    estimated_tokens: int
    evidence_ids: list[str]
    entry: str = Field(description="The item as it is in the context. It was delivered if this text was sent whole.")


class EvidenceRef(_Shape):
    evidence_id: Token
    kind: Literal["test", "file", "commit"]
    ref: str
    revision: Revision


class Receipt(_Shape):
    receipt_id: Token | None = Field(description="null only if the ledger is down. There is nothing to report then.")
    status: Literal["ready", "empty", "degraded"]
    reason: str | None = Field(description="Why it is empty or degraded. A code, never a text from memory.")
    delivery: Literal["automatic", "manual"]
    revision: Revision
    context: str
    context_tokens: int
    budget_tokens: int
    items: list[ReceiptItem]
    evidence: list[EvidenceRef]
    withheld: dict[str, int] = Field(description="Relevant items that were left out, counted by reason.")
    finding_ids: Ids | None = Field(
        default=None, description="Findings of other tasks that may matter here. Not in the context, and not to be used "
                                  "before this run has resolved and verified them. Left out unless "
                                  "capabilities.findings is there.")


class AttemptClosed(_Shape):
    receipt_id: Token
    outcome: Outcome
    turn_id: Token | None = Field(description="The NCP turn that was recorded. Only for a success.")
    delivered: int | None
    omitted_ids: list[str] | None = Field(description="In the receipt, but not in what was sent. null: not known.")


class SavedFinding(_Shape):
    key: Token
    item_id: Token
    candidate_id: Token | None = Field(description="Queued for a reviewer under this id.")
    redactions: int
    note: str | None = None


class TaskClosed(_Shape):
    task_handle: Token
    outcome: Outcome
    findings: list[SavedFinding]
    abandoned_receipts: int


class ChangeRecorded(_Shape):
    repository_id: RepositoryId
    new_revision: Revision
    invalidated_ids: list[str]
    revalidation_ids: list[str] = Field(description="Queued for a reviewer.")
    withheld_ids: list[str] = Field(description="Summaries that were made from something invalidated.")


class FindingResolved(_Shape):
    finding: FindingRecord
    usable: bool = Field(
        description="It is current, and this run has accepted it as it is now. Otherwise it is no ground for anything.")
    verified: Literal["accepted", "rejected", "unresolved"] | None = Field(
        description="What this run said about it as it is now. null: nothing yet.")


class FindingVerified(_Shape):
    finding_id: Token
    record_id: Token
    status: Literal["accepted", "duplicate"] = Field(description="Whether the record is new here. Not its decision.")


RESULTS: dict[str, type[_Shape]] = {
    "on_task_start": TaskStarted,
    "before_model_call": Receipt,
    "after_model_call": AttemptClosed,
    "on_task_complete": TaskClosed,
    "on_repository_change": ChangeRecorded,
    "resolve_finding": FindingResolved,
    "verify_finding": FindingVerified,
}


# -- reading --------------------------------------------------------------


def require_version(version: object) -> None:
    """The first check of every request, before anything is read or written."""
    match = _VERSION.fullmatch(version) if isinstance(version, str) else None
    if match is None or int(match[1]) != MAJOR:
        raise LifecycleError("unsupported_version", f"this server speaks {VERSION}")


def parse_event(event: str, payload: object) -> _Shape:
    shape = EVENTS.get(event)
    if shape is None:
        raise LifecycleError("unknown_event")
    return parse(shape, payload)


def as_sent(told: _Shape) -> dict[str, Any]:
    """What a repeat of a request is compared by. Optional fields that came later only count if they are used.

    So a request that was sent before an upgrade is still the same request after it.
    """
    out = told.model_dump(mode="json")
    if isinstance(told, TaskStart) and told.run_id is None:
        del out["run_id"]
    for finding in out["findings"] if isinstance(told, TaskComplete) else ():
        for name in ("subject", "effective_at", "valid_until"):
            if finding[name] is None:
                del finding[name]
    return out


def parse(shape: type[_Shape], payload: object) -> Any:
    try:
        return shape.model_validate(payload)
    except ValidationError as exc:
        found = exc.errors(include_input=False, include_url=False)[0]
        # The place and the kind of the mistake. Not the message of an unknown field: its name is the caller's text.
        place = ".".join(str(part) for part in found["loc"] if isinstance(part, int) or str(part).isidentifier())
        raise LifecycleError("invalid_request", f"{place or 'payload'}: {found['msg']}"[:300]) from None


def answer(request_id: object, *, result: Mapping[str, Any] | None = None, error: LifecycleError | None = None,
           replayed: bool = False) -> dict[str, Any]:
    head: dict[str, Any] = {"version": VERSION, "request_id": request_id if isinstance(request_id, str) else None}
    if error is not None:
        return {**head, "status": "error", "error": error.to_dict()}
    return {**head, "status": "ok", "result": dict(result or {}), "replayed": replayed}


# -- the published schema -------------------------------------------------


def build_schema() -> dict[str, Any]:
    """The JSON Schema of version 1. ``schema/v1.json`` is this, and a test compares the two."""
    from pydantic.json_schema import models_json_schema

    shapes = [(shape, "validation") for shape in (*EVENTS.values(), *RESULTS.values())]
    _, defs = models_json_schema(shapes, ref_template="#/$defs/{model}")  # type: ignore[arg-type]
    definitions = defs["$defs"]

    def variant(event: str) -> dict[str, Any]:
        return {"type": "object", "properties": {
            "event": {"const": event}, "payload": {"$ref": f"#/$defs/{EVENTS[event].__name__}"}}}

    definitions["Request"] = {
        "type": "object", "additionalProperties": False, "required": ["version", "event", "request_id", "payload"],
        "properties": {
            "version": {"type": "string", "pattern": rf"^{MAJOR}\.\d+$"},
            "event": {"enum": list(EVENTS)},
            "request_id": {"type": "string", "minLength": 1, "maxLength": 256, "pattern": _TOKEN},
            "payload": {"type": "object"},
        },
        "oneOf": [variant(event) for event in EVENTS],
    }
    definitions["Error"] = {
        "type": "object", "additionalProperties": False,
        "required": ["code", "message", "retryable", "blocks_dispatch"],
        "properties": {
            "code": {"enum": list(ERROR_CODES)}, "message": {"type": "string"}, "retryable": {"type": "boolean"},
            "blocks_dispatch": {"type": "boolean"},
            "data": {"type": "object", "additionalProperties": {"type": "integer"}},
        },
    }
    head = {"version": {"type": "string"}, "request_id": {"type": ["string", "null"]}}
    definitions["Response"] = {"oneOf": [
        {"type": "object", "additionalProperties": False, "required": [*head, "status", "result", "replayed"],
         "properties": {**head, "status": {"const": "ok"}, "replayed": {"type": "boolean"}, "result": {
             "anyOf": [{"$ref": f"#/$defs/{shape.__name__}"} for shape in RESULTS.values()]}}},
        {"type": "object", "additionalProperties": False, "required": [*head, "status", "error"],
         "properties": {**head, "status": {"const": "error"}, "error": {"$ref": "#/$defs/Error"}}},
    ]}
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": f"NCP lifecycle contract {VERSION}",
        "oneOf": [{"$ref": "#/$defs/Request"}, {"$ref": "#/$defs/Response"}],
        "x-error-codes": {code: {"meaning": kind.meaning, "retryable": kind.retryable,
                                 "blocks_dispatch": kind.blocks_dispatch} for code, kind in ERROR_CODES.items()},
        "$defs": definitions,
    }


def published(name: str) -> dict[str, Any]:
    """``v1.json`` or ``examples.v1.json``, as shipped with the package."""
    return json.loads(resources.files("ncp.lifecycle").joinpath("schema", name).read_text(encoding="utf-8"))
