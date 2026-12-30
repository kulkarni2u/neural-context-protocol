"""``retrieval.v1`` and ``outcome.v1``: the shapes, and what makes a record valid.

A record names things and counts them. It has no field for text that somebody
wrote: no excerpt, prompt, answer or note. Fields that are not known here are
ignored and never kept, so a newer sender cannot put one in either.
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


Record = Union[RetrievalRecord, OutcomeRecord]
KINDS: dict[str, type[RetrievalRecord] | type[OutcomeRecord]] = {
    "retrieval": RetrievalRecord, "outcome": OutcomeRecord}
# Named by the shared plan for phases 8 and 9. Refused until they have a schema.
RESERVED_KINDS = ("finding", "verification", "proposal", "decision")


def parse_record(data: object) -> Record:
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
