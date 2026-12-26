"""Validated, immutable data contracts for ``ncp.insights``.

Implements the Snapshot v1 contracts (Observation, Selection, Outcome, TaskInfo)
and strict boundary validators: schema versions, UTC timestamps, nonnegative
budgets, scoped IDs, and mandatory policy context.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
import hashlib
import json
import math
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from ncp.context_policy import AccessFilter
from ncp.types import ChunkSource

SCHEMA_VERSION_V1 = "v1"
SUPPORTED_SCHEMA_VERSIONS: frozenset[str] = frozenset({"v1", "1"})

SelectionStage = Literal["selected", "rank", "budget", "filtering", "unknown"]


class SnapshotValidationError(ValueError):
    """Raised when a snapshot, timestamp, budget, or scoped ID fails validation."""


class PolicyContextError(SnapshotValidationError):
    """Raised when required policy or scope context is missing or invalid."""


def normalize_schema_version(value: object) -> str:
    """Validate and normalize schema version to ``'v1'``."""
    if not isinstance(value, str) or value.strip() not in SUPPORTED_SCHEMA_VERSIONS:
        raise SnapshotValidationError(
            f"Unsupported schema_version {value!r}; expected one of {sorted(SUPPORTED_SCHEMA_VERSIONS)}"
        )
    return SCHEMA_VERSION_V1


def ensure_scoped_id(value: object, field_name: str = "id") -> str:
    """Validate a non-empty, whitespace-free identifier."""
    if not isinstance(value, str):
        raise SnapshotValidationError(f"{field_name} must be a non-empty string")
    stripped = value.strip()
    if not stripped or stripped != value or any(ch.isspace() for ch in value):
        raise SnapshotValidationError(f"{field_name} must be a non-empty string without whitespace")
    return value


def ensure_nonnegative(value: object, field_name: str = "budget") -> float:
    """Validate a finite nonnegative int/float (booleans rejected)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SnapshotValidationError(f"{field_name} must be a nonnegative number")
    numeric = float(value)
    if not math.isfinite(numeric) or numeric < 0.0:
        raise SnapshotValidationError(f"{field_name} must be finite and >= 0")
    return numeric


def ensure_nonnegative_int(value: object, field_name: str = "budget") -> int:
    """Validate a nonnegative integer (booleans and floats rejected)."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise SnapshotValidationError(f"{field_name} must be a nonnegative integer")
    if value < 0:
        raise SnapshotValidationError(f"{field_name} must be >= 0")
    return value


def ensure_utc_datetime(value: object, field_name: str = "timestamp") -> datetime:
    """Parse and require a timezone-aware UTC datetime.

    Accepts:
    - timezone-aware ``datetime`` (must have explicit UTC offset == 0)
    - ISO-8601 string with explicit ``Z`` or ``+00:00`` (or ``-00:00``) UTC offset
    - finite int/float Unix epoch seconds (interpreted explicitly as UTC)

    Rejects naive datetimes and non-UTC timezone offsets.
    """
    if isinstance(value, bool):
        raise SnapshotValidationError(f"{field_name} must be a UTC timestamp, not bool")
    if isinstance(value, (int, float)):
        numeric = float(value)
        if not math.isfinite(numeric):
            raise SnapshotValidationError(f"{field_name} must be a finite epoch timestamp")
        return datetime.fromtimestamp(numeric, tz=timezone.utc)
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            raise SnapshotValidationError(f"{field_name} must not be empty")
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(raw)
        except ValueError as exc:
            raise SnapshotValidationError(f"{field_name} is not a valid ISO-8601 timestamp: {exc}") from None
        value = parsed
    if not isinstance(value, datetime):
        raise SnapshotValidationError(f"{field_name} must be a UTC datetime or ISO-8601 string")
    if value.tzinfo is None or value.utcoffset() is None:
        raise SnapshotValidationError(f"{field_name} must be timezone-aware UTC (naive datetime rejected)")
    if value.utcoffset().total_seconds() != 0:
        raise SnapshotValidationError(
            f"{field_name} must use UTC (offset +00:00 / Z), got offset {value.utcoffset()}"
        )
    return value.astimezone(timezone.utc)


def access_filter_fingerprint(
    access_filter: AccessFilter | None,
    visible_pipelines: Sequence[str] | frozenset[str] | None = None,
) -> str:
    """Compute a deterministic hash representing the active authorization boundary."""
    payload: dict[str, Any] = {
        "access_filter": access_filter.describe() if access_filter is not None else None,
        "visible_pipelines": sorted(visible_pipelines) if visible_pipelines is not None else None,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()[:16]


class _ImmutableContract(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        allow_inf_nan=False,
        arbitrary_types_allowed=True,
    )


class InsightScope(_ImmutableContract):
    """Validated authorization and policy scope for read-only insights."""

    scope_id: str
    policy_revision: str
    principal_id: str | None = None
    as_of: datetime | None = None
    visible_pipelines: tuple[str, ...] | None = None
    access_filter: AccessFilter | None = None

    @field_validator("scope_id", "policy_revision")
    @classmethod
    def _validate_ids(cls, value: str, info: object) -> str:
        return ensure_scoped_id(value, getattr(info, "field_name", "id"))

    @field_validator("principal_id")
    @classmethod
    def _validate_principal_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return ensure_scoped_id(value, "principal_id")

    @field_validator("as_of", mode="before")
    @classmethod
    def _validate_as_of(cls, value: object) -> datetime | None:
        if value is None:
            return None
        return ensure_utc_datetime(value, "as_of")

    @field_validator("visible_pipelines", mode="before")
    @classmethod
    def _normalize_visible_pipelines(cls, value: object) -> tuple[str, ...] | None:
        if value is None:
            return None
        if isinstance(value, (str, bytes)) or not isinstance(value, Sequence | set | frozenset):
            raise SnapshotValidationError("visible_pipelines must be a sequence of pipeline IDs")
        items = [ensure_scoped_id(item, "visible_pipelines[]") for item in value]
        return tuple(sorted(set(items)))

    def allows(
        self,
        *,
        pipeline_id: str | None,
        scope: str = "pipeline",
        base_trust: float = 1.0,
        verified: bool = True,
        src: ChunkSource = "tool_result",
    ) -> bool:
        """Check whether an observation/item is visible under this scope."""
        if self.visible_pipelines is not None and scope != "global":
            if pipeline_id is None or pipeline_id not in self.visible_pipelines:
                return False
        if self.access_filter is not None:
            if not self.access_filter.allows_pipeline(pipeline_id):
                return False
            if self.access_filter.min_trust is not None and float(base_trust) < self.access_filter.min_trust:
                return False
            if self.access_filter.require_verified and not bool(verified):
                return False
            if self.access_filter.allowed_src is not None and src not in self.access_filter.allowed_src:
                return False
        return True

    @property
    def boundary_hash(self) -> str:
        """Canonical identity covering scope_id, principal_id, policy_revision, and filters."""
        payload = {
            "scope_id": self.scope_id,
            "principal_id": self.principal_id,
            "policy_revision": self.policy_revision,
            "filter": access_filter_fingerprint(self.access_filter, self.visible_pipelines),
        }
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()[:24]
        return f"{self.scope_id}:{self.policy_revision}:{digest}"


class Observation(_ImmutableContract):
    """Immutable Snapshot v1 observation record (no raw text required for reports)."""

    id: str
    revision: str = "1"
    source_event: str | None = None
    parent_ids: tuple[str, ...] = ()
    observed_at: datetime | None = None
    captured_at: datetime | None = None
    pipeline_id: str | None = None
    scope: Literal["pipeline", "global"] = "pipeline"
    scope_id: str | None = None
    provider: str | None = None
    src: ChunkSource = "tool_result"
    base_trust: float = Field(default=0.7, ge=0.0, le=1.0)
    verified: bool = False
    quarantined: bool = False
    claim_id: str | None = None
    key: str | None = None
    value_digest: str | None = None
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    expiry: datetime | None = None
    superseded_by: str | None = None
    aliased_to: str | None = None
    contradicted_by: tuple[str, ...] = ()
    dissent_from: str | None = None
    tombstoned: bool = False
    derivation_depth: int = Field(default=0, ge=0)
    independent_of: tuple[str, ...] = ()
    documented_independence: bool | None = None
    tokens: int = Field(default=0, ge=0)

    @field_validator("id", "revision")
    @classmethod
    def _validate_required_ids(cls, value: str, info: object) -> str:
        return ensure_scoped_id(value, getattr(info, "field_name", "id"))

    @field_validator("source_event", "pipeline_id", "scope_id", "provider", "claim_id", "superseded_by", "aliased_to", "dissent_from")
    @classmethod
    def _validate_optional_ids(cls, value: str | None, info: object) -> str | None:
        if value is None:
            return None
        return ensure_scoped_id(value, getattr(info, "field_name", "id"))

    @field_validator("parent_ids", "contradicted_by", "independent_of", mode="before")
    @classmethod
    def _normalize_id_tuples(cls, value: object, info: object) -> tuple[str, ...]:
        if value is None:
            return ()
        if isinstance(value, (str, bytes)) or not isinstance(value, Sequence | set | frozenset):
            raise SnapshotValidationError(f"{getattr(info, 'field_name', 'ids')} must be a sequence")
        return tuple(ensure_scoped_id(item, f"{getattr(info, 'field_name', 'ids')}[]") for item in value)

    @field_validator("observed_at", "captured_at", mode="before")
    @classmethod
    def _validate_observed_at(cls, value: object, info: object) -> datetime | None:
        if value is None:
            return None
        return ensure_utc_datetime(value, getattr(info, "field_name", "observed_at"))

    @field_validator("valid_from", "valid_to", "expiry", mode="before")
    @classmethod
    def _validate_optional_dt(cls, value: object, info: object) -> datetime | None:
        if value is None:
            return None
        return ensure_utc_datetime(value, getattr(info, "field_name", "timestamp"))

    @field_validator("tokens", mode="before")
    @classmethod
    def _validate_tokens(cls, value: object) -> int:
        return ensure_nonnegative_int(value, "tokens")


class Selection(_ImmutableContract):
    """Immutable Snapshot v1 retrieval selection trace."""

    candidate_id: str
    rank: int = Field(ge=0)
    tokens: int = Field(ge=0)
    stage: SelectionStage
    selected: bool
    observed_at: datetime | None = None
    revoked: bool = False
    pipeline_id: str | None = None
    scope: Literal["pipeline", "global"] = "pipeline"
    src: ChunkSource = "tool_result"
    base_trust: float = Field(default=0.7, ge=0.0, le=1.0)
    verified: bool = False
    filter_reason: str | None = None

    @field_validator("candidate_id")
    @classmethod
    def _validate_candidate_id(cls, value: str) -> str:
        return ensure_scoped_id(value, "candidate_id")

    @field_validator("tokens", mode="before")
    @classmethod
    def _validate_tokens(cls, value: object) -> int:
        return ensure_nonnegative_int(value, "tokens")

    @field_validator("observed_at", mode="before")
    @classmethod
    def _validate_observed_at(cls, value: object) -> datetime | None:
        if value is None:
            return None
        return ensure_utc_datetime(value, "observed_at")


class Outcome(_ImmutableContract):
    """Immutable Snapshot v1 outcome measurement."""

    task_id: str
    quality: float | None = Field(default=None, ge=0.0, le=1.0)
    tokens: int = Field(default=0, ge=0)
    model_family: str = "default"
    seed: int = 0
    outcome_id: str | None = None
    variant_id: str | None = None
    chunk_ids: tuple[str, ...] = ()
    status: Literal["ok", "timeout", "error", "unknown"] = "ok"
    grader_id: str = "deterministic"
    eval_source: str = "verifier"
    failure_category: str | None = None
    error_reason: str | None = None

    @field_validator("task_id", "model_family")
    @classmethod
    def _validate_ids(cls, value: str, info: object) -> str:
        return ensure_scoped_id(value, getattr(info, "field_name", "id"))

    @field_validator("tokens", mode="before")
    @classmethod
    def _validate_tokens(cls, value: object) -> int:
        return ensure_nonnegative_int(value, "tokens")


class TaskInfo(_ImmutableContract):
    """Immutable task visibility and active-status record."""

    task_id: str
    pipeline_id: str | None = None
    scope: Literal["pipeline", "global"] = "pipeline"
    status: Literal["open", "claimed", "running", "done", "failed", "cancelled"] = "open"
    affected_ids: tuple[str, ...] = ()

    @field_validator("task_id")
    @classmethod
    def _validate_task_id(cls, value: str) -> str:
        return ensure_scoped_id(value, "task_id")

    @property
    def is_active(self) -> bool:
        return self.status in {"open", "claimed", "running"}


class Snapshot(_ImmutableContract):
    """Snapshot v1: immutable, policy-scoped analysis input."""

    schema_version: str = SCHEMA_VERSION_V1
    scope_id: str
    policy_revision: str
    principal_id: str | None = None
    as_of: datetime
    turn_id: str
    task_class: str
    visible_pipelines: tuple[str, ...] | None = None
    access_filter: AccessFilter | None = None
    budget_tokens: int = Field(default=0, ge=0)
    search_complete: bool = True
    search_reasons: tuple[str, ...] = ()
    task_list_complete: bool = True
    task_list_error: str | None = None
    observations: tuple[Observation, ...] = ()
    selections: tuple[Selection, ...] = ()
    outcomes: tuple[Outcome, ...] = ()
    tasks: tuple[TaskInfo, ...] = ()

    @field_validator("schema_version", mode="before")
    @classmethod
    def _check_schema_version(cls, value: object) -> str:
        return normalize_schema_version(value)

    @field_validator("scope_id", "policy_revision", "turn_id", "task_class")
    @classmethod
    def _check_scoped_ids(cls, value: str, info: object) -> str:
        return ensure_scoped_id(value, getattr(info, "field_name", "id"))

    @field_validator("principal_id")
    @classmethod
    def _check_principal_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return ensure_scoped_id(value, "principal_id")

    @field_validator("as_of", mode="before")
    @classmethod
    def _check_as_of(cls, value: object) -> datetime:
        return ensure_utc_datetime(value, "as_of")

    @field_validator("budget_tokens", mode="before")
    @classmethod
    def _check_budget(cls, value: object) -> int:
        return ensure_nonnegative_int(value, "budget_tokens")

    @field_validator("visible_pipelines", mode="before")
    @classmethod
    def _check_visible_pipelines(cls, value: object) -> tuple[str, ...] | None:
        if value is None:
            return None
        if isinstance(value, (str, bytes)) or not isinstance(value, Sequence | set | frozenset):
            raise SnapshotValidationError("visible_pipelines must be a sequence")
        return tuple(sorted({ensure_scoped_id(item, "visible_pipelines[]") for item in value}))

    @model_validator(mode="after")
    def _require_policy_context(self) -> "Snapshot":
        if not self.policy_revision or not self.scope_id:
            raise PolicyContextError("Snapshot requires both scope_id and policy_revision")
        return self

    def insight_scope(self) -> InsightScope:
        return InsightScope(
            scope_id=self.scope_id,
            policy_revision=self.policy_revision,
            principal_id=self.principal_id,
            as_of=self.as_of,
            visible_pipelines=self.visible_pipelines,
            access_filter=self.access_filter,
        )


def parse_scope_context(
    scope: InsightScope | Snapshot | Mapping[str, Any] | str,
    *,
    policy_revision: str | None = None,
) -> InsightScope:
    """Resolve and strictly validate a caller-supplied scope/policy context.

    Refuses missing policy context (missing ``policy_revision`` or ``scope_id``).
    """
    if isinstance(scope, Snapshot):
        return scope.insight_scope()
    if isinstance(scope, InsightScope):
        return scope
    if isinstance(scope, Mapping):
        if "scope_id" not in scope or "policy_revision" not in scope:
            raise PolicyContextError("Missing policy context: scope requires 'scope_id' and 'policy_revision'")
        return InsightScope(
            scope_id=scope["scope_id"],
            policy_revision=scope["policy_revision"],
            principal_id=scope.get("principal_id"),
            as_of=scope.get("as_of"),
            visible_pipelines=scope.get("visible_pipelines"),
            access_filter=scope.get("access_filter"),
        )
    if isinstance(scope, str):
        if not policy_revision:
            raise PolicyContextError("Missing policy context: policy_revision is required when scope is a string")
        return InsightScope(scope_id=scope, policy_revision=policy_revision)
    raise PolicyContextError(f"Invalid scope context type: {type(scope).__name__}")
