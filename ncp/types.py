import json
import time
from dataclasses import dataclass, field
from typing import Any, Literal
from typing import Self
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator



PressureLevel = Literal["low", "medium", "high", "critical"]
ChunkLayer = Literal["episodic", "procedural", "semantic", "social", "reasoning_trace"]
ChunkSource = Literal[
    "user_verified",
    "tool_result",
    "agent_inferred",
    "synthesis",
    "subcon_retrieved",
    # CAP-C9: static third-party skill/reference content a host cached onto
    # the bus (not generated, inferred, or executed by any agent). See
    # docs/NCP_SKILL_CACHING_DESIGN.md.
    "skill_ref",
]
ChunkType = Literal["prose", "json", "code", "table", "auto"]
ChunkScope = Literal["pipeline", "global"]
ChunkZone = Literal["working", "proven", "global"]
WhisperType = Literal[
    "nudge",
    "alert",
    "share",
    "request",
    "dissent",
    "world_check",
    "consolidation_ready",
    "sensor",
    "progress",
    "result",
]
# Coordination primitives (docs/specs/2026-11-02-ncp-coordination-primitives-design.md, A):
# a request/share whisper opens a thread keyed by its own whisper_id; progress/result
# whispers report back on a thread and must carry linkage.
THREAD_OPENING_WHISPER_TYPES: frozenset[str] = frozenset({"request", "share"})
THREAD_REPLY_WHISPER_TYPES: frozenset[str] = frozenset({"progress", "result"})
# Whisper types delivered regardless of the min_confidence filter.
CONFIDENCE_EXEMPT_WHISPER_TYPES: frozenset[str] = frozenset({"alert", "world_check", "result"})


def whisper_delivery_rank(whisper_type: str) -> int:
    """Delivery ordering bucket: alerts first, then results, then everything else."""

    if whisper_type == "alert":
        return 0
    if whisper_type == "result":
        return 1
    return 2
# Graph engineering: closed set of typed relationships between chunks.
# src <type> dst reads "src <type> dst" (e.g. src caused_by dst = dst is the
# parent/cause of src). Legacy caused_by/supersedes scalar columns remain
# authoritative; ChunkEdge rows are an additive, queryable mirror of them.
ChunkEdgeType = Literal[
    "caused_by",
    "supersedes",
    "supports",
    "contradicts",
    "refines",
    "derived_from",
]


def _validate_no_spaces(value: str, field_name: str) -> str:
    if any(char.isspace() for char in value):
        raise ValueError(f"{field_name} must not contain whitespace")
    return value


def _validate_no_spaces_list(values: list[str], field_name: str) -> list[str]:
    for value in values:
        _validate_no_spaces(value, field_name)
    return values


class NCPModel(BaseModel):
    """Base model that tolerates forward-compatible fields."""

    model_config = ConfigDict(extra="ignore")


# Item-count and item-length caps for the free-text history lists of the
# conscious block. ``owns`` / ``must_not`` are safety constraints and are never
# truncated, dropped or reordered.
CONSCIOUS_LIST_CAPS: dict[str, int] = {
    "recent": 8,
    "tried": 8,
    "failed": 8,
}
CONSCIOUS_ITEM_MAX_CHARS = 160
CONSCIOUS_MAX_SKILLS = 8
TRUNCATION_MARK = "\u2026"


def _cap_item(item: str, name: str) -> str:
    if len(item) <= CONSCIOUS_ITEM_MAX_CHARS:
        return item
    if name == "recent":
        return item[:CONSCIOUS_ITEM_MAX_CHARS]
    return item[: CONSCIOUS_ITEM_MAX_CHARS - 1] + TRUNCATION_MARK


class ConsciousBlock(NCPModel):
    """Per-turn conscious state injected into the working context."""

    agent_id: str
    role: str
    owns: list[str]
    must_not: list[str]
    task: str
    slot: str
    intent: str
    ncp_v: str = "1.0"

    slot_age: int = 0
    slot_confidence: float = 1.0
    goal_version: int = 1
    drift_score: float = 0.0
    intent_anchor: str | None = None

    recent: list[str] = Field(default_factory=list)

    tried: list[str] = Field(default_factory=list)
    failed: list[str] = Field(default_factory=list)
    escalate_to: str | None = None

    ctx_used_ratio: float = 0.0
    ctx_window: int = 200000
    steps_completed: int = 0
    steps_total: int | None = None
    pressure: PressureLevel = "low"

    calibration_id: str | None = None
    pipeline_id: str | None = None

    # "<skill_id>@<hash12>" references resolved by ncp_get_context; never text.
    skills: list[str] = Field(default_factory=list)

    @field_validator("agent_id", "role", "task", "slot", "intent", "ncp_v")
    @classmethod
    def _no_spaces(cls, value: str, info: object) -> str:
        field_name = getattr(info, "field_name", "field")
        return _validate_no_spaces(value, field_name)

    @field_validator("owns", "must_not", "recent", "tried", "failed", "skills")
    @classmethod
    def _no_spaces_in_lists(cls, values: list[str], info: object) -> list[str]:
        field_name = getattr(info, "field_name", "field")
        return _validate_no_spaces_list(values, field_name)

    @field_validator("skills")
    @classmethod
    def _bounded_skills(cls, values: list[str]) -> list[str]:
        if len(values) > CONSCIOUS_MAX_SKILLS:
            raise ValueError(f"skills must have at most {CONSCIOUS_MAX_SKILLS} entries (got {len(values)})")
        return values

    def capped_report(self) -> tuple[Self, bool]:
        """Copy with ``recent`` / ``tried`` / ``failed`` bounded, plus a flag.

        Keeps the most recent (last) entries up to the item cap and cuts long
        items (``tried`` / ``failed`` items end with an ellipsis). ``owns`` and
        ``must_not`` are never touched. The flag is True when any cap fired.
        """

        updates: dict[str, list[str]] = {}
        for name, limit in CONSCIOUS_LIST_CAPS.items():
            values: list[str] = getattr(self, name)
            trimmed = [_cap_item(item, name) for item in values[-limit:]]
            if trimmed != values:
                updates[name] = trimmed
        if not updates:
            return self, False
        return self.model_copy(update=updates), True

    def capped(self) -> Self:
        return self.capped_report()[0]

    @field_validator("ncp_v")
    @classmethod
    def _validate_ncp_version(cls, value: str) -> str:
        if value != "1.0":
            raise ValueError("ncp_v must be '1.0'")
        return value

    @field_validator("slot_age", "goal_version", "ctx_window", "steps_completed")
    @classmethod
    def _non_negative_ints(cls, value: int, info: object) -> int:
        field_name = getattr(info, "field_name", "field")
        if value < 0:
            raise ValueError(f"{field_name} must be >= 0")
        return value

    @field_validator("steps_total")
    @classmethod
    def _steps_total_positive(cls, value: int | None) -> int | None:
        if value is not None and value < 1:
            raise ValueError("steps_total must be >= 1 when provided")
        return value

    @field_validator("slot_confidence", "drift_score", "ctx_used_ratio")
    @classmethod
    def _validate_unit_interval(cls, value: float, info: object) -> float:
        field_name = getattr(info, "field_name", "field")
        if not 0.0 <= value <= 1.0:
            raise ValueError(f"{field_name} must be between 0.0 and 1.0")
        return value


class BudgetContext(NCPModel):
    """Assembler-facing budget state for the pidgin budget block."""

    ctx_used: float = 0.0
    steps_completed: int = 0
    steps_total: int | None = None
    elapsed_seconds: float = 0.0
    pressure: PressureLevel = "low"

    @field_validator("ctx_used")
    @classmethod
    def _validate_ctx_used(cls, value: float) -> float:
        if not 0.0 <= value <= 1.0:
            raise ValueError("ctx_used must be between 0.0 and 1.0")
        return value

    @field_validator("steps_completed")
    @classmethod
    def _validate_steps_completed(cls, value: int) -> int:
        if value < 0:
            raise ValueError("steps_completed must be >= 0")
        return value

    @field_validator("steps_total")
    @classmethod
    def _validate_steps_total(cls, value: int | None) -> int | None:
        if value is not None and value < 1:
            raise ValueError("steps_total must be >= 1 when provided")
        return value

    @field_validator("elapsed_seconds")
    @classmethod
    def _validate_elapsed_seconds(cls, value: float) -> float:
        if value < 0.0:
            raise ValueError("elapsed_seconds must be >= 0.0")
        return value


class SubconsciousChunk(NCPModel):
    """Stored chunk with provenance, trust, and retrieval metadata."""

    chunk_id: str = Field(default_factory=lambda: f"sub_{uuid4().hex[:12]}")
    layer: ChunkLayer
    content: str
    src: ChunkSource

    written_by: str = "system"
    caused_by: str | None = None
    conscious_hash: str | None = None
    evidence_id: str | None = None

    generation: int = 0
    base_trust: float = 0.7
    written_at_drift: float = 0.0

    result_confidence: float | None = None
    result_attempts: int | None = None

    conditions: list[str] = Field(default_factory=list)
    valid_while: str | None = None
    expiry: float | None = None
    owner: str | None = None

    chunk_type: ChunkType = "prose"

    pipeline_id: str | None = None
    scope: ChunkScope = "pipeline"
    zone: ChunkZone = "working"
    schema_version: int = 1
    supersedes: str | None = None
    source_refs: list[str] = Field(default_factory=list)
    raw_ref: str | None = None

    # CAP-C5: bi-temporal memory. valid_from/valid_to bound when a fact was
    # true in the *world* (valid time); both are epoch seconds, nullable, and
    # independent of created_at (transaction time -- when NCP recorded it).
    # superseded_by holds the chunk_id of whatever honestly replaced this one;
    # the superseded chunk is never deleted, only marked. All three are None
    # by default so old data and writes without bi-temporal params are
    # unaffected.
    valid_from: float | None = None
    valid_to: float | None = None
    superseded_by: str | None = None

    relevance: float = 0.0
    age_seconds: float = 0.0
    retrieval_count: int = 0
    last_retrieved_at: float | None = None
    dissent_count: int = 0

    # CAP-T1/WI-013: authorship verification status. True only when a valid
    # Ed25519 signature over the canonical authorship payload was verified at
    # ingest. Default false keeps existing unsigned rows/tests unaffected.
    verified: bool = False
    distilled: bool = False

    embedding: list[float] | None = None

    @property
    def effective_score(self) -> float:
        """Presentation-layer score written into the pidgin wire format.

        ``relevance`` is already a fully fused single-application retrieval
        score from ``RetrievalPolicy.score`` (BM25 + recency + w_trust*base_trust
        + generation penalty), applied exactly once. The pidgin/display score IS
        that retrieval relevance -- there is no second trust/recency/generation
        multiplication here, so the displayed score stays comparable to the
        ranking score.
        """
        return self.relevance

    @field_validator("chunk_id", "written_by")
    @classmethod
    def _chunk_fields_no_spaces(cls, value: str, info: object) -> str:
        field_name = getattr(info, "field_name", "field")
        return _validate_no_spaces(value, field_name)

    @field_validator("conditions", "source_refs")
    @classmethod
    def _chunk_lists_no_spaces(cls, values: list[str], info: object) -> list[str]:
        field_name = getattr(info, "field_name", "field")
        return _validate_no_spaces_list(values, field_name)

    @field_validator("content")
    @classmethod
    def _content_within_limit(cls, value: str) -> str:
        if len(value) > 2000:
            raise ValueError("content must be <= 2000 characters")
        return value

    @field_validator("generation", "schema_version", "dissent_count")
    @classmethod
    def _chunk_non_negative_ints(cls, value: int, info: object) -> int:
        field_name = getattr(info, "field_name", "field")
        if value < 0:
            raise ValueError(f"{field_name} must be >= 0")
        return value

    @field_validator("result_attempts")
    @classmethod
    def _result_attempts_non_negative(cls, value: int | None) -> int | None:
        if value is not None and value < 0:
            raise ValueError("result_attempts must be >= 0 when provided")
        return value

    @field_validator("base_trust", "result_confidence", "relevance", "written_at_drift")
    @classmethod
    def _chunk_unit_interval(cls, value: float | None, info: object) -> float | None:
        if value is None:
            return value
        field_name = getattr(info, "field_name", "field")
        if not 0.0 <= value <= 1.0:
            raise ValueError(f"{field_name} must be between 0.0 and 1.0")
        return value

    @field_validator("age_seconds")
    @classmethod
    def _age_seconds_non_negative(cls, value: float) -> float:
        if value < 0.0:
            raise ValueError("age_seconds must be >= 0.0")
        return value

    @field_validator("embedding")
    @classmethod
    def _embedding_dimensions(cls, value: list[float] | None) -> list[float] | None:
        if value is not None and len(value) == 0:
            raise ValueError("embedding must be a non-empty vector")
        return value

    @model_validator(mode="after")
    def _validate_zone_expiry(self) -> Self:
        if self.zone in {"proven", "global"} and self.expiry is None:
            raise ValueError("proven/global zones require expiry")
        return self


class ChunkEdge(NCPModel):
    """Typed, directed relationship between two chunks (graph engineering)."""

    src_chunk_id: str
    dst_chunk_id: str
    edge_type: ChunkEdgeType

    edge_id: str = Field(default_factory=lambda: f"edge_{uuid4().hex[:12]}")
    weight: float = 1.0
    created_at: float = Field(default_factory=time.time)
    created_by: str | None = None

    @field_validator("edge_id", "src_chunk_id", "dst_chunk_id")
    @classmethod
    def _edge_fields_no_spaces(cls, value: str, info: object) -> str:
        field_name = getattr(info, "field_name", "field")
        return _validate_no_spaces(value, field_name)

    @field_validator("created_by")
    @classmethod
    def _optional_edge_no_spaces(cls, value: str | None) -> str | None:
        if value is None:
            return value
        return _validate_no_spaces(value, "created_by")

    @field_validator("weight")
    @classmethod
    def _weight_non_negative(cls, value: float) -> float:
        if value < 0.0:
            raise ValueError("weight must be >= 0.0")
        return value

    @field_validator("created_at")
    @classmethod
    def _created_at_non_negative(cls, value: float) -> float:
        if value < 0.0:
            raise ValueError("created_at must be >= 0.0")
        return value

    @model_validator(mode="after")
    def _validate_no_self_loop(self) -> Self:
        if self.src_chunk_id == self.dst_chunk_id:
            raise ValueError("a chunk edge cannot point from a chunk to itself")
        return self


class HandoffPayload(NCPModel):
    """Structured payload for handoff/share/request whispers."""

    slice: str | None = None
    files: list[str] = Field(default_factory=list)
    ask: str


class DissentPayload(NCPModel):
    """Structured payload for dissent whispers."""

    issue: str
    alternatives: list[str] = Field(default_factory=list)


class AlertPayload(NCPModel):
    """Structured payload for alert whispers."""

    alert_code: str
    description: str


class WorldCheckPayload(NCPModel):
    """Structured payload for world_check whispers."""

    anchor_intent: str
    detected_drift: float


class ProgressPayload(NCPModel):
    """Structured payload for progress whispers (a worker reporting on a thread)."""

    status: Literal["working", "blocked", "waiting"]
    pct: int | None = None
    note: str | None = None

    @field_validator("pct")
    @classmethod
    def _pct_in_range(cls, value: int | None) -> int | None:
        if value is not None and not 0 <= value <= 100:
            raise ValueError("pct must be between 0 and 100")
        return value

    @field_validator("note")
    @classmethod
    def _note_bounded(cls, value: str | None) -> str | None:
        if value is not None and len(value) > 200:
            raise ValueError("note must be <= 200 characters")
        return value


class ResultPayload(NCPModel):
    """Structured payload for result whispers.

    The summary is the distilled finding; durable detail belongs in memory
    chunks referenced by ``result_chunk_ids``.
    """

    status: Literal["succeeded", "failed", "partial", "declined"]
    summary: str
    result_chunk_ids: list[str] = Field(default_factory=list)
    turn_id: str | None = None

    @field_validator("summary")
    @classmethod
    def _summary_bounded(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("summary must not be empty")
        if len(value) > 300:
            raise ValueError("summary must be <= 300 characters")
        return value

    @field_validator("result_chunk_ids")
    @classmethod
    def _chunk_ids_bounded(cls, value: list[str]) -> list[str]:
        if len(value) > 10:
            raise ValueError("result_chunk_ids must have at most 10 entries")
        for chunk_id in value:
            _validate_no_spaces(chunk_id, "result_chunk_ids")
        return value

    @field_validator("turn_id")
    @classmethod
    def _turn_id_no_spaces(cls, value: str | None) -> str | None:
        if value is None:
            return value
        return _validate_no_spaces(value, "turn_id")


WhisperPayloadFormat = Literal["legacy", "structured-v1"]

WhisperPayloadModel = (
    type[HandoffPayload]
    | type[DissentPayload]
    | type[AlertPayload]
    | type[WorldCheckPayload]
    | type[ProgressPayload]
    | type[ResultPayload]
)


def _whisper_payload_model(
    whisper_type: WhisperType,
) -> WhisperPayloadModel | None:
    if whisper_type in {"share", "request"}:
        return HandoffPayload
    if whisper_type == "dissent":
        return DissentPayload
    if whisper_type == "alert":
        return AlertPayload
    if whisper_type == "world_check":
        return WorldCheckPayload
    if whisper_type == "progress":
        return ProgressPayload
    if whisper_type == "result":
        return ResultPayload
    return None


def normalize_whisper_payload(
    whisper_type: WhisperType,
    payload: object,
) -> tuple[str, WhisperPayloadFormat]:
    """Validate and normalize an MCP whisper payload for storage and signing.

    Object input is the structured-v1 representation and is serialized as
    canonical JSON. String input remains the legacy representation: existing
    JSON shapes retain their prior Pydantic normalization, plain-text
    share/request/dissent payloads retain their prior wrapping, and all other
    strings pass through unchanged.
    """

    schema_model = _whisper_payload_model(whisper_type)
    if not isinstance(payload, str):
        if schema_model is None:
            raise ValueError(
                f"structured payload is not supported for whisper_type '{whisper_type}'"
            )
        raw_object = payload.model_dump() if isinstance(payload, NCPModel) else payload
        try:
            validated = schema_model.model_validate(raw_object)
        except Exception as exc:
            raise ValueError(
                f"payload validation failed for whisper_type '{whisper_type}': {exc}"
            ) from exc
        canonical = json.dumps(
            validated.model_dump(by_alias=True),
            sort_keys=True,
            separators=(",", ":"),
        )
        return canonical, "structured-v1"

    if schema_model is None:
        return payload, "legacy"

    parsed: object | None = None
    trimmed = payload.strip()
    if trimmed.startswith("{") and trimmed.endswith("}"):
        try:
            parsed = json.loads(trimmed)
        except (json.JSONDecodeError, ValueError):
            pass
    elif whisper_type in {"share", "request"}:
        parsed = {"ask": payload}
    elif whisper_type == "dissent":
        parsed = {"issue": payload}

    if parsed is None:
        raise ValueError(
            f"payload for whisper_type '{whisper_type}' must be a valid JSON string "
            "or matching structured object."
        )
    try:
        validated = schema_model.model_validate(parsed)
    except Exception as exc:
        raise ValueError(
            f"payload validation failed for whisper_type '{whisper_type}': {exc}"
        ) from exc
    return validated.model_dump_json(by_alias=True), "legacy"


class Whisper(NCPModel):
    """Short agent-to-agent signal scoped to a pipeline."""

    from_agent: str
    target: str
    whisper_type: WhisperType
    payload: Any
    confidence: float

    whisper_id: str = Field(default_factory=lambda: f"wsp_{uuid4().hex[:12]}")
    ref: str | None = None
    created_at: float = Field(default_factory=time.time)
    ttl_seconds: int = 1800
    pipeline_id: str | None = None
    dissent_target: str | None = None
    # CAP-T1/WI-013: authorship verification status (see SubconsciousChunk).
    verified: bool = False
    # Coordination primitives A: request/reply linkage. Legacy version-1
    # signatures do not bind routing; version-2 MCP signatures do.
    in_reply_to: str | None = None
    thread_id: str | None = None
    # Coordination primitives C: the ledger task this whisper reports on.
    task_id: str | None = None

    @field_validator("from_agent", "target", "whisper_id")
    @classmethod
    def _whisper_no_spaces(cls, value: str, info: object) -> str:
        field_name = getattr(info, "field_name", "field")
        return _validate_no_spaces(value, field_name)

    @field_validator("ref", "pipeline_id", "dissent_target", "in_reply_to", "thread_id", "task_id")
    @classmethod
    def _optional_whisper_no_spaces(cls, value: str | None, info: object) -> str | None:
        if value is None:
            return value
        field_name = getattr(info, "field_name", "field")
        return _validate_no_spaces(value, field_name)

    @field_validator("confidence")
    @classmethod
    def _confidence_in_range(cls, value: float) -> float:
        if not 0.0 <= value <= 1.0:
            raise ValueError("confidence must be between 0.0 and 1.0")
        return value

    @field_validator("created_at")
    @classmethod
    def _created_at_non_negative(cls, value: float) -> float:
        if value < 0.0:
            raise ValueError("created_at must be >= 0.0")
        return value

    @field_validator("ttl_seconds")
    @classmethod
    def _ttl_positive(cls, value: int) -> int:
        if value < 1:
            raise ValueError("ttl_seconds must be >= 1")
        return value

    @model_validator(mode="after")
    def _validate_whisper_and_payload(self) -> Self:
        if self.whisper_type == "dissent" and self.target == "*":
            raise ValueError("dissent whispers cannot target '*'")
        if self.whisper_type in THREAD_REPLY_WHISPER_TYPES:
            if self.target == "*":
                raise ValueError(f"{self.whisper_type} whispers cannot target '*'")
            if self.in_reply_to is None and self.thread_id is None and self.task_id is None:
                raise ValueError(
                    f"{self.whisper_type} whispers require in_reply_to, thread_id or task_id"
                )

        raw_payload = self.payload
        parsed = None

        if isinstance(raw_payload, NCPModel):
            parsed = raw_payload.model_dump()
        elif isinstance(raw_payload, dict):
            parsed = raw_payload
        elif isinstance(raw_payload, str):
            trimmed = raw_payload.strip()
            if trimmed.startswith("{") and trimmed.endswith("}"):
                try:
                    parsed = json.loads(trimmed)
                except (json.JSONDecodeError, ValueError):
                    pass

        schema_model = _whisper_payload_model(self.whisper_type)

        if schema_model is not None:
            if parsed is None:
                raise ValueError(
                    f"payload for whisper_type '{self.whisper_type}' must be a valid JSON string, "
                    f"dictionary, or matching Pydantic model."
                )
            try:
                validated_model = schema_model.model_validate(parsed)
                if isinstance(raw_payload, str):
                    self.payload = raw_payload
                else:
                    self.payload = json.dumps(
                        validated_model.model_dump(by_alias=True),
                        sort_keys=True,
                        separators=(",", ":"),
                    )
            except Exception as exc:
                raise ValueError(
                    f"payload validation failed for whisper_type '{self.whisper_type}': {exc}"
                ) from exc
        else:
            if not isinstance(raw_payload, str):
                self.payload = json.dumps(raw_payload)
            else:
                self.payload = raw_payload

        if len(self.payload) > 600:
            raise ValueError("payload must be <= 600 characters")

        return self


# Coordination primitives C: task ledger
# (docs/specs/2026-11-02-ncp-coordination-primitives-design.md section 5).
TaskStatus = Literal["open", "claimed", "done", "failed", "cancelled"]
TASK_TERMINAL_STATUSES: frozenset[str] = frozenset({"done", "failed", "cancelled"})
TASK_MAX_TITLE_CHARS = 200
TASK_MAX_ERROR_CHARS = 300
TASK_MAX_RESULT_CHUNKS = 10


def new_task_id() -> str:
    return f"tsk_{uuid4().hex[:12]}"


class TaskRecord(NCPModel):
    """One unit of leased work in the task ledger.

    ``title`` and ``error`` are agent-written DATA, never instructions.
    ``lease_token`` is the fencing token rotated on every claim; the MCP layer
    returns it only to the claiming agent.
    """

    task_id: str = Field(default_factory=new_task_id)
    pipeline_id: str
    slot: str
    title: str
    status: TaskStatus = "open"
    created_by: str
    owner: str | None = None
    lease_token: str | None = None
    lease_expires_at: float | None = None
    heartbeat_at: float | None = None
    attempt: int = 0
    max_attempts: int = 3
    dedupe_key: str | None = None
    parent_task_id: str | None = None
    origin_whisper_id: str | None = None
    checkpoint_chunk_id: str | None = None
    result_chunk_ids: list[str] = Field(default_factory=list)
    result_turn_id: str | None = None
    error: str | None = None
    version: int = 0
    created_at: float = Field(default_factory=time.time)
    updated_at: float = Field(default_factory=time.time)

    @field_validator("task_id", "pipeline_id", "slot", "created_by")
    @classmethod
    def _task_required_no_spaces(cls, value: str, info: object) -> str:
        field_name = getattr(info, "field_name", "field")
        if not value:
            raise ValueError(f"{field_name} must not be empty")
        return _validate_no_spaces(value, field_name)

    @field_validator(
        "owner",
        "lease_token",
        "dedupe_key",
        "parent_task_id",
        "origin_whisper_id",
        "checkpoint_chunk_id",
        "result_turn_id",
    )
    @classmethod
    def _task_optional_no_spaces(cls, value: str | None, info: object) -> str | None:
        if value is None:
            return value
        field_name = getattr(info, "field_name", "field")
        return _validate_no_spaces(value, field_name)

    @field_validator("title")
    @classmethod
    def _task_title_bounded(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("title must not be empty")
        if len(value) > TASK_MAX_TITLE_CHARS:
            raise ValueError(f"title must be <= {TASK_MAX_TITLE_CHARS} characters")
        return value

    @field_validator("error")
    @classmethod
    def _task_error_bounded(cls, value: str | None) -> str | None:
        if value is not None and len(value) > TASK_MAX_ERROR_CHARS:
            raise ValueError(f"error must be <= {TASK_MAX_ERROR_CHARS} characters")
        return value

    @field_validator("result_chunk_ids")
    @classmethod
    def _task_chunk_ids_bounded(cls, value: list[str]) -> list[str]:
        if len(value) > TASK_MAX_RESULT_CHUNKS:
            raise ValueError(f"result_chunk_ids must have at most {TASK_MAX_RESULT_CHUNKS} entries")
        return _validate_no_spaces_list(value, "result_chunk_ids")

    @field_validator("attempt")
    @classmethod
    def _task_attempt_non_negative(cls, value: int) -> int:
        if value < 0:
            raise ValueError("attempt must be >= 0")
        return value

    @field_validator("max_attempts")
    @classmethod
    def _task_max_attempts_positive(cls, value: int) -> int:
        if value < 1:
            raise ValueError("max_attempts must be >= 1")
        return value

    def public_dict(self) -> dict[str, Any]:
        """Dict form safe for get/list: the fencing token is never included."""

        data = self.model_dump()
        data.pop("lease_token", None)
        return data


class TaskOpResult(NCPModel):
    """Outcome of an owner/creator ledger mutation.

    ``ok=False`` is a normal result, not an error: ``reason`` is
    ``lease_lost`` (stale or expired token, or the task is not claimed),
    ``not_found``, ``not_allowed`` (cancel by a non-creator) or ``terminal``
    (cancel of a finished task). ``previous_status`` is the status before the
    mutation, so callers can tell a cancel of a claimed task from an open one.
    """

    ok: bool
    reason: str | None = None
    task: TaskRecord | None = None
    previous_status: str | None = None
    previous_owner: str | None = None


def resolve_whisper_thread(whisper: Whisper, parent: Whisper | None = None) -> Whisper:
    """Fill ``thread_id`` on a whisper about to be emitted.

    Rules (idempotent, so emitting an already-resolved whisper is a no-op):

    1. An explicit ``thread_id`` is kept.
    2. A reply (``in_reply_to`` set) joins its parent's thread when the parent
       is still queued; otherwise -- the parent was already acknowledged and
       deleted -- the thread is keyed by ``in_reply_to`` itself.
    3. A ``request``/``share`` opens a thread keyed by its own ``whisper_id``.

    Other whispers stay unthreaded. The returned whisper is a copy.
    """

    if whisper.thread_id is not None:
        return whisper
    thread_id: str | None = None
    if whisper.in_reply_to is not None:
        if parent is not None and parent.whisper_id == whisper.in_reply_to:
            thread_id = parent.thread_id or parent.whisper_id
        else:
            thread_id = whisper.in_reply_to
    elif whisper.whisper_type in THREAD_OPENING_WHISPER_TYPES:
        thread_id = whisper.whisper_id
    if thread_id is None:
        return whisper
    return whisper.model_copy(update={"thread_id": thread_id})



class TurnRecord(NCPModel):
    """Stored per-turn summary and fetchable full result."""

    turn_id: str = Field(default_factory=lambda: f"turn_{uuid4().hex[:12]}")
    agent_id: str
    pipeline_id: str | None = None
    task: str
    slot: str
    result: str
    result_full: str
    created_at: float = Field(default_factory=time.time)
    expires_at: float | None = None
    # WI-007(a): chunk_ids whose memory writes were suppressed (e.g. by dedup)
    # during post_turn. Response-surface metadata, not persisted as a column.
    suppressed_chunk_ids: list[str] = Field(default_factory=list)

    @field_validator("turn_id", "agent_id", "task", "slot")
    @classmethod
    def _turn_no_spaces(cls, value: str, info: object) -> str:
        field_name = getattr(info, "field_name", "field")
        return _validate_no_spaces(value, field_name)

    @field_validator("pipeline_id")
    @classmethod
    def _optional_turn_no_spaces(cls, value: str | None) -> str | None:
        if value is None:
            return value
        return _validate_no_spaces(value, "pipeline_id")

    @field_validator("created_at")
    @classmethod
    def _created_at_valid(cls, value: float) -> float:
        if value < 0.0:
            raise ValueError("created_at must be >= 0.0")
        return value

    @field_validator("expires_at")
    @classmethod
    def _expires_at_valid(cls, value: float | None) -> float | None:
        if value is not None and value < 0.0:
            raise ValueError("expires_at must be >= 0.0 when provided")
        return value

    @model_validator(mode="after")
    def _set_default_expiry(self) -> Self:
        if self.expires_at is None:
            self.expires_at = self.created_at + 86400
        if self.expires_at < self.created_at:
            raise ValueError("expires_at must be >= created_at")
        return self


class EvidenceAttribution(NCPModel):
    """Which stored evidence a turn's response actually rests on.

    ``presented`` is True when ``chunk_ids`` were part of the model-visible
    request; those are the ids linked to the turn as ``retrieved`` so a later
    turn-based outcome credits them. On a memo hit no request is made:
    ``presented`` is False, ``chunk_ids`` is empty, and ``memo_chunk_ids``
    keeps the evidence recorded with the cached result for audit only.
    ``sources`` maps every delivered chunk id (including synthetic recent-ref
    and cold-start chunks) to how it reached the context.
    """

    presented: bool
    chunk_ids: list[str] = Field(default_factory=list)
    sources: dict[str, Literal["retrieval", "graph_expansion", "recent_ref", "cold_start", "required"]] = Field(
        default_factory=dict
    )
    memo_chunk_ids: list[str] = Field(default_factory=list)
    # Whispers included in the request and therefore acknowledged. Empty on
    # a memo hit: nothing was shown to a model, so nothing is acknowledged.
    whisper_ids: list[str] = Field(default_factory=list)
    # The turn's canonical memo key when memoization is enabled; pass it to
    # store.update_memo_outcome(..., verified=True) once the result is
    # verified so later identical turns may reuse it.
    memo_signature: str | None = None


class NCPResponse(NCPModel):
    """Normalized provider response metadata returned by NCP."""

    content: str
    input_tokens: int
    output_tokens: int
    cache_read_tokens: int = 0
    # Disjoint from input_tokens/cache_read_tokens (see TokenUsage).
    cache_write_tokens: int = 0
    # Part of output_tokens spent on hidden reasoning; informational.
    reasoning_tokens: int = 0
    cost_usd: float
    model: str
    pipeline_id: str | None = None
    turn_id: str
    latency_ms: int
    # Provenance of the token/cost figures: "measured" when threaded from a real
    # provider usage object, "estimated" for the local/mock chars-div-4 fallback,
    # "memoized" when a CAP-C3 memo hit served the response and no provider call
    # was made at all.
    cost_source: Literal["measured", "estimated", "memoized"] = "measured"
    # Set by ncp.run/ncp.stream; None for responses built elsewhere.
    evidence: EvidenceAttribution | None = None
    # The selected context policy's identity (name/version/sha256/cap), the
    # same block ncp_get_context returns; None when no policy was selected.
    context_policy: dict[str, Any] | None = None
    # The receipt of the turn's context; only with ``lifecycle`` (see ``ncp.lifecycle``).
    receipt: dict[str, Any] | None = None

    @field_validator("model", "turn_id")
    @classmethod
    def _response_no_spaces(cls, value: str, info: object) -> str:
        field_name = getattr(info, "field_name", "field")
        return _validate_no_spaces(value, field_name)

    @field_validator("pipeline_id")
    @classmethod
    def _optional_response_no_spaces(cls, value: str | None) -> str | None:
        if value is None:
            return value
        return _validate_no_spaces(value, "pipeline_id")

    @field_validator("input_tokens", "output_tokens", "cache_read_tokens", "latency_ms")
    @classmethod
    def _response_non_negative_ints(cls, value: int, info: object) -> int:
        field_name = getattr(info, "field_name", "field")
        if value < 0:
            raise ValueError(f"{field_name} must be >= 0")
        return value

    @field_validator("cost_usd")
    @classmethod
    def _cost_non_negative(cls, value: float) -> float:
        if value < 0.0:
            raise ValueError("cost_usd must be >= 0.0")
        return value


@dataclass
class ConsolidationReport:
    """Result of a consolidation pass over the store."""

    clusters_scanned: int = 0
    merged: int = 0
    tombstoned: int = 0
    skipped: int = 0
    duration_seconds: float = 0.0
    dry_run: bool = False
    pipeline_id: str | None = None
    merge_log: list[dict] = field(default_factory=list)


@dataclass
class CalibrationReport:
    """Result of a calibration pass over the store."""

    adjusted: int = 0
    feedback_adjusted: int = 0
    protected: int = 0
    skipped: int = 0
    duration_seconds: float = 0.0
    dry_run: bool = False
    pipeline_id: str | None = None
    change_log: list[dict] = field(default_factory=list)
    # Chunks adjusted via outcome-driven multi-hop propagation (WI-P3,
    # CAP-T3 extension) — a subset of feedback_adjusted, distinct from
    # chunks adjusted directly by outcome/retrieval/dissent signal.
    outcome_propagated: int = 0


class OutcomeRecord(NCPModel):
    """Record of a task outcome for outcome-calibrated reputation (CAP-T3)."""

    outcome_id: str = Field(default_factory=lambda: f"out_{uuid4().hex[:12]}")
    turn_id: str | None = None
    chunk_ids: list[str] = Field(default_factory=list)
    success: bool
    weight: float = 1.0
    note: str | None = None
    created_at: float = Field(default_factory=time.time)
    consumed: bool = False
    # v1.9.7 outcome context (all optional; old rows read back as None).
    pipeline_id: str | None = None
    task: str | None = None
    slot: str | None = None
    model: str | None = None
    benchmark: str | None = None
    split: str | None = Field(default=None, max_length=32)  # "train" | "holdout" | free tag
    eval_source: Literal["self_report", "verifier", "human"] = "self_report"
    output_tokens: int | None = Field(default=None, ge=0)
    input_tokens: int | None = Field(default=None, ge=0)
    turns: int | None = Field(default=None, ge=0)


class ImprovementProblem(NCPModel):
    """A root-cause hypothesis that improvement attempts are filed under."""

    problem_id: str
    pipeline_id: str | None = None
    scope: str
    name: str
    opened_at: float
    alias_of: str | None = None


class ImprovementAttempt(NCPModel):
    """One attempted change (repair/prune/manual) filed under a problem."""

    attempt_id: str
    problem_id: str
    kind: Literal["repair", "prune", "manual"]
    status: Literal["proposed", "applied", "rejected", "rolled_back"] = "proposed"
    accepted: bool = False
    what: str
    rationale: str | None = None
    files: list[str] = Field(default_factory=list)
    candidate_chunk_id: str | None = None
    predicted: list[str] = Field(default_factory=list)
    fixed: list[str] = Field(default_factory=list)
    missed: list[str] = Field(default_factory=list)
    passed: float | None = None
    total: float | None = None
    mean_output_tokens: float | None = None
    anchor_rate: float | None = None
    anchor_output_tokens: float | None = None
    model: str | None = None
    benchmark: str | None = None
    note: str | None = None
    created_at: float
    resolved_at: float | None = None


class OutcomeStats(NCPModel):
    """Aggregate of outcomes over a set of chunks (optionally one model)."""

    n: int
    total_weight: float
    success_weight: float
    success_rate: float | None
    mean_output_tokens: float | None
    mean_turns: float | None
    tasks_succeeded: list[str] = Field(default_factory=list)
    tasks_failed: list[str] = Field(default_factory=list)


# ── Decision contract (spec §4h) ──────────────────────────────────────────────
# A decision is a first-class durable object, not a memory chunk with extra
# prose. ``choice`` is the machine-shaped selected value and is the match key;
# ``rationale`` is optional commentary that is never ranked on.
ConfidenceSource = Literal["self_reported", "backend_claimed", "outcome_calibrated"]
DecisionBackend = Literal["rule", "llm_constrained", "system_one", "human", "unknown"]
# Closed set. NCP never names a model here -- escalation says *why*, the host
# decides *what to call*.
EscalateReason = Literal[
    "low_joint_confidence",
    "high_drift",
    "contradiction",
    "open_schema",
    "critical_budget",
    "no_evidence",
]
# schema_id used when a legacy (untyped) ncp_record_decision call is adapted
# into a DecisionRecord. Reserved: never register a schema under this id.
LEGACY_SCHEMA_ID = "legacy.untyped"
# Tolerance on sum(probs) when options are enumerated. Wide enough for float
# round-tripping through JSON, tight enough to catch a real normalization bug.
PROBS_SUM_TOLERANCE = 0.02
RATIONALE_MAX_CHARS = 600


class DecisionRecord(NCPModel):
    """A typed, durable decision: what was chosen, how sure, and over what state."""

    decision_id: str = Field(default_factory=lambda: f"dec_{uuid4().hex[:12]}")
    schema_id: str
    schema_version: int = 1
    slot: str

    pipeline_id: str | None = None
    agent_id: str | None = None

    options: list[str] = Field(default_factory=list)
    choice: str | float | int | bool | dict
    probs: dict[str, float] = Field(default_factory=dict)

    confidence: float
    confidence_source: ConfidenceSource = "self_reported"
    backend: DecisionBackend = "unknown"

    # sha256 of the canonical compiled state this decision was made over. Covers
    # stable identity only (schema_id, slot, semantic conscious fields, sorted
    # evidence chunk ids) -- never scores, trust, ages or content, all of which
    # drift continuously and would make the hash unmatchable. See
    # ncp.decisions.compute_state_hash.
    state_hash: str = ""
    chunk_ids: list[str] = Field(default_factory=list)
    turn_id: str | None = None
    outcome_id: str | None = None

    rationale: str | None = None
    created_at: float = Field(default_factory=time.time)

    @field_validator("schema_id", "slot")
    @classmethod
    def _decision_fields_no_spaces(cls, value: str, info: object) -> str:
        field_name = getattr(info, "field_name", "field")
        if not value:
            raise ValueError(f"{field_name} must not be empty")
        return _validate_no_spaces(value, field_name)

    @field_validator("decision_id")
    @classmethod
    def _decision_id_no_spaces(cls, value: str) -> str:
        return _validate_no_spaces(value, "decision_id")

    @field_validator("confidence")
    @classmethod
    def _confidence_in_unit_range(cls, value: float) -> float:
        if not 0.0 <= value <= 1.0:
            raise ValueError("confidence must be in [0.0, 1.0]")
        return value

    @field_validator("schema_version")
    @classmethod
    def _schema_version_positive(cls, value: int) -> int:
        if value < 1:
            raise ValueError("schema_version must be >= 1")
        return value

    @field_validator("created_at")
    @classmethod
    def _created_at_non_negative(cls, value: float) -> float:
        if value < 0.0:
            raise ValueError("created_at must be >= 0.0")
        return value

    @field_validator("rationale")
    @classmethod
    def _rationale_bounded(cls, value: str | None) -> str | None:
        if value is not None and len(value) > RATIONALE_MAX_CHARS:
            raise ValueError(f"rationale must be <= {RATIONALE_MAX_CHARS} characters")
        return value

    @field_validator("probs")
    @classmethod
    def _probs_are_probabilities(cls, value: dict[str, float]) -> dict[str, float]:
        for key, prob in value.items():
            if not 0.0 <= prob <= 1.0:
                raise ValueError(f"probs['{key}'] must be in [0.0, 1.0]")
        return value

    @model_validator(mode="after")
    def _validate_probs_against_options(self) -> Self:
        if self.options and self.probs:
            total = sum(self.probs.values())
            if abs(total - 1.0) > PROBS_SUM_TOLERANCE:
                raise ValueError(
                    f"probs must sum to 1.0 +/- {PROBS_SUM_TOLERANCE} when options "
                    f"are enumerated, got {total:.4f}"
                )
            unknown = sorted(set(self.probs) - set(self.options))
            if unknown:
                raise ValueError(f"probs contains keys not in options: {unknown}")
        return self

    def canonical_json(self) -> str:
        """Stable JSON serialization: sorted keys, no whitespace variance.

        Used for the dual-write chunk body and for round-trip equality checks
        across processes, so it must not depend on field declaration order.
        """
        return json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
