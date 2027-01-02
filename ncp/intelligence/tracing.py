"""``ncp_get_context`` with ``trace``, and the reports about it.

The server answers a traced request with a ``retrieval.v1`` record and keeps a
copy. The client reports each attempt as ``outcome.v1``, which is joined to it
by ``retrieval_ids``. Whoever is asking, and for which project, comes from the
connection and the configuration.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from ncp.adaptive_budget import recommend_optional_budget
from ncp.assembler import AssemblyResult, InsufficientBudget, RequiredUnavailable, Selection
from ncp.config import IntelligenceConfig, NCPConfig
from ncp.consistency.state import digest
from ncp.context_policy import AccessFilter
from ncp.intelligence.ledger import Caller, Ledger
from ncp.intelligence.records import (
    Id, Label, RecordError, Retrieval, RetrievalRecord, RetrievedItem, _describe, parse_record,
)
from ncp.tokens import token_unit
from ncp.types import BudgetContext, ConsciousBlock

Variant = Literal["deployment", "fixed", "candidate"]
# What decides the size of the optional part. The number changes with the rule.
_POLICIES: dict[str, str] = {"deployment": "deployment/1", "fixed": "fixed/1", "candidate": "optional-budget/1"}
# Settings that decide which optional chunks are chosen. Two runs that differ in one are not under the same policy.
_SELECTING = ("budget", "retrieval", "distillation", "embedding", "encoder", "reputation", "ontology")


class TraceRequest(BaseModel):
    """The ``trace`` argument."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    task_id: Id = Field(description="Task the context is for.")
    run_id: Id = Field(description="Run of that task. Its attempts are reported under the same id.")
    workspace_id: Id | None = Field(default=None, description="Refused if it is not that of the server.")
    project_id: Id | None = Field(default=None, description="Refused if it is not that of the server.")
    task_class: Label | None = Field(default=None, description="Kind of task, the same as in the outcome.")
    variant: Variant = Field(default="deployment", description=(
        "deployment: the budget a request without trace has. fixed: the whole configured budget, the control of a "
        "comparison. candidate: less optional material, if the server allows it; otherwise fixed."))
    required_ids: list[Id] = Field(default=[], max_length=64, description=(
        "Chunks that must be in the context, whole. If one cannot be shown or they do not fit, there is no context."))
    remaining_tokens: int | None = Field(default=None, strict=True, ge=0, le=2**53 - 1, description=(
        "What the caller has left for this context. NCP never uses more."))


def trace_argument() -> dict[str, object]:
    """The JSON schema of ``trace``, for the tool catalog."""
    schema = TraceRequest.model_json_schema()
    return {
        "type": "object",
        "description": "Records what was selected, by id and never by text, and returns it as retrieval (retrieval.v1).",
        "properties": schema["properties"], "required": schema["required"], "additionalProperties": False,
    }


def parse_trace(raw: object, settings: IntelligenceConfig, pipeline_id: str | None) -> TraceRequest:
    if not settings.enabled:
        raise ValueError("ncp_get_context 'trace' requires [intelligence].enabled = true")
    if not isinstance(raw, dict):
        raise ValueError("ncp_get_context 'trace' must be an object")
    if not pipeline_id:
        raise ValueError("ncp_get_context 'trace' requires pipeline_id")
    if len(pipeline_id) > 512 or any(ord(c) < 32 or ord(c) == 127 for c in pipeline_id):
        raise ValueError("ncp_get_context 'trace' cannot record this pipeline_id")
    try:
        request = TraceRequest.model_validate(raw)
    except ValidationError as exc:
        raise ValueError(f"ncp_get_context 'trace' is invalid: {_describe(exc)}") from None
    if request.workspace_id not in (None, settings.workspace_id) or (
            request.project_id not in (None, settings.project_id)):
        raise RecordError("scope_conflict", "trace")
    return request


class Tracer:
    """One traced request. ``config`` is the one the context is assembled with."""

    def __init__(
        self, request: TraceRequest, *, settings: IntelligenceConfig, config: NCPConfig, ledger: Ledger, principal: str,
        pipeline_id: str, access_filter: AccessFilter | None = None,
    ) -> None:
        self.request = request
        self.caller = Caller(principal, settings.workspace_id, settings.project_id)
        self._ledger = ledger
        self._pipeline_id = pipeline_id
        self._min_samples = settings.min_samples
        self._config = config
        self.variant: Variant = request.variant
        if self.variant == "candidate" and not settings.candidate_enabled:
            self.variant = "fixed"
        self.record_id = f"rtr_{uuid4().hex}"
        self.occurred_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        self.recommendation: dict[str, object] | None = None
        self._record: RetrievalRecord | None = None
        selecting = {name: config.values.get(name) for name in _SELECTING}
        self.policy_version = f"{_POLICIES[self.variant]}+" + digest(
            "ncp-retrieval-policy/1", selecting, None if access_filter is None else access_filter.describe())[:12]

    def budget(self, requested: int | None, deployment: int | None) -> int:
        """The limit of the whole context: ``requested`` by the caller, or what this server uses otherwise."""
        tokens = deployment if self.variant == "deployment" else requested
        if tokens is None:
            tokens = self._config.context_token_budget
        return tokens if self.request.remaining_tokens is None else min(tokens, self.request.remaining_tokens)

    def selection(self, conscious: ConsciousBlock, budget: BudgetContext, query_text: str) -> Selection:
        def recommend(allowance: int) -> int:
            task_class = self.request.task_class
            try:
                needed = [] if task_class is None else self._ledger.optional_tokens_needed(self.caller, task_class)
            except (sqlite3.Error, OSError):
                needed = []  # Nothing is known, so nothing is cut.
            result = recommend_optional_budget(
                allowance_tokens=allowance, tokens_needed=needed, min_samples=self._min_samples, query_text=query_text,
                drift_score=conscious.drift_score, pressure=budget.pressure, slot_age=conscious.slot_age)
            self.recommendation = {
                "allowance_tokens": allowance, "optional_tokens": result.adjusted_tokens,
                "reason_factors": result.reason_factors}
            return result.adjusted_tokens

        return Selection(
            required_ids=tuple(self.request.required_ids),
            optional_budget=recommend if self.variant == "candidate" else None)

    def answer(self, result: AssemblyResult, count: Callable[[str], int]) -> dict[str, Any]:
        """The field about ``result``. None if a chunk has an id that no record can hold: too long, or with controls."""
        try:
            self._record = self._build(result, count)
        except ValidationError:
            self._record = None
        return {"retrieval": None if self._record is None else self._record.model_dump(mode="json")}

    def _build(self, result: AssemblyResult, count: Callable[[str], int]) -> RetrievalRecord:
        trace = result.selection
        assert trace is not None
        shown = {} if result.basis is None else result.basis.revisions
        margin = self._config.estimate_margin
        return RetrievalRecord(
            kind="retrieval", schema_version=1, record_id=self.record_id, workspace_id=self.caller.workspace_id,
            project_id=self.caller.project_id, pipeline_id=self._pipeline_id, task_id=self.request.task_id,
            run_id=self.request.run_id,
            occurred_at=self.occurred_at,
            payload=Retrieval(
                policy_version=self.policy_version,
                budget_tokens=trace.budget_tokens,
                # The margin is not applied to a real tokenizer.
                estimate_method=token_unit() if margin >= 1 or token_unit() != "chars_div4" else f"chars_div4/{margin:g}",
                items=tuple(RetrievedItem(
                    item_id=item.chunk_id,
                    revision=f"{item.chunk_id}@{shown[item.chunk_id]}" if item.chunk_id in shown else item.revision,
                    required=item.required, reason=item.reason, estimated_tokens=item.estimated_tokens, seen=item.seen,
                    shortened=item.shortened) for item in trace.items),
                variant=self.variant, task_class=self.request.task_class,
                remaining_tokens=self.request.remaining_tokens, fixed_tokens=trace.fixed_tokens,
                context_tokens=count(result.context), evicted_count=result.evicted_chunk_count,
            ))

    def keep(self) -> dict[str, Any]:
        """Put the last record into the ledger. Without it no outcome can name it, so the client gets the reason instead.

        The context is good in either case.
        """
        if self._record is None:
            return {"retrieval_error": "unsupported_id"}
        try:
            self._ledger.add(self._record, self.caller)
            return {}
        except (sqlite3.Error, OSError):
            return {"retrieval": None, "retrieval_error": "ledger_unavailable"}


def refusal(exc: RequiredUnavailable | InsufficientBudget) -> dict[str, Any]:
    """The answer instead of a context that lacks something required."""
    answer: dict[str, Any] = {"context": "", "pending_whisper_ids": [], "retrieved_chunk_ids": [], "retrieval": None}
    if isinstance(exc, InsufficientBudget):
        return {**answer, "insufficient_budget": {
            "required_tokens": exc.required_tokens, "budget_tokens": exc.budget_tokens}}
    return {**answer, "required_unavailable": exc.chunk_ids}


def ledger_for(config: NCPConfig) -> Ledger:
    settings = config.intelligence
    path = Path(settings.ledger)
    return Ledger(path if path.is_absolute() else config.project_root / path, max_records=settings.max_records)


def report(raw: object, *, pipeline_id: str, caller: Caller, ledger: Ledger) -> dict[str, Any]:
    """Take one record from a client. A refusal is an answer, not an error of the call."""
    try:
        record = parse_record(raw)
        caller.require(record, pipeline_id)
        if record.kind != "outcome":
            raise RecordError("invalid_record", "kind: " + {
                "verification": "verify_finding of the lifecycle takes these", "decision": "ncp.policy takes these",
                "policy_event": "ncp.policy takes these"}.get(record.kind, "only NCP writes these"))
        return {"status": ledger.add(record, caller)}
    except RecordError as exc:
        return {"status": "rejected", "error": exc.code, "detail": str(exc)}
    except (sqlite3.Error, OSError):
        return {"status": "unavailable", "error": "ledger_unavailable"}
