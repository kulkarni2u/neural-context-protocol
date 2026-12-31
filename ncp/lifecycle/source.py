"""What the contract needs from memory. The service knows nothing else about it."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

from ncp.lifecycle.contract import AfterModelCall, BeforeModelCall, RepositoryChange, TaskComplete
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.ledger import RequestKey, StoredReceipt, Task

# Applied in the transaction that also remembers the answer.
Apply = Callable[[sqlite3.Connection], dict[str, Any]]


@dataclass(frozen=True, slots=True)
class SelectedItem:
    item_id: str
    item_revision: str
    scope: Literal["pipeline", "global"]
    required: bool
    reasons: tuple[str, ...]
    estimated_tokens: int
    entry: str
    evidence: tuple[Mapping[str, str], ...] = ()


@dataclass(frozen=True, slots=True)
class Selected:
    """One bounded context and what is in it."""

    context: str
    context_tokens: int
    budget_tokens: int
    items: tuple[SelectedItem, ...] = ()
    withheld: Mapping[str, int] = field(default_factory=dict)
    reason: str | None = None


class KnowledgeSource(Protocol):
    available: bool

    def pipeline(self, task_id: str) -> str: ...
    def authorize(self, principal: str, pipeline_id: str) -> None:
        """``access_denied`` unless the principal may act in the pipeline now."""
    def may_report_changes(self, principal: str) -> bool: ...
    def has_mandatory(self) -> bool: ...
    def select(self, task: Task, asked: BeforeModelCall, *, budget: int) -> Selected: ...
    def still_shown(self, task: Task, revision: str, items: Mapping[str, str]) -> bool:
        """Whether every item can be shown to this caller now, unchanged."""
    def record_turn(self, task: Task, receipt: StoredReceipt, told: AfterModelCall) -> str | None: ...
    def save(self, task: Task, told: TaskComplete, key: RequestKey) -> Apply: ...
    def change(self, principal: str, told: RepositoryChange) -> Apply: ...


class NoKnowledge:
    """The contract without memory: every context is empty and nothing is kept."""

    available = False

    def __init__(self, repository_id: str) -> None:
        self._repository_id = repository_id

    def pipeline(self, task_id: str) -> str:
        return pipeline_of(self._repository_id, task_id)

    def authorize(self, principal: str, pipeline_id: str) -> None:
        return None

    def may_report_changes(self, principal: str) -> bool:
        return False

    def has_mandatory(self) -> bool:
        return False

    def select(self, task: Task, asked: BeforeModelCall, *, budget: int) -> Selected:
        if asked.required_item_ids:
            raise LifecycleError("mandatory_unavailable")
        return Selected("", 0, budget, reason="no_knowledge")

    def still_shown(self, task: Task, revision: str, items: Mapping[str, str]) -> bool:
        return not items

    def record_turn(self, task: Task, receipt: StoredReceipt, told: AfterModelCall) -> str | None:
        return None

    def save(self, task: Task, told: TaskComplete, key: RequestKey) -> Apply:
        if told.findings:
            raise LifecycleError("capability_unavailable", "findings cannot be kept here")
        return lambda _: {"findings": []}

    def change(self, principal: str, told: RepositoryChange) -> Apply:
        raise LifecycleError("capability_unavailable")


def pipeline_of(repository_id: str, task_id: str) -> str:
    """One pipeline for each task. A repository id has no colon, so two tasks never share one."""
    return f"{repository_id}:{task_id}"


def evidence_of(items: Sequence[SelectedItem]) -> list[dict[str, str]]:
    return list({e["evidence_id"]: dict(e) for item in items for e in item.evidence}.values())
