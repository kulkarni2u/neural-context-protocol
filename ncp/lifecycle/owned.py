"""A model call that NCP makes itself, with a receipt: what ``ncp.run`` and ``ncp.stream`` do with ``lifecycle``.

The context is assembled once, by the runtime's own assembler, and the turn is
recorded once, by the runtime. The receipt is the same as any host gets.
"""

from __future__ import annotations

import logging
from typing import Any
from uuid import uuid4

from ncp.assembler import Assembler, AssemblyResult, InsufficientBudget, RequiredUnavailable
from ncp.config import NCPConfig
from ncp.integration.visibility import ReadGuard
from ncp.lifecycle.contract import BeforeModelCall, parse
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.knowledge import GuardedKnowledge, refusals
from ncp.lifecycle.sdk import _outcome, _usage
from ncp.lifecycle.service import LifecycleService
from ncp.lifecycle.source import Selected
from ncp.types import BudgetContext, ConsciousBlock, NCPResponse

logger = logging.getLogger(__name__)


class OwnedTurn:
    """One turn. Each :meth:`assemble` is a new attempt, with a receipt of its own."""

    def __init__(self, service: LifecycleService, principal: str | None, task_handle: str, **about: Any) -> None:
        if not isinstance(service.knowledge, GuardedKnowledge):
            raise LifecycleError("capability_unavailable")
        self._service = service
        self._knowledge = service.knowledge
        self._principal = principal
        self._handle = task_handle
        self._about = about
        self._turn_id = f"turn-{uuid4().hex[:16]}"
        self._attempt = 0
        self.receipt: dict[str, Any] = {}
        self.guard: ReadGuard | None = None

    @property
    def config(self) -> NCPConfig:
        return self._knowledge.config

    def assemble(self, *, agent: ConsciousBlock, text: str, budget: BudgetContext, ctx_window: int,
                 max_tokens: int | None) -> tuple[Assembler, AssemblyResult] | None:
        """The one assembly of this attempt, and its receipt. None if memory is out: then the receipt is degraded."""
        self._attempt += 1
        asked = parse(BeforeModelCall, {
            "task_handle": self._handle, "turn_id": self._turn_id, "attempt_id": f"attempt-{self._attempt}",
            "text": text[:20_000], "max_tokens": max_tokens or self._knowledge.settings.max_context_tokens, **self._about})
        made: list[tuple[Assembler, AssemblyResult, ReadGuard]] = []

        def select(task: Any, tokens: int) -> Selected:
            with refusals():
                prepared = self._knowledge.prepare(task, asked)
                assembler = Assembler(config=prepared.config, guard=prepared.guard)
                try:
                    result = assembler.assemble(
                        conscious=agent, budget=budget, query_text=prepared.query_text, ctx_window=ctx_window,
                        k=prepared.max_items, diversity_limit=prepared.max_items, max_tokens=tokens,
                        selection=prepared.selection)
                except (RequiredUnavailable, InsufficientBudget) as exc:
                    if isinstance(exc, RequiredUnavailable) or prepared.selection.required_ids:
                        self._knowledge.refused(exc, prepared, tokens, 0)
                    raise ValueError(f"max_tokens={tokens} has no room for the agent block") from exc
                chosen = self._knowledge.selected(prepared, result, tokens, entries_only=False)
                made.append((assembler, result, prepared.guard))
                return chosen

        self.receipt = self._service.issue_owned(asked, self._principal, select)
        if self.receipt["status"] == "degraded" or not made:
            self.guard = None
            return None
        assembler, result, self.guard = made[0]
        return assembler, result

    def finish(self, response: NCPResponse, context: str) -> NCPResponse:
        """The answer is there and the turn is recorded. Report it, and hand out the receipt with it."""
        self._report("sent", "success", context, response)
        return response.model_copy(update={"receipt": self.receipt})

    def abandon(self, exc: BaseException, context: str, *, sent: bool | None) -> None:
        """The call did not end well. ``sent`` is None if nobody knows whether the provider got it."""
        self._report("unknown" if sent is None else "sent" if sent else "not_sent", _outcome(exc),
                     context if sent else None, None)

    def _report(self, dispatch: str, outcome: str, context: str | None, response: NCPResponse | None) -> None:
        if self.receipt.get("receipt_id") is None:
            return
        delivered = None if context is None else [
            item["item_id"] for item in self.receipt["items"] if item["entry"] in context]
        try:
            self._service.close_owned({
                "task_handle": self._handle, "receipt_id": self.receipt["receipt_id"],
                "attempt_id": f"attempt-{self._attempt}", "dispatch": dispatch, "outcome": outcome,
                "delivered_ids": [] if dispatch == "not_sent" else delivered,
                "usage": _usage(response)}, self._principal, None if response is None else response.turn_id)
        except LifecycleError as failed:
            logger.warning("lifecycle: an attempt was not closed (%s)", failed.code)
