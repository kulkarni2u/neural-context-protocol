"""The contract for a Python host, as two ``with`` statements.

::

    memory = RepositoryMemory.open()
    adapter = MessagesAdapter()
    with memory.task(repo="payments", revision=sha, task_id="PAY-204") as task:
        with task.turn(text=query, max_tokens=budget) as turn:
            request = adapter.attach_as_data(messages, turn.context)
            response = provider.send(request, tools=[])
            turn.finish(response, delivered_ids=adapter.sent_ids(request))

It sends the same payloads as any other host to the same service. If something
that must be in the context is missing, entering ``turn`` raises, so the call is
never made. If memory is out and nothing is mandatory, ``turn.context`` is empty and
``turn.receipt["status"]`` is ``degraded``. If nobody can tell whether something is
mandatory, entering the task or the turn raises as well.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Iterator, Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self
from uuid import uuid4

from ncp.config import NCPConfig, load_config
from ncp.lifecycle.adapters import Context
from ncp.lifecycle.contract import BeforeModelCall, parse
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.service import LifecycleService

if TYPE_CHECKING:
    from ncp.adapters.base import BaseAdapter
    from ncp.types import ConsciousBlock, NCPResponse

logger = logging.getLogger(__name__)


class RepositoryMemory:
    """The memory of one repository, for one host process. Register it once."""

    def __init__(self, service: LifecycleService, *, host: str = "python", principal: str | None = None) -> None:
        self.service = service
        self.host = host
        self.principal = principal

    @classmethod
    def open(cls, project: str | Path | None = None, *, host: str = "python", principal: str | None = None,
             store: Any = None) -> Self:
        """``principal`` is who this process acts as, from its own trusted configuration (default: ``[lifecycle]``)."""
        from ncp.stores.factory import create_store

        config: NCPConfig = load_config(cwd=project or Path.cwd())
        if not config.lifecycle.enabled:
            raise LifecycleError("lifecycle_disabled")
        return cls(LifecycleService(config, store or create_store(config), principal=principal), host=host)

    def send(self, event: str, payload: Mapping[str, Any]) -> dict[str, Any]:
        return self.service.call(event, f"py-{uuid4().hex}", dict(payload), principal=self.principal)[0]

    def task(self, *, repo: str, revision: str, task_id: str, workspace: str | Path | None = None,
             run_id: str | None = None) -> TaskSession:
        """``run_id`` names this run for findings and verifications; without one it gets a new one."""
        return TaskSession(self, repo, revision, task_id, None if workspace is None else str(workspace), run_id)

    def changed(self, *, repo: str, old_revision: str, new_revision: str, affected_paths: Sequence[str] | None,
                kind: str = "merge") -> dict[str, Any]:
        """Report a merge. Only for a principal that may: a reviewer or one of ``[lifecycle] change_principals``."""
        return self.send("on_repository_change", {
            "repository_id": repo, "old_revision": old_revision, "new_revision": new_revision,
            "affected_paths": None if affected_paths is None else list(affected_paths), "kind": kind})


class TaskSession:
    """One task. Leaving it closes the task with what was recorded; an exception makes it a failure."""

    def __init__(self, memory: RepositoryMemory, repo: str, revision: str, task_id: str, workspace: str | None,
                 run_id: str | None = None) -> None:
        self._memory = memory
        self._start = {"repository_id": repo, "revision": revision, "task_id": task_id, "workspace": workspace,
                       "host": {"name": memory.host, "capabilities": {"modify_input": True, "report_delivery": True}},
                       **({} if run_id is None else {"run_id": run_id})}
        self._findings: list[dict[str, Any]] = []
        # record_id -> when it was first sent. The same record has to have the same time.
        self._said_at: dict[str, str] = {}
        # None before the task was entered, and if memory was out then.
        self.started: dict[str, Any] | None = None
        # The answer to on_task_complete, with the id of each finding.
        self.result: dict[str, Any] | None = None

    def __enter__(self) -> Self:
        try:
            self.started = self._memory.send("on_task_start", self._start)
        except LifecycleError as exc:
            if exc.code != "memory_unavailable":
                raise
            logger.warning("lifecycle: memory is out; the task goes on without it")
        return self

    def __exit__(self, kind: type[BaseException] | None, exc: BaseException | None, trace: TracebackType | None) -> None:
        if self.started is None or self.result is not None:
            if self._findings and self.result is None and exc is None:
                raise LifecycleError("memory_unavailable", "the findings of the task were not kept")
            return
        try:
            self.complete("success" if exc is None else _outcome(exc))
        except LifecycleError as failed:
            if exc is None and self._findings:
                raise
            logger.warning("lifecycle: the task was not closed (%s)", failed.code)

    def record(self, text: str, *, key: str | None = None, evidence: Iterable[Mapping[str, str]] = (),
               paths: Iterable[str] = (), symbols: Iterable[str] = (), derived_from: Iterable[str] = (),
               propose: bool = True, subject: str | None = None, effective_at: str | None = None,
               valid_until: str | None = None) -> None:
        """A finding to keep when the task is done: private to the task, and queued for a reviewer if it has evidence.

        ``evidence`` is ``{"kind": "test", "ref": "tests/test_x.py::test_y"}``, at the revision of the task unless
        it has one of its own. ``derived_from`` names items of a receipt that the text was made from: it is
        withheld when one of them no longer holds. ``subject`` and the two times (UTC, as
        ``2026-12-31T10:00:00Z``) are for other tasks: see ``docs/intelligence/findings.md``.
        """
        more = {"subject": subject, "effective_at": effective_at, "valid_until": valid_until}
        self._findings.append({
            "key": key or f"finding-{len(self._findings) + 1}", "text": text, "paths": list(paths),
            "symbols": list(symbols), "derived_from": list(derived_from), "propose": propose,
            "evidence": [{"revision": self._start["revision"], **entry} for entry in evidence],
            **{name: value for name, value in more.items() if value is not None}})

    def resolve(self, finding_id: str, *, revision: str | None = None) -> dict[str, Any]:
        """A finding of another task, as it is for this one now. Only use its claim if ``usable`` is true.

        Ask again right before the claim is used: it may have been withdrawn. ``finding_unavailable`` if there is
        none for this caller, ``capability_unavailable`` if the project does not share findings.
        """
        scope = self._scope()
        return self._memory.send("resolve_finding", {
            "task_handle": self._handle(), "finding_id": finding_id, "workspace_id": scope["workspace_id"],
            "project_id": scope["project_id"], **({} if revision is None else {"revision": revision})})

    def verify(self, finding: Mapping[str, Any], decision: str, *, reason: str, evidence_refs: Iterable[str] = (),
               checked_at: str | None = None, record_id: str | None = None,
               revision: str | None = None) -> dict[str, Any]:
        """Say what this run found when it checked ``finding``, the ``finding`` of :meth:`resolve`, itself.

        ``evidence_refs`` name what was run or read. ``checked_at`` is the commit at which its sources were looked
        at (default: ``revision``, or that of the task). Pass the ``revision`` that was given to :meth:`resolve`.
        To send it again after a lost answer, pass the same ``record_id``; in another process, none.
        """
        scope, started = self._scope(), self.started or {}
        checked = [{"source_id": source["source_id"], "revision": checked_at or revision or self._start["revision"]}
                   for source in finding["payload"]["sources"]]
        record_id = record_id or f"ver-{uuid4().hex}"
        return self._memory.send("verify_finding", {
            "task_handle": self._handle(), **({} if revision is None else {"revision": revision}), "record": {
            "kind": "verification", "schema_version": 1, "record_id": record_id,
            "workspace_id": scope["workspace_id"], "project_id": scope["project_id"],
            "pipeline_id": started["pipeline_id"], "task_id": self._start["task_id"], "run_id": started["run_id"],
            "occurred_at": self._said_at.setdefault(record_id, _now()),
            "payload": {"finding_id": finding["record_id"], "decision": decision, "checked_revisions": checked,
                        "verifier_run_id": started["run_id"], "evidence_refs": list(evidence_refs), "reason": reason}}})

    def _scope(self) -> dict[str, Any]:
        self._handle()
        found = (self.started or {})["capabilities"].get("findings")
        if found is None:
            raise LifecycleError("capability_unavailable")
        return found

    def complete(self, outcome: str = "success") -> dict[str, Any]:
        """Close the task now, with this outcome."""
        self.result = self._memory.send("on_task_complete", {
            "task_handle": self._handle(), "outcome": outcome, "findings": self._findings})
        return self.result

    def turn(self, *, text: str, max_tokens: int, turn_id: str | None = None, attempt_id: str | None = None,
             paths: Iterable[str] = (), symbols: Iterable[str] = (), required_item_ids: Iterable[str] = (),
             revision: str | None = None) -> TurnSession:
        """One attempt of one model call. For a retry, pass the ``turn_id`` of the first one again."""
        return TurnSession(self, {
            "task_handle": "none" if self.started is None else self.started["task_handle"],
            "turn_id": turn_id or f"turn-{uuid4().hex[:16]}", "attempt_id": attempt_id or f"attempt-{uuid4().hex[:16]}",
            "text": text, "paths": list(paths), "symbols": list(symbols), "max_tokens": max_tokens,
            "required_item_ids": list(required_item_ids), "revision": revision})

    # -- calls that NCP makes itself ---------------------------------------

    def run(self, *, agent: ConsciousBlock, turn: str, adapter: BaseAdapter, max_tokens: int | None = None,
            **about: Any) -> NCPResponse:
        """:func:`ncp.run` with the memory of the repository in its context. The receipt is in ``response.receipt``."""
        import ncp

        return ncp.run(agent=agent, turn=turn, adapter=adapter, max_tokens=max_tokens, lifecycle=self._owned(**about))

    def stream(self, *, agent: ConsciousBlock, turn: str, adapter: BaseAdapter, max_tokens: int | None = None,
               **about: Any) -> Iterator[str]:
        """:func:`ncp.stream` in the same way. A stream that is closed early is reported as cancelled."""
        import ncp

        return ncp.stream(agent=agent, turn=turn, adapter=adapter, max_tokens=max_tokens, lifecycle=self._owned(**about))

    def _owned(self, *, paths: Iterable[str] = (), symbols: Iterable[str] = (), required_item_ids: Iterable[str] = (),
               revision: str | None = None) -> Any:
        from ncp.lifecycle.owned import OwnedTurn

        return OwnedTurn(self._memory.service, self._memory.principal, self._handle(), paths=list(paths),
                         symbols=list(symbols), required_item_ids=list(required_item_ids), revision=revision)

    def _handle(self) -> str:
        if self.started is None:
            raise LifecycleError("memory_unavailable", "the task could not be started")
        return str(self.started["task_handle"])


class TurnSession:
    """One attempt. Leaving it without :meth:`finish` reports that nobody knows how the call ended, or that it failed."""

    def __init__(self, task: TaskSession, asked: dict[str, Any]) -> None:
        self._task = task
        self._asked = asked
        self._closed = False
        self.receipt: dict[str, Any] = {}
        self.context = Context("")
        # The answer to after_model_call; None if it could not be reported.
        self.reported: dict[str, Any] | None = None

    @property
    def attempt_id(self) -> str:
        return str(self._asked["attempt_id"])

    @property
    def turn_id(self) -> str:
        return str(self._asked["turn_id"])

    @property
    def item_ids(self) -> list[str]:
        return [item["item_id"] for item in self.receipt["items"]]

    def __enter__(self) -> Self:
        memory = self._task._memory
        if self._task.started is None:
            self.receipt = memory.service.without_memory(parse(BeforeModelCall, self._asked))
        else:
            self.receipt = memory.send("before_model_call", self._asked)
        self.context = Context.of(self.receipt)
        return self

    def finish(self, response: object = None, *, delivered_ids: Sequence[str] | None, used_ids: Sequence[str] | None = None,
               verified_ids: Sequence[str] | None = None, usage: Mapping[str, Any] | None = None,
               summary: str | None = None) -> dict[str, Any] | None:
        """The model has answered. ``delivered_ids`` is what was really sent, None if that is not known.

        ``response`` is not kept. If it has the token counts of an NCP response they are used; for any other
        provider pass ``usage``. The model's answer is lost to memory unless ``summary`` says what to keep.
        """
        return self._report("sent", "success", delivered_ids, used_ids=used_ids, verified_ids=verified_ids,
                            usage=usage or _usage(response), summary=summary)

    def fail(self, outcome: str = "failure", *, dispatch: str = "unknown",
             delivered_ids: Sequence[str] | None = None) -> dict[str, Any] | None:
        return self._report(dispatch, outcome, delivered_ids)

    def _report(self, dispatch: str, outcome: str, delivered_ids: Sequence[str] | None, **more: Any) -> dict[str, Any] | None:
        self._closed = True
        if self.receipt.get("receipt_id") is None:
            return None
        payload = {"task_handle": self._asked["task_handle"], "receipt_id": self.receipt["receipt_id"],
                   "attempt_id": self.attempt_id, "dispatch": dispatch, "outcome": outcome,
                   "delivered_ids": None if delivered_ids is None else list(delivered_ids),
                   **{name: value for name, value in more.items() if value is not None}}
        try:
            self.reported = self._task._memory.send("after_model_call", payload)
        except LifecycleError as exc:
            if exc.code != "memory_unavailable":
                raise
            # The model has answered already. That memory is out now must not take the answer away.
            logger.warning("lifecycle: an attempt could not be reported")
        return self.reported

    def __exit__(self, kind: type[BaseException] | None, exc: BaseException | None, trace: TracebackType | None) -> None:
        if self._closed:
            return
        try:
            self.fail("unknown" if exc is None else _outcome(exc))
        except LifecycleError as failed:
            logger.warning("lifecycle: an attempt was not closed (%s)", failed.code)


def _outcome(exc: BaseException) -> str:
    from ncp.adapters.base import NCPAdapterTimeoutError

    if isinstance(exc, (TimeoutError, NCPAdapterTimeoutError)):
        return "timed_out"
    # KeyboardInterrupt, GeneratorExit and asyncio.CancelledError, but no ordinary error.
    return "failure" if isinstance(exc, Exception) else "cancelled"


def _usage(response: object) -> dict[str, Any]:
    from ncp.types import NCPResponse

    if not isinstance(response, NCPResponse):
        return {"source": "unavailable"}
    return {"source": "measured" if response.cost_source == "measured" else "estimated", "model": response.model,
            "input_tokens": response.input_tokens, "output_tokens": response.output_tokens,
            "cache_read_tokens": response.cache_read_tokens}


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
