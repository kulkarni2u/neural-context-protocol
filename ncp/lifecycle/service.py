"""The one implementation of the contract, behind the Python SDK, stdio and MCP.

Each event is validated, bound to the caller and to its request id, and then
done. Effects on the store come first and can be repeated; the ledger commits
its own rows together with the answer. So a request that is sent again after a
lost answer or a crash changes nothing twice.
"""

from __future__ import annotations

import copy
import logging
import sys
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from typing import Any, TypeVar
from uuid import uuid4

from ncp.config import NCPConfig
from ncp.consistency.state import digest
from ncp.lifecycle import contract
from ncp.lifecycle.binding import Binding, require_binding, require_workspace
from ncp.lifecycle.contract import (
    AfterModelCall, BeforeModelCall, RepositoryChange, ResolveFinding, TaskComplete, TaskStart, VerifyFinding,
)
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.findings import Findings
from ncp.lifecycle.ledger import Ledger, RequestKey, StoredReceipt, Task, new_id
from ncp.lifecycle.knowledge import GuardedKnowledge
from ncp.lifecycle.review import Review
from ncp.lifecycle.source import KnowledgeSource, Selected, evidence_of

logger = logging.getLogger(__name__)
_T = TypeVar("_T")

# Reads of the store that may run, or hang, at the same time.
_MAX_READS = 8
# Contexts kept in this process, for a repeat of the same request.
_MAX_CONTEXTS = 256
# What counts as an outage. Anything else is a defect or a refusal and is not hidden behind "degraded".
_OUTAGES = ("memory_unavailable",)


class LifecycleService:
    """See the module docstring. ``principal`` is who the process was configured to act as.

    A transport that authenticates its callers passes the authenticated name to
    :meth:`handle` or :meth:`call` instead. Neither is ever taken from a payload.
    """

    def __init__(self, config: NCPConfig, store: Any, *, principal: str | None = None,
                 knowledge: KnowledgeSource | None = None) -> None:
        self.settings = config.lifecycle
        if not self.settings.enabled:
            raise LifecycleError("lifecycle_disabled")
        self.config = config
        self.store = store
        self.ledger = Ledger(
            config.project_root / self.settings.ledger, lock_wait=self.settings.timeout_ms / 1000,
            findings=self.settings.verified_findings)
        self.principal = principal or self.settings.principal
        self.knowledge: KnowledgeSource = knowledge or GuardedKnowledge(config, store, self.ledger)
        self._findings = self.knowledge.findings if isinstance(self.knowledge, GuardedKnowledge) else None
        self._reads = threading.BoundedSemaphore(_MAX_READS)
        self._contexts: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._lock = threading.Lock()

    # -- entry points ----------------------------------------------------

    def handle(self, request: object, *, principal: str | None = None) -> dict[str, Any]:
        """One JSON request, answered. Never raises."""
        request_id = request.get("request_id") if isinstance(request, Mapping) else None
        try:
            if not isinstance(request, Mapping):
                raise LifecycleError("invalid_request", "a request is an object")
            contract.require_version(request.get("version"))
            if set(request) != {"version", "event", "request_id", "payload"}:
                raise LifecycleError("invalid_request", "a request has version, event, request_id and payload")
            result, replayed = self.call(request["event"], request["request_id"], request["payload"],
                                         principal=principal)
            return contract.answer(request_id, result=result, replayed=replayed)
        except LifecycleError as exc:
            return contract.answer(request_id, error=exc)
        except Exception as exc:
            # The text of an unexpected error can have a value in it that must not leave the store.
            logger.error("lifecycle: %s in %s", type(exc).__name__, _place(exc))
            return contract.answer(request_id, error=LifecycleError("internal_error"))

    def call(self, event: object, request_id: object, payload: object, *,
             principal: str | None = None) -> tuple[dict[str, Any], bool]:
        """``(result, whether it is the answer to an earlier, equal request)``. Raises :class:`LifecycleError`."""
        if not isinstance(event, str):
            raise LifecycleError("unknown_event")
        told: Any = contract.parse_event(event, payload)
        if not isinstance(request_id, str) or not 0 < len(request_id) <= 256 or any(
                c.isspace() or ord(c) < 32 for c in request_id):
            raise LifecycleError("invalid_request", "request_id must be a token of at most 256 characters")
        key = self._key(event, request_id, principal)
        payload_digest = digest(contract.VERSION, contract.as_sent(told))
        steps: dict[str, Callable[[Any, RequestKey, str], tuple[dict[str, Any], bool]]] = {
            "on_task_start": self._start, "before_model_call": self._before, "after_model_call": self._after,
            "on_task_complete": self._complete, "on_repository_change": self._change,
            "resolve_finding": self._resolve, "verify_finding": self._verify,
        }
        try:
            return steps[event](told, key, payload_digest)
        except Exception as exc:
            if not isinstance(exc, LifecycleError) and not is_outage(exc):
                raise
            refused = exc if isinstance(exc, LifecycleError) else LifecycleError("memory_unavailable")
            if refused.code in _OUTAGES and isinstance(told, (TaskStart, BeforeModelCall)):
                # A host may go on without memory after this, so it has to be certain that it may.
                self._require_optional(told.required_item_ids if isinstance(told, BeforeModelCall) else (), exc)
            if refused is exc:
                raise
            raise refused from exc

    def _key(self, event: str, request_id: str, principal: str | None) -> RequestKey:
        caller = principal or self.principal
        if caller is None:
            raise LifecycleError("access_denied", "the process has no configured principal")
        return RequestKey(self.settings.repository_id, caller, event, request_id)

    def review(self, principal: str) -> Review:
        """The decisions of a reviewer, for trusted code that has authenticated ``principal``."""
        if not isinstance(self.knowledge, GuardedKnowledge):
            raise LifecycleError("capability_unavailable")
        self._bound(self.settings.repository_id)
        return Review(self.knowledge, principal)

    def without_memory(self, asked: BeforeModelCall) -> dict[str, Any]:
        """The receipt of a turn whose task could not even be started."""
        return self._degraded(asked, LifecycleError("memory_unavailable"))

    def issue_owned(self, asked: BeforeModelCall, principal: str | None,
                    select: Callable[[Task, int], Selected]) -> dict[str, Any]:
        """:meth:`_before` for a context that ``ncp.run`` assembles. The same rules, and the same receipt."""
        key = self._key("before_model_call", f"run-{uuid4().hex}", principal)
        return self._attempt(asked, key, digest(contract.VERSION, asked.model_dump(mode="json")), select)[0]

    def close_owned(self, payload: dict[str, Any], principal: str | None, turn_id: str | None) -> dict[str, Any]:
        """:meth:`_after` for a turn that ``ncp.run`` has recorded already, as ``turn_id``."""
        told: AfterModelCall = contract.parse(AfterModelCall, payload)
        key = self._key("after_model_call", f"run-{uuid4().hex}", principal)
        return self._after(told, key, digest(contract.VERSION, payload), lambda *_: turn_id)[0]

    # -- the events ------------------------------------------------------

    def _start(self, told: TaskStart, key: RequestKey, payload_digest: str) -> tuple[dict[str, Any], bool]:
        binding = self._bound(told.repository_id)
        if told.workspace is not None:
            require_workspace(self.config, told.workspace)
        pipeline_id = self.knowledge.pipeline(told.task_id)
        self.bounded(lambda: self.knowledge.authorize(key.principal, pipeline_id))
        # The host says what it can do; NCP cannot see whether it does. So it promises no more than that.
        delivery = "automatic" if told.host.capabilities.modify_input else "manual"

        def work() -> Callable[[Any], dict[str, Any]]:
            task = Task(new_id("tsk"), key.principal, told.task_id, pipeline_id, told.revision, told.host.name,
                        delivery, False, None if self._findings is None else told.run_id or new_id("run"))

            def apply(connection: Any) -> dict[str, Any]:
                self.ledger.trim(connection, self.settings.retention_days)
                self.ledger.add_task(connection, task)
                return {
                    "task_handle": task.handle, "repository_id": binding.repository_id, "revision": told.revision,
                    "pipeline_id": pipeline_id, "principal": key.principal,
                    "capabilities": {
                        "delivery": delivery, "report_delivery": told.host.capabilities.report_delivery,
                        "knowledge": self.knowledge.available,
                        "repository_change": self.knowledge.may_report_changes(key.principal),
                        **({} if self._findings is None else {"findings": self._findings.capability}),
                    },
                    "max_context_tokens": self.settings.max_context_tokens, "timeout_ms": self.settings.timeout_ms,
                    **({} if task.run_id is None else {"run_id": task.run_id}),
                }

            return apply

        return self._once(key, payload_digest, work)

    def _before(self, told: BeforeModelCall, key: RequestKey, payload_digest: str) -> tuple[dict[str, Any], bool]:
        return self._attempt(told, key, payload_digest,
                             lambda task, budget: self.knowledge.select(task, told, budget=budget))

    def _attempt(self, told: BeforeModelCall, key: RequestKey, payload_digest: str,
                 select: Callable[[Task, int], Selected]) -> tuple[dict[str, Any], bool]:
        try:
            task = self._task(told.task_handle, key.principal)
            known = self.ledger.begin(key, payload_digest)
        except LifecycleError as exc:
            if exc.code not in _OUTAGES:
                raise
            return self._degraded(told, exc), False
        if known is not None:
            return self._again(task, known), True
        try:
            return self._issue(task, told, key, select)
        except BaseException:
            self._forget(key)
            raise

    def _issue(self, task: Task, told: BeforeModelCall, key: RequestKey,
               select: Callable[[Task, int], Selected]) -> tuple[dict[str, Any], bool]:
        """Select within the time and the budget there is, and write the receipt."""
        budget = min(told.max_tokens, self.settings.max_context_tokens)
        revision = told.revision or task.revision
        started = time.perf_counter()
        degraded: str | None = None
        selected: list[Selected] = []
        offered: list[str] = []

        def read(done: list[Selected] = selected) -> list[str]:
            done.append(select(task, budget))
            return [] if self._findings is None else self._findings.offers(task, told)

        try:
            offered = self.bounded(read)
        except LifecycleError as exc:
            if exc.code not in _OUTAGES:
                raise
            # A read that ran out of time may still end later. What was there by now counts, and is looked at once.
            selected = list(selected)
            if not selected:  # otherwise only the ids of findings are missing, and those are a hint
                degraded = self._require_optional(told.required_item_ids, exc)
        chosen = selected[0] if selected else Selected("", 0, budget)
        elapsed = (time.perf_counter() - started) * 1000
        receipt_id = new_id("rcp")
        receipt: dict[str, Any] = {
            "receipt_id": receipt_id,
            "status": "degraded" if degraded else "ready" if chosen.items else "empty",
            "reason": degraded or (None if chosen.items else chosen.reason or "nothing_relevant"),
            "delivery": task.delivery, "revision": revision, "context": chosen.context,
            "context_tokens": chosen.context_tokens, "budget_tokens": chosen.budget_tokens,
            "items": [{
                "item_id": item.item_id, "item_revision": item.item_revision, "scope": item.scope,
                "required": item.required, "reasons": list(item.reasons), "estimated_tokens": item.estimated_tokens,
                "evidence_ids": [e["evidence_id"] for e in item.evidence], "entry": item.entry,
            } for item in chosen.items],
            "evidence": evidence_of(chosen.items), "withheld": dict(chosen.withheld),
            **({} if self._findings is None else {"finding_ids": offered}),
        }

        def apply(connection: Any) -> dict[str, Any]:
            self.ledger.add_receipt(connection, handle=task.handle, turn_id=told.turn_id, attempt_id=told.attempt_id,
                                    receipt=receipt, assembly_ms=elapsed)
            return {"receipt_id": receipt["receipt_id"]}  # never its text

        self._keep(receipt)  # before the answer is known to a duplicate that runs at the same time
        try:
            stored, known = self.ledger.finish(key, apply)
        except LifecycleError as exc:
            self._drop(receipt_id)
            if exc.code not in _OUTAGES:
                raise
            return self._degraded(told, exc), False
        if known:
            self._drop(receipt_id)
            return self._again(task, stored), True
        return receipt, False

    def _keep(self, receipt: dict[str, Any]) -> None:
        """A copy of its own: what the caller does with the receipt must not change what a repeat is checked against."""
        kept = copy.deepcopy(receipt)
        with self._lock:
            self._contexts[receipt["receipt_id"]] = kept
            while len(self._contexts) > _MAX_CONTEXTS:
                self._contexts.popitem(last=False)

    def _drop(self, receipt_id: str) -> None:
        with self._lock:
            self._contexts.pop(receipt_id, None)

    def _again(self, task: Task, known: Mapping[str, Any]) -> dict[str, Any]:
        """The same receipt, if this caller may still see all of it, as it was."""
        with self._lock:
            receipt = self._contexts.get(known["receipt_id"])
        if receipt is None:
            raise LifecycleError("replay_unavailable")
        items = {item["item_id"]: item["item_revision"] for item in receipt["items"]}
        self.bounded(lambda: self.knowledge.authorize(task.principal, task.pipeline_id))
        if items and not self.bounded(lambda: self.knowledge.still_shown(task, receipt["revision"], items)):
            self._drop(known["receipt_id"])
            raise LifecycleError("replay_unavailable")
        again = copy.deepcopy(receipt)
        if self._findings is not None and (offered := again["finding_ids"]):
            findings = self._findings
            try:
                again["finding_ids"] = self.bounded(lambda: findings.still_offered(task, receipt["revision"], offered))
            except LifecycleError as exc:
                if exc.code not in _OUTAGES:
                    raise
                again["finding_ids"] = []
        return again

    def _after(self, told: AfterModelCall, key: RequestKey, payload_digest: str,
               record: Callable[[Task, StoredReceipt, AfterModelCall], str | None] | None = None,
               ) -> tuple[dict[str, Any], bool]:
        def work() -> Callable[[Any], dict[str, Any]]:
            task = self._task(told.task_handle, key.principal, closed=True)
            receipt = self.ledger.receipt(told.receipt_id, task.handle)
            if receipt.closed:
                raise LifecycleError("receipt_closed")
            if receipt.attempt_id != told.attempt_id:
                raise LifecycleError("unknown_receipt", "the receipt belongs to another attempt")
            _require_received(told, set(receipt.items))
            turn_id = (record or self.knowledge.record_turn)(task, receipt, told)

            def apply(connection: Any) -> dict[str, Any]:
                self.ledger.close_receipt(
                    connection, receipt.receipt_id, dispatch=told.dispatch, outcome=told.outcome,
                    delivered=told.delivered_ids, used=told.used_ids, verified=told.verified_ids,
                    usage=told.usage.model_dump(mode="json"), turn_id=turn_id)
                delivered = None if told.delivered_ids is None else set(told.delivered_ids)
                return {
                    "receipt_id": receipt.receipt_id, "outcome": told.outcome, "turn_id": turn_id,
                    "delivered": None if delivered is None else len(delivered),
                    "omitted_ids": None if delivered is None else [i for i in receipt.items if i not in delivered],
                }

            return apply

        return self._once(key, payload_digest, work)

    def _complete(self, told: TaskComplete, key: RequestKey, payload_digest: str) -> tuple[dict[str, Any], bool]:
        def work() -> Callable[[Any], dict[str, Any]]:
            task = self._task(told.task_handle, key.principal)
            self._bound(self.settings.repository_id)
            self.knowledge.authorize(key.principal, task.pipeline_id)
            save = self.knowledge.save(task, told, key)

            def apply(connection: Any) -> dict[str, Any]:
                abandoned = self.ledger.close_task(connection, task.handle, told.outcome)
                return {"task_handle": task.handle, "outcome": told.outcome, **save(connection),
                        "abandoned_receipts": abandoned}

            return apply

        return self._once(key, payload_digest, work)

    def _change(self, told: RepositoryChange, key: RequestKey, payload_digest: str) -> tuple[dict[str, Any], bool]:
        def work() -> Callable[[Any], dict[str, Any]]:
            binding = self._bound(told.repository_id)
            if not self.knowledge.available:
                raise LifecycleError("capability_unavailable")
            if not self.knowledge.may_report_changes(key.principal):
                raise LifecycleError("access_denied")
            change = self.knowledge.change(key.principal, told)
            return lambda connection: {
                "repository_id": binding.repository_id, "new_revision": told.new_revision, **change(connection)}

        result = self._once(key, payload_digest, work)
        with self._lock:
            self._contexts.clear()
        return result

    def _resolve(self, told: ResolveFinding, key: RequestKey, payload_digest: str) -> tuple[dict[str, Any], bool]:
        """Never from a cache, not even for the same request: whether it may be read and holds is a matter of now."""
        findings, task = self._require_findings(), self._task(told.task_handle, key.principal)
        self._bound(self.settings.repository_id)
        return self.bounded(lambda: findings.resolve(task, told)), False

    def _verify(self, told: VerifyFinding, key: RequestKey, payload_digest: str) -> tuple[dict[str, Any], bool]:
        findings, task = self._require_findings(), self._task(told.task_handle, key.principal)
        self._bound(self.settings.repository_id)
        work = self.bounded(lambda: findings.verify(task, told))
        return self._once(key, payload_digest, lambda: self.bounded(work))

    def _require_findings(self) -> Findings:
        if self._findings is None:
            raise LifecycleError("capability_unavailable", "[lifecycle] verified_findings is off")
        return self._findings

    # -- helpers ---------------------------------------------------------

    def _once(self, key: RequestKey, payload_digest: str,
              work: Callable[[], Callable[[Any], dict[str, Any]]]) -> tuple[dict[str, Any], bool]:
        known = self.ledger.begin(key, payload_digest)
        if known is not None:
            return known, True
        try:
            return self.ledger.finish(key, work())
        except LifecycleError as exc:
            if exc.code not in _OUTAGES:  # after an outage the store may have part of it, so the payload stays fixed
                self._forget(key)
            raise

    def _forget(self, key: RequestKey) -> None:
        try:
            self.ledger.forget(key)
        except LifecycleError:
            logger.warning("lifecycle: a refused request could not be forgotten")

    def _bound(self, repository_id: str) -> Binding:
        binding = self.bounded(lambda: require_binding(self.ledger, self.config, self.store))
        if binding.repository_id != repository_id:
            raise LifecycleError("repository_mismatch")
        return binding

    def _task(self, handle: str, principal: str, *, closed: bool = False) -> Task:
        task = self.ledger.task(handle, principal)
        if task.closed and not closed:
            raise LifecycleError("task_closed")
        return task

    def _require_optional(self, required: Sequence[str], exc: Exception) -> str:
        """An outage only degrades what was optional. ``timeout`` or ``outage``, for the receipt.

        The ledger is asked now. What this process saw earlier says nothing: another
        one may have published a mandatory fact since. If the ledger cannot answer,
        nobody knows, and the call is blocked.
        """
        try:
            blocked = bool(required) or self.knowledge.has_mandatory()
        except Exception as unknown:
            if not isinstance(unknown, LifecycleError) and not is_outage(unknown):
                raise
            raise LifecycleError(
                "mandatory_unavailable", "memory is out, and nobody can tell whether something is mandatory") from exc
        if blocked:
            raise LifecycleError("mandatory_unavailable", "memory cannot be used now") from exc
        return "timeout" if isinstance(exc.__cause__, TimeoutError) else "outage"

    def _degraded(self, told: BeforeModelCall, exc: LifecycleError) -> dict[str, Any]:
        """The answer without a ledger: empty, visible, and with nothing to report against."""
        reason = self._require_optional(told.required_item_ids, exc)
        return {
            "receipt_id": None, "status": "degraded", "reason": reason, "delivery": "manual",
            "revision": told.revision or "0" * 40, "context": "", "context_tokens": 0,
            "budget_tokens": min(told.max_tokens, self.settings.max_context_tokens), "items": [], "evidence": [],
            "withheld": {}, **({} if self._findings is None else {"finding_ids": []}),
        }

    def bounded(self, read: Callable[[], _T]) -> _T:
        """``read`` in a thread of its own, for at most ``timeout_ms``. ``memory_unavailable`` if it fails or is late.

        A late one cannot be stopped, so it must not write. It keeps one of a few
        places until it ends; if none is left, the store hangs and is not asked again.
        """
        if not self._reads.acquire(blocking=False):
            raise LifecycleError("memory_unavailable", "too many reads are waiting for the store")
        done: list[tuple[bool, Any]] = []

        def run() -> None:
            try:
                done.append((True, read()))
            except BaseException as exc:
                done.append((False, exc))
            finally:
                self._reads.release()

        thread = threading.Thread(target=run, name="ncp-lifecycle-read", daemon=True)
        thread.start()
        thread.join(self.settings.timeout_ms / 1000)
        if not done:
            raise LifecycleError("memory_unavailable", "the store did not answer in time") from TimeoutError()
        ok, value = done[0]
        if ok:
            return value
        if isinstance(value, LifecycleError):
            raise value
        if is_outage(value):
            raise LifecycleError("memory_unavailable") from value
        raise value


def is_outage(exc: BaseException) -> bool:
    """Whether the store or a file failed, as opposed to a refusal or a defect."""
    import sqlite3

    from ncp.stores.base import NCPStoreError

    seen: BaseException | None = exc
    while seen is not None:
        if isinstance(seen, (NCPStoreError, sqlite3.Error, OSError)) or type(seen).__module__.partition(".")[0] in (
                "psycopg", "psycopg_pool", "redis"):
            return True
        seen = seen.__cause__
    return False


def _require_received(told: AfterModelCall, received: set[str]) -> None:
    """An attempt can only be told about what it was given; and only what was sent can have been used."""
    if not set(told.delivered_ids or ()) <= received:
        raise LifecycleError("items_outside_receipt")
    sent = received if told.delivered_ids is None else set(told.delivered_ids)
    if not {*(told.used_ids or ()), *(told.verified_ids or ())} <= sent:
        raise LifecycleError("items_outside_receipt")


def _place(exc: BaseException) -> str:
    frame = exc.__traceback__
    while frame is not None and frame.tb_next is not None:
        frame = frame.tb_next
    return "?" if frame is None else f"{frame.tb_frame.f_globals.get('__name__', '?')}:{frame.tb_lineno}"


def log_to_stderr() -> None:
    """For servers whose stdout carries the protocol."""
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
    root = logging.getLogger("ncp.lifecycle")
    root.addHandler(handler)
    root.propagate = False
