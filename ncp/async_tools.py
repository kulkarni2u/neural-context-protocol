"""Reference Messages API loop that runs NCP ledger tasks as async tool calls.

Claude's Messages API async tools (``wait_20261101``, ``tool_result`` blocks
with ``status: "running"``) let a slow custom tool answer right away while
Claude keeps working. NCP's task ledger is exactly that shape: a task is
created and assigned to a worker, the worker heartbeats ``progress`` and
finishes with a ``result``. This module joins the two:

* ``ncp_delegate`` creates a ledger task (``assign_to`` a worker, with
  ``dedupe_key = tool_use_id`` so a retried request never creates a second
  task) and answers with a running result naming the ``task_id``.
* ``ncp_cancel_task`` cancels a task Claude no longer needs.
* The wait tool is declared on the first request. A held ``wait`` call, or an
  ``end_turn`` while tasks still run, blocks on :func:`ncp.task_watch.watch_tasks`,
  which wakes on the doorbell, polls for other processes, and checks the
  ledger so failures that write no whisper (lease expiry, exhausted release,
  cancel) still end the call.
* Progress becomes a running late result; ``done`` becomes the final result;
  ``failed``/``cancelled`` become a ``failed`` result.

The client is injected and only ``client.messages.create(**kwargs)`` is used,
so any object with that method works (the tests use a scripted fake). With the
official SDK, use ``anthropic>=2.19.0`` (``pip install
"neural-context-protocol[async-tools]"``); earlier releases lack the wait tool
and ``status`` types.

Not covered: message threads, batches, compaction, the SDK tool runner (which
does not support async tools), and user messages that arrive while a call is
held. Worker output is untrusted; risky steps must be gated in your own code,
not by anything a late result says.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
import time
from typing import Any

from ncp.notify import DEFAULT_POLL_INTERVAL, Notifier
from ncp.stores.base import BaseStore
from ncp.task_watch import TERMINAL_TASK_STATUSES, TaskUpdate, collect_task_updates, watch_tasks
from ncp.tasks import TaskService, TaskSettings

MIN_ANTHROPIC_VERSION = "2.19.0"
WAIT_TOOL_TYPE = "wait_20261101"
WAIT_TOOL_NAME = "wait"
DELEGATE_TOOL_NAME = "ncp_delegate"
CANCEL_TOOL_NAME = "ncp_cancel_task"

# Wording Anthropic recommends for the answer to a wait call.
WAIT_RESULT_ARRIVED = "A result arrived."
WAIT_NO_NEWS = "No news. The wait ended after {seconds} seconds."
WAIT_NONE_RUNNING = "No call is running."

DELEGATE_TOOL: dict[str, Any] = {
    "name": DELEGATE_TOOL_NAME,
    "description": (
        "Hand a self-contained piece of work to another agent through the NCP task ledger. "
        "Returns at once with a task_id while the work runs; the outcome arrives later as a "
        "result of this same call. Use it for work that takes minutes."
    ),
    "input_schema": {
        "type": "object",
        "properties": {
            "title": {"type": "string", "description": "What the worker must do, stated completely."},
            "assign_to": {"type": "string", "description": "Worker agent id. Omit for the default worker."},
            "slot": {"type": "string", "description": "Ledger slot (a short slug, no spaces). Optional."},
        },
        "required": ["title"],
        "additionalProperties": False,
    },
}

CANCEL_TOOL: dict[str, Any] = {
    "name": CANCEL_TOOL_NAME,
    "description": "Cancel an NCP task started with ncp_delegate that is no longer needed.",
    "input_schema": {
        "type": "object",
        "properties": {
            "task_id": {"type": "string"},
            "reason": {"type": "string"},
        },
        "required": ["task_id"],
        "additionalProperties": False,
    },
}

ToolHandler = Callable[[dict[str, Any]], str]


@dataclass
class RunningCall:
    tool_use_id: str
    task_id: str


@dataclass
class LoopResult:
    """Outcome of :meth:`AsyncTaskLoop.run`."""

    messages: list[dict[str, Any]]
    stop_reason: str | None
    final_text: str
    requests: int
    abandoned_task_ids: list[str] = field(default_factory=list)


def _get(block: Any, name: str, default: Any = None) -> Any:
    if isinstance(block, Mapping):
        return block.get(name, default)
    return getattr(block, name, default)


def _as_param(block: Any) -> Any:
    """A response block in a form ``messages.create`` accepts back."""

    if hasattr(block, "model_dump"):
        return block.model_dump(exclude_none=True)
    return block


def calls_in(content: Sequence[Any]) -> list[Any]:
    return [b for b in content if _get(b, "type") == "tool_use"]


def wait_tool(max_wait_seconds: int | None) -> dict[str, Any]:
    tool: dict[str, Any] = {"type": WAIT_TOOL_TYPE, "name": WAIT_TOOL_NAME}
    if max_wait_seconds is not None:
        tool["max_wait_seconds"] = int(max_wait_seconds)
    return tool


def update_block(tool_use_id: str, update: TaskUpdate) -> dict[str, Any]:
    """The late (or first) ``tool_result`` block for one task update."""

    block: dict[str, Any] = {"type": "tool_result", "tool_use_id": tool_use_id, "content": update.render()}
    if update.status == "running":
        block["status"] = "running"
    elif update.status == "failed":
        block["status"] = "failed"
    return block


class AsyncTaskLoop:
    """One conversation in which Claude delegates NCP tasks as async tool calls.

    ``model`` is required: the loop has no default model. It must support
    async tools (on the Claude API, ``capabilities.async_tools.supported`` in
    the Models API). ``agent_id`` is the creator of the tasks (the agent this loop speaks for);
    progress and results are addressed to it. ``max_wait_seconds`` is sent to
    Claude and enforced here. ``max_idle_seconds`` bounds how long the loop
    waits after Claude ends its turn with calls still running; when it passes,
    the remaining calls are ended with a ``failed`` result and their tasks
    cancelled.
    """

    def __init__(
        self,
        client: Any,
        *,
        store: BaseStore,
        notifier: Notifier | None,
        agent_id: str,
        pipeline_id: str,
        default_worker: str,
        settings: TaskSettings,
        model: str,
        system: str | None = None,
        max_tokens: int = 16000,
        default_slot: str = "delegated",
        max_wait_seconds: int = 600,
        max_idle_seconds: float = 3600.0,
        poll_interval: float = DEFAULT_POLL_INTERVAL,
        extra_tools: Sequence[dict[str, Any]] = (),
        tool_handlers: Mapping[str, ToolHandler] | None = None,
        create_kwargs: Mapping[str, Any] | None = None,
        max_requests: int = 50,
        on_text: Callable[[str], None] | None = None,
    ) -> None:
        self.client = client
        self.store = store
        self.notifier = notifier
        self.agent_id = agent_id
        self.pipeline_id = pipeline_id
        self.default_worker = default_worker
        self.service = TaskService(store, notifier, settings)
        self.service.require_enabled("async NCP tasks")
        self.model = model
        self.system = system
        self.max_tokens = max_tokens
        self.default_slot = default_slot
        self.max_wait_seconds = max_wait_seconds
        self.max_idle_seconds = max_idle_seconds
        self.poll_interval = poll_interval
        self.tool_handlers = dict(tool_handlers or {})
        self.create_kwargs = dict(create_kwargs or {})
        self.max_requests = max_requests
        self.on_text = on_text
        names = {DELEGATE_TOOL_NAME, CANCEL_TOOL_NAME, WAIT_TOOL_NAME}
        for tool in extra_tools:
            if tool.get("name") in names:
                raise ValueError(f"extra tool name {tool.get('name')!r} is reserved by the async loop")
            if tool.get("name") not in self.tool_handlers:
                raise ValueError(f"extra tool {tool.get('name')!r} has no handler")
        # The wait tool goes on the first request and stays: adding it later breaks the cache.
        self.tools: list[dict[str, Any]] = [DELEGATE_TOOL, CANCEL_TOOL, *extra_tools, wait_tool(max_wait_seconds)]
        self.messages: list[dict[str, Any]] = []
        self.running: dict[str, RunningCall] = {}  # task_id -> call
        self.requests = 0

    # -- tool handling -------------------------------------------------

    def _delegate(self, tool_use_id: str, args: Mapping[str, Any]) -> dict[str, Any]:
        title = str(args.get("title") or "").strip()
        if not title:
            return {"type": "tool_result", "tool_use_id": tool_use_id, "status": "failed",
                    "content": "ncp_delegate needs a non-empty title."}
        try:
            created = self.service.create(
                agent_id=self.agent_id,
                pipeline_id=self.pipeline_id,
                slot=str(args.get("slot") or self.default_slot),
                title=title,
                dedupe_key=tool_use_id,
                assign_to=str(args.get("assign_to") or self.default_worker),
            )
        except ValueError as exc:
            return {"type": "tool_result", "tool_use_id": tool_use_id, "status": "failed",
                    "content": f"Could not create the NCP task: {exc}"}
        task = created["task"]
        assert isinstance(task, dict)
        task_id = str(task["task_id"])
        if task.get("status") in TERMINAL_TASK_STATUSES:
            # A retry of a request whose task already finished: answer with the outcome.
            updates = collect_task_updates(
                self.store, self.notifier, agent_id=self.agent_id, pipeline_id=self.pipeline_id,
                task_ids=[task_id],
            )
            if updates:
                return update_block(tool_use_id, updates[0])
            status_value = task.get("status")
            return update_block(
                tool_use_id,
                TaskUpdate(
                    task_id=task_id,
                    status="completed" if status_value == "done" else "failed",
                    task=task,
                ),
            )
        self.running[task_id] = RunningCall(tool_use_id=tool_use_id, task_id=task_id)
        worker = args.get("assign_to") or self.default_worker
        return {
            "type": "tool_result",
            "tool_use_id": tool_use_id,
            "status": "running",
            "content": f"Started NCP task {task_id} for {worker}. It is still running.",
        }

    def _cancel(self, tool_use_id: str, args: Mapping[str, Any]) -> dict[str, Any]:
        task_id = str(args.get("task_id") or "")
        if task_id not in self.running:
            return {"type": "tool_result", "tool_use_id": tool_use_id, "status": "failed",
                    "content": "That NCP task is not running in this conversation."}
        outcome = self.service.cancel(
            agent_id=self.agent_id, task_id=task_id, reason=args.get("reason"), pipeline_id=self.pipeline_id,
        )
        if outcome.get("ok"):
            # The delegate call's own ending arrives as its late result (ledger: cancelled).
            return {"type": "tool_result", "tool_use_id": tool_use_id, "content": f"Cancelled NCP task {task_id}."}
        return {"type": "tool_result", "tool_use_id": tool_use_id, "status": "failed",
                "content": f"Could not cancel NCP task {task_id}: {outcome.get('reason')}"}

    def _custom(self, name: str, tool_use_id: str, args: dict[str, Any]) -> dict[str, Any]:
        handler = self.tool_handlers.get(name)
        if handler is None:
            return {"type": "tool_result", "tool_use_id": tool_use_id, "status": "failed",
                    "content": f"Unknown tool {name!r}."}
        try:
            return {"type": "tool_result", "tool_use_id": tool_use_id, "content": str(handler(args))}
        except Exception as exc:  # report, never crash the loop
            return {"type": "tool_result", "tool_use_id": tool_use_id, "status": "failed",
                    "content": f"{name} failed: {exc}"}

    # -- late results --------------------------------------------------

    def _late_blocks(self, updates: Sequence[TaskUpdate]) -> list[dict[str, Any]]:
        blocks: list[dict[str, Any]] = []
        for update in updates:
            call = self.running.get(update.task_id)
            if call is None:
                continue  # nothing may follow a final result
            blocks.append(update_block(call.tool_use_id, update))
            if update.final:
                del self.running[update.task_id]
        return blocks

    def _watch(self, timeout: float, only: set[str] | None = None) -> list[dict[str, Any]]:
        task_ids = [t for t in self.running if only is None or t in only]
        if not task_ids:
            return []
        updates = watch_tasks(
            self.store, self.notifier, self.agent_id, self.pipeline_id,
            task_ids, timeout, self.poll_interval,
        )
        return self._late_blocks(updates)

    def _abandon(self, reason: str) -> list[dict[str, Any]]:
        blocks: list[dict[str, Any]] = []
        for task_id, call in list(self.running.items()):
            self.service.cancel(agent_id=self.agent_id, task_id=task_id, reason=reason, pipeline_id=self.pipeline_id)
            blocks.append({"type": "tool_result", "tool_use_id": call.tool_use_id, "status": "failed",
                           "content": f"Stopped waiting for NCP task {task_id}: {reason}. The task was cancelled."})
            del self.running[task_id]
        return blocks

    # -- the loop ------------------------------------------------------

    def _create(self) -> Any:
        kwargs: dict[str, Any] = {
            "model": self.model,
            "max_tokens": self.max_tokens,
            "tools": self.tools,
            "messages": self.messages,
            **self.create_kwargs,
        }
        if self.system is not None:
            kwargs["system"] = self.system
        self.requests += 1
        return self.client.messages.create(**kwargs)

    def _emit_text(self, content: Sequence[Any]) -> str:
        texts = [str(_get(b, "text", "")) for b in content if _get(b, "type") == "text"]
        text = "".join(texts)
        if text and self.on_text is not None:
            self.on_text(text)
        return text

    def run(self, prompt: str | list[dict[str, Any]]) -> LoopResult:
        """Run until Claude ends its turn with no call running (or a limit is hit)."""

        self.messages.append({"role": "user", "content": prompt})
        final_text = ""
        stop_reason: str | None = None
        abandoned: list[str] = []
        while self.requests < self.max_requests:
            try:
                response = self._create()
            except Exception as exc:
                # Preserve the API exception; independently attempt every cleanup.
                for task_id in list(self.running):
                    try:
                        outcome = self.service.cancel(
                            agent_id=self.agent_id, task_id=task_id,
                            reason="Messages API request failed", pipeline_id=self.pipeline_id,
                        )
                        if outcome.get("ok") or outcome.get("reason") in ("terminal", "not_found"):
                            del self.running[task_id]
                    except Exception as cleanup_error:
                        exc.add_note(f"Could not cancel NCP task {task_id}: {cleanup_error}")
                if self.running:
                    exc.add_note("NCP tasks still needing recovery: " + ", ".join(self.running))
                raise
            stop_reason = _get(response, "stop_reason")
            content = list(_get(response, "content", []) or [])
            if stop_reason in ("refusal", "max_tokens", "model_context_window_exceeded"):
                # Leave the response out; a caller can inspect stop_reason and retry.
                if self.running:
                    abandoned.extend(self.running)
                    self._abandon(f"Messages API stopped with {stop_reason}")
                break
            # An empty end_turn response is kept: the API accepts it, and dropping it
            # would merge the next late result into the message with the first result.
            self.messages.append({"role": "assistant", "content": [_as_param(b) for b in content]})
            text = self._emit_text(content)
            if text:
                final_text = text
            calls = calls_in(content)

            if calls:
                # Calls started by this response get their first result in this
                # message, so only calls that were already running may get late ones.
                prior = set(self.running)
                results: list[dict[str, Any]] = []
                wait_ids: list[tuple[str, dict[str, Any]]] = []
                for call in calls:
                    name, call_id = str(_get(call, "name")), str(_get(call, "id"))
                    args = dict(_get(call, "input", {}) or {})
                    if name == WAIT_TOOL_NAME:
                        wait_ids.append((call_id, args))
                    elif name == DELEGATE_TOOL_NAME:
                        results.append(self._delegate(call_id, args))
                    elif name == CANCEL_TOOL_NAME:
                        results.append(self._cancel(call_id, args))
                    else:
                        results.append(self._custom(name, call_id, args))
                # Hold a wait only when it is the response's sole call (otherwise the
                # other calls' first results would be delayed) and a call is running.
                hold = len(calls) == 1 and bool(wait_ids) and bool(prior)
                started = time.monotonic()
                if hold:
                    _, wait_args = wait_ids[0]
                    limit = float(self.max_wait_seconds)
                    asked = wait_args.get("timeout_seconds")
                    if isinstance(asked, (int, float)) and asked > 0:
                        limit = min(limit, float(asked))
                    late = self._watch(limit, prior)
                else:
                    late = self._watch(0.0, prior)
                held_for = int(time.monotonic() - started) if hold else 0
                for call_id, _ in wait_ids:
                    if late:
                        answer = WAIT_RESULT_ARRIVED
                    elif self.running:
                        answer = WAIT_NO_NEWS.format(seconds=held_for)
                    else:
                        answer = WAIT_NONE_RUNNING
                    results.append({"type": "tool_result", "tool_use_id": call_id, "content": answer})
                self.messages.append({"role": "user", "content": results + late})
                continue

            # Claude ended its turn.
            if not self.running:
                break
            idle_deadline = time.monotonic() + self.max_idle_seconds
            late = []
            while not late and self.running:
                remaining = idle_deadline - time.monotonic()
                if remaining <= 0:
                    abandoned = list(self.running)
                    late = self._abandon("no result within max_idle_seconds")
                    break
                late = self._watch(min(remaining, float(self.max_wait_seconds)))
            if not late:
                break
            self.messages.append({"role": "user", "content": late})
        if self.running and self.requests >= self.max_requests:
            abandoned.extend(self.running)
            self._abandon("the loop reached max_requests")
        return LoopResult(
            messages=self.messages,
            stop_reason=stop_reason,
            final_text=final_text,
            requests=self.requests,
            abandoned_task_ids=abandoned,
        )


__all__ = [
    "AsyncTaskLoop",
    "CANCEL_TOOL",
    "DELEGATE_TOOL",
    "LoopResult",
    "MIN_ANTHROPIC_VERSION",
    "WAIT_TOOL_TYPE",
    "update_block",
    "wait_tool",
]
