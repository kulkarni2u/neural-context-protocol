"""NCP ledger tasks as Claude async tool calls (docs/NCP_ASYNC_TOOLS.md).

A router conversation with Claude delegates a slow review to a worker through
the NCP task ledger. Claude gets a running result at once, keeps talking, and
waits. The worker (a thread here, any process in practice) claims the task,
reports progress and completes it, and each step reaches Claude as a late
result of the same tool call.

Run offline, with a scripted stand-in for the Messages API:

    python examples/14_async_tools.py

Run against the real API (needs ``pip install "neural-context-protocol[async-tools]"``
and credentials: ``ant auth login`` or ``ANTHROPIC_API_KEY``):

    python examples/14_async_tools.py --live
"""

from __future__ import annotations

import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from ncp.async_tools import AsyncTaskLoop
from ncp.notify import InProcessNotifier
from ncp.stores.sqlite import SQLiteStore
from ncp.tasks import TaskService, TaskSettings

PIPELINE = "async_tools_demo"
SETTINGS = TaskSettings(enabled=True)


def worker(store: SQLiteStore, notifier: InProcessNotifier) -> None:
    """A ledger worker. It knows nothing about async tools."""

    service = TaskService(store, notifier, SETTINGS)
    while True:
        claimed = service.claim(agent_id="reviewer", pipeline_id=PIPELINE, lease_seconds=60)
        if claimed["claimed"]:
            break
        time.sleep(0.2)
    task = claimed["task"]
    assert isinstance(task, dict)
    token = str(claimed["lease_token"])
    time.sleep(1.0)
    service.heartbeat(task_id=task["task_id"], lease_token=token,
                      progress={"status": "working", "pct": 50, "note": "read 6 of 12 files"})
    time.sleep(1.0)
    service.complete(task_id=task["task_id"], lease_token=token,
                     summary="No blocking issues; one nit in api/routes.py (unused import).")


def scripted_client() -> Any:
    """Stands in for ``anthropic.Anthropic()``: the responses Claude would give."""

    def tool_use(call_id: str, name: str, **args: Any) -> SimpleNamespace:
        return SimpleNamespace(type="tool_use", id=call_id, name=name, input=args)

    def text(value: str) -> SimpleNamespace:
        return SimpleNamespace(type="text", text=value)

    script = [
        SimpleNamespace(stop_reason="tool_use", content=[
            text("I'll hand the review to the reviewer."),
            tool_use("toolu_1", "ncp_delegate", title="Review PR 142 for correctness", assign_to="reviewer"),
        ]),
        SimpleNamespace(stop_reason="tool_use", content=[
            text("The review is running."), tool_use("toolu_2", "wait", timeout_seconds=30),
        ]),
        SimpleNamespace(stop_reason="tool_use", content=[
            text("Halfway through."), tool_use("toolu_3", "wait", timeout_seconds=30),
        ]),
        SimpleNamespace(stop_reason="end_turn", content=[
            text("Review done: no blocking issues, one unused import in api/routes.py."),
        ]),
    ]

    def create(**kwargs: Any) -> SimpleNamespace:
        last = kwargs["messages"][-1]["content"]
        if isinstance(last, list):
            for block in last:
                print(f"  -> tool_result {block['tool_use_id']} status={block.get('status', 'completed')}: "
                      f"{block['content'].splitlines()[0]}")
        return script.pop(0)

    return SimpleNamespace(messages=SimpleNamespace(create=create))


def main() -> None:
    live = "--live" in sys.argv
    with tempfile.TemporaryDirectory() as tmp:
        store = SQLiteStore(Path(tmp) / "demo.db")
        notifier = InProcessNotifier()
        if live:
            import anthropic

            client: Any = anthropic.Anthropic()
        else:
            client = scripted_client()
        loop = AsyncTaskLoop(
            client,
            store=store,
            notifier=notifier,
            agent_id="router",
            pipeline_id=PIPELINE,
            default_worker="reviewer",
            settings=SETTINGS,
            model="claude-opus-5-5",
            system="Delegate slow work with ncp_delegate, then wait for it and report the outcome.",
            max_wait_seconds=60,
            poll_interval=0.5,
            on_text=lambda t: print(f"Claude: {t}"),
        )
        threading.Thread(target=worker, args=(store, notifier), daemon=True).start()
        result = loop.run("Get PR 142 reviewed and tell me the outcome.")
        print(f"\n{result.requests} requests; stop_reason={result.stop_reason}")


if __name__ == "__main__":
    main()
