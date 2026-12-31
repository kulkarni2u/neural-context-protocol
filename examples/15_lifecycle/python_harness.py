"""A small harness in Python. Memory is the lines marked with (memory); the rest is any harness.

Reads one piece of work as JSON on stdin and prints what it sent and what it
was given. The same as ``node_harness.mjs``.
"""

from __future__ import annotations

import json
import sys

from ncp.lifecycle import LifecycleError, MessagesAdapter, RepositoryMemory
from ncp.lifecycle.sdk import TaskSession
from provider import Cancelled, FakeProvider


def work(memory: RepositoryMemory, job: dict) -> dict:
    adapter = MessagesAdapter()
    provider = FakeProvider(job.get("ending", "ok"))
    messages = [{"role": "system", "content": "You change code."}, {"role": "user", "content": job["text"]}]
    out: dict = {"receipt": None, "sent": [], "delivered_ids": None, "reported": None, "completed": None, "error": None}
    about = {"text": job["text"], "paths": job.get("paths", []), "max_tokens": job["max_tokens"], "turn_id": "turn-1"}

    def attempt(task: TaskSession) -> None:
        with task.turn(**about) as turn:  # (memory)
            out["receipt"] = turn.receipt
            request = adapter.attach_as_data(messages, turn.context)  # (memory)
            answer = provider.send(request, tools=[])
            out["delivered_ids"] = adapter.sent_ids(provider.sent[-1])
            out["reported"] = turn.finish(answer, delivered_ids=out["delivered_ids"])  # (memory)

    task = memory.task(repo=job["repository"], revision=job["revision"], task_id=job["task_id"])  # (memory)
    try:
        with task:  # goes on without memory if it is out and nothing is mandatory
            try:
                attempt(task)
            except TimeoutError:
                if not job.get("retry"):
                    raise
                attempt(task)
            for finding in job.get("findings", []):
                task.record(**finding)  # (memory)
    except (LifecycleError, TimeoutError, RuntimeError, Cancelled) as exc:
        out["error"] = getattr(exc, "code", type(exc).__name__)
    return {**out, "sent": provider.sent, "completed": task.result}


def without_memory(job: dict) -> dict:
    """What the harness did before there was memory."""
    provider = FakeProvider(job.get("ending", "ok"))
    out = {"receipt": None, "delivered_ids": None, "reported": None, "completed": None, "error": "lifecycle_disabled"}
    provider.send([{"role": "system", "content": "You change code."}, {"role": "user", "content": job["text"]}], tools=[])
    return {**out, "sent": provider.sent}


if __name__ == "__main__":
    given = json.load(sys.stdin)
    try:
        memory = RepositoryMemory.open(given["project"], principal=given.get("principal"))
    except LifecycleError as refused:
        if refused.code != "lifecycle_disabled":
            raise
        print(json.dumps(without_memory(given)))
    else:
        print(json.dumps(work(memory, given)))
