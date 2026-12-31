"""A harness that lets NCP make the call to the model, with ``task.run``. Reads the same job as ``python_harness.py``.

Here the context has NCP's agent block as well, and NCP records the turn.
"""

from __future__ import annotations

import json
import sys

import ncp
from ncp.adapters.base import BaseAdapter
from ncp.config import load_config
from ncp.lifecycle import LifecycleError, RepositoryMemory
from ncp.stores.factory import create_store
from provider import Cancelled, FakeProvider


class Adapter(BaseAdapter):
    """The provider as NCP wants it: the context is the system message."""

    def __init__(self, provider: FakeProvider) -> None:
        self.provider = provider

    def call(self, ncp_context: str, user_turn: str) -> str:
        return self.provider.send(
            [{"role": "system", "content": ncp_context}, {"role": "user", "content": user_turn}], tools=[])


def work(job: dict) -> dict:
    out: dict = {"receipt": None, "delivered_ids": None, "reported": None, "completed": None, "error": None}
    provider = FakeProvider(job.get("ending", "ok"))
    # The limit is for the whole context here, so there has to be room for the agent block.
    call = {"turn": job["text"], "adapter": Adapter(provider), "max_tokens": job["max_tokens"] + 60, "agent": ncp.agent(
        id=job["principal"], role="coder", task=job["task_id"], slot="change", intent="work")}
    try:
        memory = RepositoryMemory.open(job["project"], principal=job["principal"])
    except LifecycleError as refused:
        if refused.code != "lifecycle_disabled":
            raise
        config = load_config(cwd=job["project"])
        ncp.run(**call, config=config, store=create_store(config))  # as before there was a lifecycle
        return {**out, "sent": provider.sent, "error": refused.code}
    task = memory.task(repo=job["repository"], revision=job["revision"], task_id=job["task_id"])
    try:
        with task:
            try:
                response = task.run(**call, paths=job.get("paths", []))
            except TimeoutError:
                if not job.get("retry"):
                    raise
                response = task.run(**call, paths=job.get("paths", []))
            out["receipt"] = response.receipt
            out["delivered_ids"] = [item["item_id"] for item in response.receipt["items"]
                                    if item["entry"] in json.loads(provider.sent[-1])["messages"][0]["content"]]
            for finding in job.get("findings", []):
                task.record(**finding)
    except (LifecycleError, TimeoutError, RuntimeError, Cancelled) as exc:
        out["error"] = getattr(exc, "code", type(exc).__name__)
    return {**out, "sent": provider.sent, "completed": task.result}


if __name__ == "__main__":
    print(json.dumps(work(json.load(sys.stdin))))
