"""One repository on disk: a config, a SQLite store and a bound ledger, all synthetic."""

from __future__ import annotations

import itertools
from pathlib import Path
from typing import Any

from ncp.config import load_config
from ncp.lifecycle import Ledger, LifecycleService, bind_repository
from ncp.stores.sqlite import SQLiteStore

REV_1, REV_2, REV_3 = "a1" * 20, "b2" * 20, "c3" * 20


class Repository:
    """``call`` sends an event as ``principal`` and returns the response of the wire."""

    def __init__(self, root: Path, *, repository_id: str = "payments", extra: str = "", bind: bool = True) -> None:
        self.root = root
        (root / ".ncp").mkdir(parents=True, exist_ok=True)
        (root / ".ncp" / "config.toml").write_text(
            f'[lifecycle]\nenabled = true\nrepository_id = "{repository_id}"\nprincipal = "harness-a"\n{extra}')
        self.config = load_config(cwd=root)
        self.store = SQLiteStore(self.config.store_path)
        self.ledger = Ledger(root / self.config.lifecycle.ledger, create=bind)
        if bind:
            bind_repository(self.ledger, self.config, self.store, by="operator")
        self.ids = itertools.count(1)
        self.service = self.open()

    def open(self, **kwargs: Any) -> LifecycleService:
        """Another process, as far as memory is concerned."""
        return LifecycleService(self.config, self.store, **kwargs)

    def send(self, event: str, payload: dict[str, Any], *, request_id: str | None = None,
             principal: str | None = None, version: str = "1.0") -> dict[str, Any]:
        return self.service.handle({
            "version": version, "event": event, "request_id": request_id or f"r-{next(self.ids)}",
            "payload": payload}, principal=principal)

    def ok(self, event: str, payload: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        response = self.send(event, payload, **kwargs)
        assert response["status"] == "ok", response
        return response["result"]

    def code(self, event: str, payload: dict[str, Any], **kwargs: Any) -> str:
        response = self.send(event, payload, **kwargs)
        assert response["status"] == "error", response
        return response["error"]["code"]

    def start(self, task_id: str = "PAY-101", *, revision: str = REV_1, modify_input: bool = True,
              **kwargs: Any) -> dict[str, Any]:
        return self.ok("on_task_start", start(task_id, revision=revision, modify_input=modify_input), **kwargs)


def start(task_id: str = "PAY-101", **changes: Any) -> dict[str, Any]:
    modify_input = changes.pop("modify_input", True)
    return {"repository_id": "payments", "revision": REV_1, "task_id": task_id,
            "host": {"name": "test", "capabilities": {"modify_input": modify_input, "report_delivery": True}},
            **changes}


def before(handle: str, **changes: Any) -> dict[str, Any]:
    return {"task_handle": handle, "turn_id": "t-1", "attempt_id": "a-1", "text": "Fix rounding", "max_tokens": 500,
            **changes}


def after(handle: str, receipt_id: str, **changes: Any) -> dict[str, Any]:
    return {"task_handle": handle, "receipt_id": receipt_id, "attempt_id": "a-1", "dispatch": "sent",
            "outcome": "success", "delivered_ids": [], **changes}
