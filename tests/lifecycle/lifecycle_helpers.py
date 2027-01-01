"""One repository on disk: a config, a SQLite store, a sidecar and a bound ledger, all synthetic. No network."""

from __future__ import annotations

import importlib.util
import itertools
import os
import subprocess
import weakref
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from unittest import mock
from uuid import uuid4

import pytest

from ncp.config import load_config
from ncp.lifecycle import Ledger, LifecycleService
from ncp.lifecycle.review import Review
from ncp.lifecycle.setup import set_up
from ncp.principals import hash_token
from ncp.stores.factory import create_store

REV_1, REV_2, REV_3 = "a1" * 20, "b2" * 20, "c3" * 20
HARNESSES = ("harness-a", "harness-b")
STATEMENT = "Round money half to even, once, on the invoice total."
TEST_FILE = "tests/test_rounding.py"
TEST = {"kind": "test", "ref": f"{TEST_FILE}::test_half_even"}


DSN, REDIS_URL = os.getenv("NCP_PGVECTOR_DSN"), os.getenv("NCP_REDIS_URL")
live = pytest.mark.skipif(
    os.getenv("NCP_RUN_PGVECTOR_INTEGRATION") != "1" or not DSN or not REDIS_URL
    or importlib.util.find_spec("psycopg") is None or importlib.util.find_spec("redis") is None,
    reason="set NCP_RUN_PGVECTOR_INTEGRATION=1, NCP_PGVECTOR_DSN and NCP_REDIS_URL to run live pgvector tests")


@contextmanager
def pgvector() -> Iterator[Callable[[], str]]:
    """Each call is the configuration of a new, empty pgvector store. All of them are dropped at the end.

    So are the connections of every store that was opened meanwhile, also by the command line. They would stay until
    the garbage collector runs, and with several workers the server has none left for the next test.
    """
    import psycopg
    import redis

    from ncp.stores.pgvector import PgvectorStore

    schemas: list[str] = []
    opened: weakref.WeakSet[PgvectorStore] = weakref.WeakSet()
    init = PgvectorStore.__init__

    def remembered(self: PgvectorStore, *args: Any, **kwargs: Any) -> None:
        init(self, *args, **kwargs)
        opened.add(self)

    def configuration() -> str:
        schemas.append(f"ncp_life_{uuid4().hex[:8]}")
        return (f'[store]\ntype = "pgvector"\n[pgvector]\ndsn = "{DSN}"\nschema = "{schemas[-1]}"\n'
                f'table_prefix = "t_"\n[redis]\nurl = "{REDIS_URL}"\nstream = "ncp:{schemas[-1]}"\n')

    try:
        with mock.patch.object(PgvectorStore, "__init__", remembered):
            yield configuration
    finally:
        for store in list(opened):
            store.close()
        client = redis.Redis.from_url(str(REDIS_URL))
        with psycopg.connect(str(DSN), autocommit=True) as connection:
            for schema in schemas:
                connection.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
                for key in client.scan_iter(f"*{schema}*"):
                    client.delete(key)
        client.close()


class Repository:
    """``ok`` and ``code`` send an event as ``principal`` over the wire format."""

    def __init__(self, root: Path, *, repository_id: str = "payments", extra: str = "", bind: bool = True,
                 principals: dict[str, str] | None = None) -> None:
        self.root = root
        self.repository_id = repository_id
        (root / ".ncp").mkdir(parents=True, exist_ok=True)
        people = {name: "" for name in HARNESSES} | {"rita": 'capabilities = ["verify"]'} | (principals or {})
        (root / ".ncp" / "config.toml").write_text(
            f'[embedding]\nenabled = false\n[lifecycle]\nenabled = true\nrepository_id = "{repository_id}"\nprincipal = "harness-a"\n{extra}\n'
            + "".join(f'[principals.{name}]\nagent_id = "{name}"\ntoken_sha256 = "{hash_token(name)}"\n{more}\n'
                      for name, more in people.items()))
        self.config = load_config(cwd=root)
        self.store: Any = create_store(self.config)
        self.ledger = Ledger(root / self.config.lifecycle.ledger)
        if bind:
            set_up(self.config, self.store, reviewer="rita")
        self.ids = itertools.count(1)
        self.service = self.open()

    def open(self, **kwargs: Any) -> LifecycleService:
        """Another process, as far as memory is concerned."""
        return LifecycleService(self.config, create_store(self.config), **kwargs)

    def restart(self) -> None:
        self.store = create_store(self.config)
        self.service = self.open()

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
        return self.ok("on_task_start", start(
            task_id, revision=revision, modify_input=modify_input, repository_id=self.repository_id), **kwargs)

    # -- whole steps -----------------------------------------------------

    def context(self, task_id: str = "PAY-204", *, revision: str = REV_1, principal: str = "harness-b",
                **changes: Any) -> dict[str, Any]:
        """The receipt a new task gets for its first turn."""
        handle = self.start(task_id, revision=revision, principal=principal)["task_handle"]
        return self.ok("before_model_call", before(handle, **changes), principal=principal)

    def complete(self, task_id: str, *findings: dict[str, Any], revision: str = REV_1,
                 principal: str = "harness-a", outcome: str = "success") -> list[dict[str, Any]]:
        handle = self.start(task_id, revision=revision, principal=principal)["task_handle"]
        return self.ok("on_task_complete", {"task_handle": handle, "outcome": outcome, "findings": list(findings)},
                       principal=principal)["findings"]

    def review(self, principal: str = "rita") -> Review:
        return self.service.review(principal)

    def publish(self, statement: str = STATEMENT, *, revision: str = REV_1, **changes: Any) -> str:
        given = {"evidence": [TEST], "paths": ["billing/rounding.py"], "symbols": ["round_total"], "attest": True,
                 **changes}
        return self.review().publish(statement, revision=revision, **given)["item_id"]

    def change(self, old: str, new: str, paths: list[str] | None, **kwargs: Any) -> dict[str, Any]:
        return self.ok("on_repository_change", {
            "repository_id": self.repository_id, "old_revision": old, "new_revision": new, "affected_paths": paths},
            **{"principal": "rita", **kwargs})


class Checkout:
    """A git repository with nobody's settings in it."""

    def __init__(self, root: Path) -> None:
        self.root = root
        root.mkdir(parents=True, exist_ok=True)
        self.git("init", "-q", "-b", "main")

    def git(self, *arguments: str) -> str:
        kept = {name: value for name, value in os.environ.items() if not name.startswith("GIT_")}
        return subprocess.run(
            ["git", "-C", str(self.root), "-c", "user.name=t", "-c", "user.email=t@example.invalid",
             "-c", "commit.gpgsign=false", *arguments], check=True, capture_output=True, text=True, timeout=30,
            env={**kept, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull}).stdout.strip()

    def commit(self, **files: str | None) -> str:
        """Commit ``{path with __ for / and _py for .py: text}`` or, for None, a deletion."""
        for name, text in files.items():
            path = self.root / name.replace("__", "/").replace("_py", ".py")
            path.parent.mkdir(parents=True, exist_ok=True)
            if text is None:
                path.unlink()
            else:
                path.write_text(text)
            self.git("add", "-A", str(path))
        self.git("commit", "-q", "--allow-empty", "-m", "change")
        return self.git("rev-parse", "HEAD")


def start(task_id: str = "PAY-101", **changes: Any) -> dict[str, Any]:
    modify_input = changes.pop("modify_input", True)
    return {"repository_id": "payments", "revision": REV_1, "task_id": task_id,
            "host": {"name": "test", "capabilities": {"modify_input": modify_input, "report_delivery": True}},
            **changes}


def before(handle: str, **changes: Any) -> dict[str, Any]:
    return {"task_handle": handle, "turn_id": "t-1", "attempt_id": "a-1", "text": "Fix rounding of the invoice total",
            "max_tokens": 500, **changes}


def after(handle: str, receipt_id: str, **changes: Any) -> dict[str, Any]:
    return {"task_handle": handle, "receipt_id": receipt_id, "attempt_id": "a-1", "dispatch": "sent",
            "outcome": "success", "delivered_ids": [], **changes}


def finding(text: str = STATEMENT, *, key: str = "rounding", revision: str = REV_1, **changes: Any) -> dict[str, Any]:
    return {"key": key, "text": text, "evidence": [{**TEST, "revision": revision}], "paths": ["billing/rounding.py"],
            "symbols": ["round_total"], **changes}


