"""What the lifecycle remembers besides the store: bindings, tasks, receipts, and which request was answered how.

One SQLite file, for its owner only. It has ids, digests, paths, symbols and
counts, and the significant words of published facts, but no text of a task, an
answer or a finding: those are in the NCP store, behind its access rules. The store does not know this file, so it can be switched off or deleted
without losing memory.

Migrations are numbered and never edited after a release; add a new one. A file
that a newer package wrote is refused.
"""

from __future__ import annotations

import json
import os
import secrets
import sqlite3
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ncp.consistency.state import digest, dumps
from ncp.lifecycle import records
from ncp.lifecycle.errors import LifecycleError

APPLICATION_ID = 0x4E43504C  # "NCPL"

_V1 = (
    """CREATE TABLE repository (
        one INTEGER PRIMARY KEY CHECK (one = 1), repository_id TEXT NOT NULL, ledger_id TEXT NOT NULL,
        project TEXT NOT NULL, store TEXT NOT NULL, bound_by TEXT NOT NULL, bound_at REAL NOT NULL)""",
    """CREATE TABLE tasks (
        handle TEXT PRIMARY KEY, principal TEXT NOT NULL, task_id TEXT NOT NULL, pipeline_id TEXT NOT NULL,
        revision TEXT NOT NULL, host TEXT NOT NULL, delivery TEXT NOT NULL,
        outcome TEXT, created_at REAL NOT NULL, closed_at REAL)""",
    # response_json is NULL while a request is being worked on: a repeat after a crash does the work again.
    """CREATE TABLE requests (
        repository_id TEXT NOT NULL, principal TEXT NOT NULL, event TEXT NOT NULL, request_id TEXT NOT NULL,
        digest TEXT NOT NULL, response_json TEXT, created_at REAL NOT NULL,
        PRIMARY KEY (repository_id, principal, event, request_id))""",
    """CREATE TABLE receipts (
        receipt_id TEXT PRIMARY KEY, handle TEXT NOT NULL REFERENCES tasks (handle) ON DELETE CASCADE,
        turn_id TEXT NOT NULL, attempt_id TEXT NOT NULL, status TEXT NOT NULL, reason TEXT, revision TEXT NOT NULL,
        budget_tokens INTEGER NOT NULL, context_tokens INTEGER NOT NULL, context_sha256 TEXT NOT NULL,
        withheld_json TEXT NOT NULL, assembly_ms REAL NOT NULL, created_at REAL NOT NULL,
        closed_at REAL, dispatch TEXT, outcome TEXT, delivered_json TEXT, used_json TEXT, verified_json TEXT,
        usage_json TEXT, recorded_turn_id TEXT,
        UNIQUE (handle, turn_id, attempt_id))""",
    """CREATE TABLE receipt_items (
        receipt_id TEXT NOT NULL REFERENCES receipts (receipt_id) ON DELETE CASCADE, position INTEGER NOT NULL,
        item_id TEXT NOT NULL, item_revision TEXT NOT NULL, scope TEXT NOT NULL, required INTEGER NOT NULL,
        reasons_json TEXT NOT NULL, estimated_tokens INTEGER NOT NULL,
        PRIMARY KEY (receipt_id, item_id))""",
    "CREATE INDEX receipts_open ON receipts (handle) WHERE closed_at IS NULL",
)

MIGRATIONS: tuple[tuple[int, tuple[str, ...]], ...] = ((1, _V1), (2, records.SCHEMA))


@dataclass(frozen=True, slots=True)
class Task:
    handle: str
    principal: str
    task_id: str
    pipeline_id: str
    revision: str
    host: str
    delivery: str
    closed: bool
    # Only with verified_findings.
    run_id: str | None = None


@dataclass(frozen=True, slots=True)
class RequestKey:
    """One request of one caller. The same key with another payload is refused."""

    repository_id: str
    principal: str
    event: str
    request_id: str

    @property
    def parts(self) -> tuple[str, str, str, str]:
        return self.repository_id, self.principal, self.event, self.request_id


@dataclass(frozen=True, slots=True)
class StoredReceipt:
    receipt_id: str
    attempt_id: str
    revision: str
    closed: bool
    # item id -> revision of its text, in the order of the context.
    items: Mapping[str, str]


def new_id(prefix: str) -> str:
    return f"{prefix}_{secrets.token_hex(12)}"


class Ledger:
    """Every call opens the file anew, so several processes and threads can share it."""

    def __init__(self, path: Path, *, create: bool = False, lock_wait: float = 5.0,
                 migrations: Sequence[tuple[int, Sequence[str]]] = MIGRATIONS, look_only: bool = False,
                 findings: bool = False) -> None:
        """Only the set-up creates the file. If it went missing later, an empty one would forget what was revoked.

        ``look_only`` is for a preview: an older file is not brought up to date.
        ``findings``: with the tables for the findings of other tasks.
        """
        self.path = path
        self._lock_wait = lock_wait
        self._migrations = tuple(migrations)
        self._findings = findings
        self._checked = look_only
        if create:
            path.parent.mkdir(parents=True, exist_ok=True)
            os.close(os.open(path, os.O_CREAT | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0), 0o600))
            self._migrate()

    @property
    def latest(self) -> int:
        return self._migrations[-1][0]

    # -- the file --------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            f"{self.path.resolve().as_uri()}?mode=rw", uri=True, isolation_level=None, timeout=self._lock_wait)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys=ON")
        return connection

    def _migrate(self) -> None:
        connection = self._connect()
        try:
            connection.execute("BEGIN IMMEDIATE")
            try:
                version = self._version(connection)
                for number, statements in self._migrations:
                    if number > version:
                        for statement in statements:
                            connection.execute(statement)
                        connection.execute(f"PRAGMA user_version={int(number)}")
                for statement in records.FINDING_SCHEMA if self._findings else ():
                    connection.execute(statement)
                connection.execute(f"PRAGMA application_id={APPLICATION_ID}")
                connection.execute("COMMIT")
            except BaseException:
                connection.execute("ROLLBACK")
                raise
        finally:
            connection.close()
        self._checked = True

    def _version(self, connection: sqlite3.Connection) -> int:
        version = int(connection.execute("PRAGMA user_version").fetchone()[0])
        kind = int(connection.execute("PRAGMA application_id").fetchone()[0])
        empty = connection.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is None
        if kind != APPLICATION_ID and not empty:
            raise LifecycleError("memory_unavailable", "the ledger file is something else")
        if version > self.latest:
            raise LifecycleError("memory_unavailable", "the ledger was written by a newer package")
        return version

    @contextmanager
    def _open(self) -> Iterator[sqlite3.Connection]:
        try:
            if not self.path.exists():
                raise LifecycleError("repository_unbound", "there is no lifecycle ledger; run `ncp lifecycle setup`")
            if not self._checked:
                self._migrate()  # an older file is brought up to date by the first process that uses it
            connection = self._connect()
            try:
                yield connection
            finally:
                connection.close()
        except (sqlite3.Error, OSError) as exc:
            raise LifecycleError("memory_unavailable", "the lifecycle ledger cannot be used") from exc

    @contextmanager
    def reading(self) -> Iterator[sqlite3.Connection]:
        with self._open() as connection:
            connection.execute("BEGIN")
            yield connection

    @contextmanager
    def writing(self) -> Iterator[sqlite3.Connection]:
        """One transaction: all of it, or nothing."""
        with self._open() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            connection.execute("COMMIT")

    # -- requests --------------------------------------------------------

    def begin(self, key: RequestKey, payload_digest: str) -> dict[str, Any] | None:
        """Claim a request. What it was answered with, if that is known; ``idempotency_conflict`` for another payload."""
        with self.writing() as connection:
            row = connection.execute(
                "SELECT digest, response_json FROM requests"
                " WHERE repository_id=? AND principal=? AND event=? AND request_id=?", key.parts).fetchone()
            if row is None:
                connection.execute("INSERT INTO requests VALUES (?,?,?,?,?,NULL,?)",
                                   (*key.parts, payload_digest, time.time()))
                return None
            if row["digest"] != payload_digest:
                raise LifecycleError("idempotency_conflict")
            return None if row["response_json"] is None else json.loads(row["response_json"])

    def finish(
        self, key: RequestKey, apply: Callable[[sqlite3.Connection], dict[str, Any]],
    ) -> tuple[dict[str, Any], bool]:
        """Apply an answered request and remember the answer, in one transaction. ``(answer, whether it was known)``."""
        with self.writing() as connection:
            row = connection.execute(
                "SELECT response_json FROM requests WHERE repository_id=? AND principal=? AND event=? AND request_id=?",
                key.parts).fetchone()
            if row is not None and row["response_json"] is not None:
                return json.loads(row["response_json"]), True  # a duplicate that ran at the same time was faster
            response = apply(connection)
            connection.execute(
                "UPDATE requests SET response_json=? WHERE repository_id=? AND principal=? AND event=? AND request_id=?",
                (dumps(response), *key.parts))
            return response, False

    def forget(self, key: RequestKey) -> None:
        """A refused request changed nothing, so it may be corrected and sent again under the same id."""
        with self.writing() as connection:
            connection.execute(
                "DELETE FROM requests WHERE repository_id=? AND principal=? AND event=? AND request_id=?"
                " AND response_json IS NULL", key.parts)

    # -- tasks -----------------------------------------------------------

    @staticmethod
    def add_task(connection: sqlite3.Connection, task: Task) -> None:
        connection.execute(
            "INSERT INTO tasks VALUES (?,?,?,?,?,?,?,NULL,?,NULL)",
            (task.handle, task.principal, task.task_id, task.pipeline_id, task.revision, task.host, task.delivery,
             time.time()))
        if task.run_id is not None:
            connection.execute("INSERT INTO task_runs VALUES (?,?)", (task.handle, task.run_id))

    def task(self, handle: str, principal: str) -> Task:
        with self.reading() as connection:
            row = connection.execute(
                "SELECT * FROM tasks WHERE handle=? AND principal=?", (handle, principal)).fetchone()
            run = connection.execute(
                "SELECT run_id FROM task_runs WHERE handle=?", (handle,)).fetchone() if self._findings else None
        if row is None:
            raise LifecycleError("unknown_task")
        return Task(row["handle"], row["principal"], row["task_id"], row["pipeline_id"], row["revision"], row["host"],
                    row["delivery"], row["closed_at"] is not None, None if run is None else run["run_id"])

    @staticmethod
    def close_task(connection: sqlite3.Connection, handle: str, outcome: str) -> int:
        """Close a task and what is left open of it. How many attempts were never reported."""
        now = time.time()
        closed = connection.execute(
            "UPDATE tasks SET outcome=?, closed_at=? WHERE handle=? AND closed_at IS NULL", (outcome, now, handle))
        if closed.rowcount != 1:
            raise LifecycleError("task_closed")
        return connection.execute(
            "UPDATE receipts SET closed_at=?, dispatch='unknown', outcome='unknown' WHERE handle=? AND closed_at IS NULL",
            (now, handle)).rowcount

    # -- receipts --------------------------------------------------------

    @staticmethod
    def require_new_attempt(connection: sqlite3.Connection, handle: str, turn_id: str, attempt_id: str) -> None:
        if connection.execute("SELECT 1 FROM receipts WHERE handle=? AND turn_id=? AND attempt_id=?",
                              (handle, turn_id, attempt_id)).fetchone() is not None:
            raise LifecycleError("attempt_conflict")

    def add_receipt(self, connection: sqlite3.Connection, *, handle: str, turn_id: str, attempt_id: str,
                    receipt: Mapping[str, Any], assembly_ms: float) -> None:
        self.require_new_attempt(connection, handle, turn_id, attempt_id)
        if connection.execute("SELECT 1 FROM tasks WHERE handle=? AND closed_at IS NULL", (handle,)).fetchone() is None:
            raise LifecycleError("task_closed")
        connection.execute(
            "INSERT INTO receipts (receipt_id, handle, turn_id, attempt_id, status, reason, revision, budget_tokens,"
            " context_tokens, context_sha256, withheld_json, assembly_ms, created_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (receipt["receipt_id"], handle, turn_id, attempt_id, receipt["status"], receipt["reason"],
             receipt["revision"], receipt["budget_tokens"], receipt["context_tokens"], digest(receipt["context"]),
             dumps(receipt["withheld"]), assembly_ms, time.time()))
        connection.executemany(
            "INSERT INTO receipt_items VALUES (?,?,?,?,?,?,?,?)",
            [(receipt["receipt_id"], position, item["item_id"], item["item_revision"], item["scope"],
              int(item["required"]), dumps(item["reasons"]), item["estimated_tokens"])
             for position, item in enumerate(receipt["items"])])

    def receipt(self, receipt_id: str, handle: str) -> StoredReceipt:
        with self.reading() as connection:
            row = connection.execute(
                "SELECT * FROM receipts WHERE receipt_id=? AND handle=?", (receipt_id, handle)).fetchone()
            if row is None:
                raise LifecycleError("unknown_receipt")
            items = connection.execute(
                "SELECT item_id, item_revision FROM receipt_items WHERE receipt_id=? ORDER BY position",
                (receipt_id,)).fetchall()
        return StoredReceipt(row["receipt_id"], row["attempt_id"], row["revision"], row["closed_at"] is not None,
                             {item["item_id"]: item["item_revision"] for item in items})

    @staticmethod
    def received(connection: sqlite3.Connection, handle: str) -> set[str]:
        """Every item this task was given in some receipt."""
        return {row[0] for row in connection.execute(
            "SELECT DISTINCT item_id FROM receipt_items JOIN receipts USING (receipt_id) WHERE handle=?", (handle,))}

    @staticmethod
    def close_receipt(
        connection: sqlite3.Connection, receipt_id: str, *, dispatch: str, outcome: str,
        delivered: Sequence[str] | None, used: Sequence[str] | None, verified: Sequence[str] | None,
        usage: Mapping[str, Any], turn_id: str | None,
    ) -> None:
        def ids(value: Sequence[str] | None) -> str | None:
            return None if value is None else dumps(list(value))  # NULL and [] are different answers

        closed = connection.execute(
            "UPDATE receipts SET closed_at=?, dispatch=?, outcome=?, delivered_json=?, used_json=?, verified_json=?,"
            " usage_json=?, recorded_turn_id=? WHERE receipt_id=? AND closed_at IS NULL",
            (time.time(), dispatch, outcome, ids(delivered), ids(used), ids(verified), dumps(dict(usage)), turn_id,
             receipt_id))
        if closed.rowcount != 1:
            raise LifecycleError("receipt_closed")

    # -- housekeeping ----------------------------------------------------

    @staticmethod
    def trim(connection: sqlite3.Connection, retention_days: int) -> None:
        """Drop closed tasks with their receipts, and answered requests, that are older than this."""
        oldest = time.time() - retention_days * 86400.0
        connection.execute("DELETE FROM tasks WHERE closed_at IS NOT NULL AND closed_at < ?", (oldest,))
        connection.execute("DELETE FROM requests WHERE created_at < ?", (oldest,))

    def counts(self) -> dict[str, Any]:
        """For diagnostics: how many of what. No id and no text."""
        with self.reading() as connection:
            def by(sql: str) -> dict[str, int]:
                return {str(row[0]): int(row[1]) for row in connection.execute(sql)}

            latencies = sorted(row[0] for row in connection.execute(
                "SELECT assembly_ms FROM receipts ORDER BY created_at DESC LIMIT 1000"))
            return {
                **records.item_counts(connection),
                "schema_version": self._version(connection),
                "tasks": by("SELECT CASE WHEN closed_at IS NULL THEN 'open' ELSE 'closed' END, COUNT(*) FROM tasks"
                            " GROUP BY 1"),
                "receipts": by("SELECT status, COUNT(*) FROM receipts GROUP BY 1"),
                "attempts": by("SELECT COALESCE(outcome, 'open'), COUNT(*) FROM receipts GROUP BY 1"),
                "delivery_unknown": int(connection.execute(
                    "SELECT COUNT(*) FROM receipts WHERE closed_at IS NOT NULL AND delivered_json IS NULL"
                ).fetchone()[0]),
                "assembly_ms_p95": round(latencies[max(0, -(-len(latencies) * 95 // 100) - 1)], 2)
                if latencies else None,
                **({"verifications": by("SELECT decision, COUNT(*) FROM verifications GROUP BY 1")}
                   if self._findings else {}),
            }
