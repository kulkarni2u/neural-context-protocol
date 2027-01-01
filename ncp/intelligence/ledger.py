"""Where the records are kept: one SQLite file beside the store.

It is not part of the store on purpose. ``ncp_record_outcome`` writes to the
``outcomes`` table, which calibration turns into trust; nothing here is ever
read by calibration or ranking, so an experiment cannot move production trust,
and the file can be deleted without losing knowledge.

A record is known by its principal, workspace, project, pipeline, task, run,
kind and ``record_id``. The same record again is a duplicate. Another one under that
name is set aside in ``quarantine``, and the first one keeps counting.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
from collections.abc import Container, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from ncp.intelligence.records import AnyRecord, OutcomeRecord, Record, RecordError, RetrievalRecord

Status = Literal["accepted", "duplicate", "quarantined"]

_LOCK_WAIT_SECONDS = 5.0
# Attempts one reading of a task class looks at.
_HISTORY = 500
_SCHEMA = """
CREATE TABLE IF NOT EXISTS records (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    principal TEXT NOT NULL, workspace_id TEXT NOT NULL, project_id TEXT NOT NULL, pipeline_id TEXT NOT NULL,
    kind TEXT NOT NULL, record_id TEXT NOT NULL, task_id TEXT NOT NULL, run_id TEXT NOT NULL,
    attempt_id TEXT, task_class TEXT, digest TEXT NOT NULL, body TEXT NOT NULL, received_at REAL NOT NULL,
    UNIQUE (principal, workspace_id, project_id, pipeline_id, task_id, run_id, kind, record_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_attempt ON records
    (principal, workspace_id, project_id, pipeline_id, task_id, run_id, attempt_id) WHERE attempt_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS by_class ON records (principal, workspace_id, project_id, task_class, seq)
    WHERE kind = 'outcome';
CREATE TABLE IF NOT EXISTS quarantine (
    principal TEXT NOT NULL, workspace_id TEXT NOT NULL, project_id TEXT NOT NULL, pipeline_id TEXT NOT NULL,
    task_id TEXT NOT NULL, run_id TEXT NOT NULL,
    kind TEXT NOT NULL, record_id TEXT NOT NULL, digest TEXT NOT NULL, body TEXT NOT NULL, received_at REAL NOT NULL,
    UNIQUE (principal, workspace_id, project_id, pipeline_id, task_id, run_id, kind, record_id, digest)
);
"""


@dataclass(frozen=True, slots=True)
class Caller:
    """Who hands in or reads records, and for which project. Comes from the connection, never from a record."""

    principal: str
    workspace_id: str
    project_id: str

    def require(self, record: AnyRecord, pipeline_id: str) -> None:
        if (record.workspace_id, record.project_id, record.pipeline_id) != (
                self.workspace_id, self.project_id, pipeline_id):
            raise RecordError("scope_conflict")


class Ledger:
    """See the module docstring. Every call opens the file anew, so several processes can share it."""

    def __init__(self, path: Path, *, max_records: int = 100_000) -> None:
        self.path = path
        self.max_records = max_records

    # -- writing ---------------------------------------------------------

    def add(self, record: Record, caller: Caller) -> Status:
        """Keep a record once. :class:`RecordError` if an outcome does not fit what was retrieved."""
        body = json.dumps(record.model_dump(mode="json"), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        name = (caller.principal, record.workspace_id, record.project_id, record.pipeline_id, record.task_id,
                record.run_id)
        outcome = record if isinstance(record, OutcomeRecord) else None
        with self._transaction() as connection:
            known = connection.execute(
                f"SELECT digest FROM records WHERE {_NAME} AND kind = ? AND record_id = ?",
                (*name, record.kind, record.record_id)).fetchone()
            same = known is not None and known["digest"] == record.digest()
            if known is None and outcome is not None:
                known = connection.execute(
                    f"SELECT body FROM records WHERE {_NAME} AND attempt_id = ?",
                    (*name, outcome.payload.attempt_id)).fetchone()
                same = known is not None and _read(known["body"]).payload == outcome.payload
            if known is not None:
                if same:
                    return "duplicate"
                connection.execute(
                    "INSERT OR IGNORE INTO quarantine VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (*name, record.kind, record.record_id, record.digest(), body, time.time()))
                self._trim(connection, "quarantine", "rowid")
                return "quarantined"
            if outcome is not None:
                _require_match(outcome, self._retrievals(connection, name, outcome))
            connection.execute(
                "INSERT INTO records (principal, workspace_id, project_id, pipeline_id, task_id, run_id, kind, record_id,"
                " attempt_id, task_class, digest, body, received_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (*name, record.kind, record.record_id,
                 None if outcome is None else outcome.payload.attempt_id, record.payload.task_class, record.digest(),
                 body, time.time()))
            self._trim(connection, "records", "seq")
            return "accepted"

    def _trim(self, connection: sqlite3.Connection, table: str, key: str) -> None:
        connection.execute(
            f"DELETE FROM {table} WHERE {key} <= (SELECT MAX({key}) FROM {table}) - ?", (self.max_records,))

    @staticmethod
    def _retrievals(connection: sqlite3.Connection, name: Sequence[str], outcome: OutcomeRecord) -> list[RetrievalRecord]:
        """The retrievals an outcome names, in the order it names them. Only those of the same caller, task and run."""
        found: list[RetrievalRecord] = []
        for record_id in outcome.payload.retrieval_ids:
            row = connection.execute(
                f"SELECT body FROM records WHERE {_NAME} AND kind = 'retrieval' AND record_id = ?",
                (*name, record_id)).fetchone()
            if row is None:
                raise RecordError("unknown_retrieval")
            found.append(_read(row["body"]))  # type: ignore[arg-type]
        return found

    # -- reading ---------------------------------------------------------

    def records(self, *, caller: Caller | None = None, pipeline_id: str | None = None) -> list[Record]:
        """All of them, oldest first; with ``caller`` only what that caller handed in or was given."""
        wanted = {"pipeline_id": pipeline_id, **({} if caller is None else {
            "principal": caller.principal, "workspace_id": caller.workspace_id, "project_id": caller.project_id})}
        clauses = [f"{column} = ?" for column, value in wanted.items() if value is not None]
        with self._reading() as connection:
            return [] if connection is None else [_read(row["body"]) for row in connection.execute(
                f"SELECT body FROM records WHERE {' AND '.join(clauses) or '1'} ORDER BY seq",
                [value for value in wanted.values() if value is not None])]

    def quarantined(self) -> int:
        with self._reading() as connection:
            return 0 if connection is None else int(
                connection.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0])

    def optional_tokens_needed(self, caller: Caller, task_class: str) -> list[int]:
        """For each successful attempt: how many tokens the largest of its contexts had to have for optional material.

        Newest first. The items are in the order of their rank, and a budget is
        filled in that order: to have the last one that was used, it must have
        room for all before it. Whispers and the agent's own lists have no item
        and nobody says whether they were used, so they count as needed.

        Left out are attempts of an experiment, those of which nobody knows
        what was used, and those with a context that does not show the need:
        partly in the session already, or not of the fixed budget. What a
        smaller budget left out could not be used, so its own choices would
        shrink the next ones.
        """
        with self._reading() as connection:
            if connection is None:
                return []
            rows = connection.execute(
                "SELECT body, pipeline_id FROM records WHERE principal = ? AND workspace_id = ? AND project_id = ?"
                " AND task_class = ? AND kind = 'outcome' ORDER BY seq DESC LIMIT ?",
                (caller.principal, caller.workspace_id, caller.project_id, task_class, _HISTORY)).fetchall()
            needs: list[int] = []
            for row in rows:
                outcome = _read(row["body"])
                assert isinstance(outcome, OutcomeRecord)
                told = outcome.payload
                if told.result != "success" or told.used_ids is None or told.evaluation is not None:
                    continue
                name = (caller.principal, caller.workspace_id, caller.project_id, row["pipeline_id"],
                        outcome.task_id, outcome.run_id)
                try:
                    retrievals = self._retrievals(connection, name, outcome)
                except RecordError:
                    continue  # Dropped by age meanwhile.
                needed = {*told.used_ids, *(told.verified_ids or ())}
                if retrievals and all(
                        r.payload.variant == "fixed" and not any(i.seen for i in r.payload.items) for r in retrievals):
                    needs.append(max(_room(r, needed) for r in retrievals))
            return needs

    # -- the file --------------------------------------------------------

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # Ids can say something about a project, so the file is the owner's alone.
        os.close(os.open(self.path, os.O_CREAT | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0), 0o600))
        connection = sqlite3.connect(self.path, isolation_level=None, timeout=_LOCK_WAIT_SECONDS)
        try:
            connection.row_factory = sqlite3.Row
            if connection.execute("SELECT 1 FROM sqlite_master WHERE name = 'quarantine'").fetchone() is None:
                connection.executescript(_SCHEMA)
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            connection.execute("COMMIT")
        finally:
            connection.close()

    @contextmanager
    def _reading(self) -> Iterator[sqlite3.Connection | None]:
        """None if nothing was ever recorded: reading creates no file."""
        if not self.path.exists():
            yield None
            return
        connection = sqlite3.connect(f"{self.path.resolve().as_uri()}?mode=ro", uri=True, timeout=_LOCK_WAIT_SECONDS)
        try:
            connection.row_factory = sqlite3.Row
            ready = connection.execute("SELECT 1 FROM sqlite_master WHERE name = 'quarantine'").fetchone()
            yield connection if ready else None
        finally:
            connection.close()


_NAME = "principal = ? AND workspace_id = ? AND project_id = ? AND pipeline_id = ? AND task_id = ? AND run_id = ?"


def _read(body: str) -> Record:
    kinds: dict[str, type[RetrievalRecord] | type[OutcomeRecord]] = {
        "retrieval": RetrievalRecord, "outcome": OutcomeRecord}
    return kinds[json.loads(body)["kind"]].model_validate_json(body)


def _room(retrieval: RetrievalRecord, needed: Container[str]) -> int:
    told = retrieval.payload
    before = room = 0
    for item in told.items:
        if not item.required:
            before += item.estimated_tokens
            room = before if item.item_id in needed else room
    if told.context_tokens is None or told.fixed_tokens is None:
        return room
    return room + max(0, told.context_tokens - told.fixed_tokens - sum(i.estimated_tokens for i in told.items))


def _require_match(outcome: OutcomeRecord, retrievals: Sequence[RetrievalRecord]) -> None:
    """An outcome is about what the attempt was given: nothing else can have been used, in no other experiment arm."""
    told = outcome.payload
    given = {item.item_id for r in retrievals for item in r.payload.items}
    if not {*(told.used_ids or ()), *(told.verified_ids or ())} <= given:
        raise RecordError("items_not_retrieved")
    for r in retrievals:
        if r.payload.variant not in (None, told.variant) or r.payload.task_class not in (None, told.task_class):
            raise RecordError("retrieval_mismatch")
