"""What a pgvector store does to its schema when it is opened. No connection here: both stores drive this.

A schema that has everything costs one query on the catalog, and no lock. Otherwise the opener takes the
schema lock, looks again, and creates what is missing. Everything about tables that are not there yet goes
into one transaction: nobody can be using them. A table that exists may be in use, so each statement on one
is a transaction of its own. An opener therefore never waits for one table while it keeps others from a
second one, which is how opening a store and writing to it used to end in a deadlock.
"""

from __future__ import annotations

import random
import re
import time
from collections.abc import Generator, Mapping
from dataclasses import dataclass
from functools import lru_cache
from typing import Any

from ncp.stores.base import NCPStoreUnavailableError

# How long one statement waits for a lock. While it waits for a table, writers of that table wait behind it.
LOCK_TIMEOUT_SECONDS = 2.0
# How long an opener goes on after it could not get a lock.
GIVE_UP_AFTER_SECONDS = 60.0
# Somebody else has the lock or has just created the same thing, so it is worth another look: lock_not_available,
# deadlock_detected, unique_violation (in the catalog), duplicate_table, duplicate_column, duplicate_object.
RETRIED = frozenset({"55P03", "40P01", "23505", "42P07", "42701", "42710"})

_NAME_BYTES = 63
_LOCK = re.compile(r"SELECT pg_advisory_xact_lock\(")
_CREATES = (
    ("extension", re.compile(r"CREATE EXTENSION IF NOT EXISTS (?P<name>\w+)$")),
    ("schema", re.compile(r"CREATE SCHEMA IF NOT EXISTS (?P<name>\w+)$")),
    ("relation", re.compile(r"CREATE TABLE IF NOT EXISTS \w+\.(?P<name>\w+)\s*\(")),
    ("relation", re.compile(r"CREATE (?:UNIQUE )?INDEX IF NOT EXISTS (?P<name>\w+)\s+ON \w+\.(?P<table>\w+)\s*(?:\(|USING )")),
    ("column", re.compile(r"ALTER TABLE \w+\.(?P<table>\w+)\s+ADD COLUMN IF NOT EXISTS (?P<name>\w+) [^,]+$")),
)

Step = tuple[Any, ...]  # the arguments of execute()


def folded(name: str) -> str:
    """``name`` as PostgreSQL stores it: we do not quote names, so it lowers their case and cuts them off."""
    return name.lower()[:_NAME_BYTES]


@dataclass(frozen=True, slots=True)
class _Statement:
    sql: str
    creates: str  # as the catalog query names it
    table: str | None  # the table it locks if that exists; None for the extension and the schema


@lru_cache(maxsize=64)
def _statements(template: str, schema: str, prefix: str) -> tuple[str, tuple[_Statement, ...]]:
    lock = ""
    found: list[_Statement] = []
    tables: dict[str, str] = {}
    text = re.sub(r"--[^\n]*", "", template.format(schema=schema, prefix=prefix))
    for sql in filter(None, (part.strip() for part in text.split(";"))):
        if _LOCK.match(sql):
            lock = sql
            continue
        for kind, pattern in _CREATES:
            if match := pattern.match(sql):
                break
        else:
            raise ValueError(f"cannot tell whether this has been done already: {sql[:80]}")
        name = folded(match["name"])
        on = match.groupdict().get("table")
        if kind == "relation" and on is None:  # a table
            on = match["name"]
            if tables.setdefault(name, on) != on:
                raise ValueError(
                    f"table_prefix is too long: {on} and {tables[name]} are the same name to PostgreSQL")
        table = folded(on) if on else None
        found.append(_Statement(sql, f"column {table}.{name}" if kind == "column" else f"{kind} {name}", table))
    return lock, tuple(found)


_PRESENT = """SELECT 'extension ' || extname FROM pg_catalog.pg_extension WHERE extname = ANY(%s)
UNION ALL
SELECT 'schema ' || nspname FROM pg_catalog.pg_namespace WHERE nspname = %s
UNION ALL
SELECT 'relation ' || c.relname FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = %s AND c.relname = ANY(%s)
UNION ALL
SELECT 'column ' || c.relname || '.' || a.attname FROM pg_catalog.pg_attribute a
    JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = %s AND c.relname = ANY(%s) AND a.attnum > 0 AND NOT a.attisdropped
"""


def sqlstate(exc: BaseException | None) -> str | None:
    """The SQLSTATE of ``exc`` or of what caused it."""
    while exc is not None:
        if isinstance(state := getattr(exc, "sqlstate", None), str):
            return state
        exc = exc.__cause__
    return None


def next_step(steps: Generator[Step, Any, None], rows: Any = None) -> Step | None:
    """What a transaction executes next, given the rows that the last step has found. None at its end."""
    try:
        return steps.send(rows)
    except StopIteration:
        return None


class SchemaSetup:
    """One opening. Run :meth:`transaction` until :attr:`done`, each time in a transaction of its own."""

    def __init__(self, template: str, schema: str, prefix: str) -> None:
        self._lock, self._all = _statements(template, schema, prefix)
        self._schema = folded(schema)
        self._locked = False
        self._attempt = 0
        self._last = False
        self._deadline = time.monotonic() + GIVE_UP_AFTER_SECONDS
        self.done = False

    def _present(self) -> Step:
        names: dict[str, list[str]] = {"extension": [], "relation": [], "schema": [], "column": []}
        for statement in self._all:
            kind, name = statement.creates.split(" ", 1)
            names[kind].append(name)
        altered = sorted({name.split(".")[0] for name in names["column"]})
        return _PRESENT, (names["extension"], self._schema, self._schema, names["relation"], self._schema, altered)

    def _missing(self, rows: Any) -> list[_Statement]:
        # A caller's connection may give rows as dicts, and text as bytes if its encoding is SQL_ASCII.
        found = (next(iter(row.values() if isinstance(row, Mapping) else row), None) for row in rows or ())
        present = {name.decode() if isinstance(name, bytes) else name for name in found}
        return [statement for statement in self._all if statement.creates not in present]

    def transaction(self) -> Generator[Step, Any, None]:
        """What to execute. Send the rows that a statement with parameters has found; the others return none."""
        if self._locked:
            # A snapshot from before the lock would not show what its last owner has done.
            yield (
                "SET TRANSACTION ISOLATION LEVEL READ COMMITTED; "
                f"SET LOCAL lock_timeout = {int(LOCK_TIMEOUT_SECONDS * 1000)}; {self._lock};",)
        missing = self._missing((yield self._present()))
        if not missing:
            self.done = True
            return
        if not self._locked:
            self._locked = True
            return
        new = {s.table for s in missing if s.creates == f"relation {s.table}"} | {None}
        now = [s for s in missing if s.table in new] or missing[:1]
        yield ("".join(f"{statement.sql};\n" for statement in now),)
        self._last = len(now) == len(missing)

    def committed(self) -> None:
        """The transaction is through."""
        self.done = self.done or self._last

    def pause(self, exc: BaseException) -> float:
        """How long to wait before the next attempt. Raises if there should not be one."""
        state = sqlstate(exc)
        if state not in RETRIED:
            raise exc
        self._attempt += 1
        seconds = random.uniform(0.5, 1.0) * min(1.0, 0.05 * 2**self._attempt)
        if time.monotonic() + seconds >= self._deadline:
            raise NCPStoreUnavailableError(
                f"The pgvector schema {self._schema!r} is not up to date and could not be updated within "
                f"{GIVE_UP_AFTER_SECONDS:g} seconds, because another session keeps a lock (SQLSTATE {state}, "
                f"{self._attempt} attempts). What was done so far is kept: open the store again when the other "
                "session has finished."
            ) from exc
        return seconds
