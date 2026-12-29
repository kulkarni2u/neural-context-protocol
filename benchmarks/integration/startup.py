"""Open pgvector stores while another connection writes: what fails, waits, is lost or stays open.

    export NCP_PGVECTOR_DSN=postgresql://... NCP_REDIS_URL=redis://...
    python -m benchmarks.integration.startup --output startup.json
    PYTHONPATH=/tmp/ncp-main python benchmarks/integration/startup.py --output before.json

Only on a server that nothing else uses: it creates and drops schemas named
``ncp_open_*``. In each round of a scenario all openers start together, half of them
sync and half async. The writer never repeats a write, so an error is a lost one.

``current``    the schema is up to date, which is what nearly every start finds
``first``      there is no schema yet
``upgrade``    a table, a column and two indexes are missing, and the tables are in use
``interrupted`` as ``upgrade``, and the first opener is terminated by the server in the middle
``exhausted``  as ``upgrade``, and a session keeps a lock on a table for 90 seconds: every opener has to give up
               before that
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg

import ncp
from ncp.stores.pgvector import PgvectorStore
from ncp.stores.pgvector_async import AsyncPgvectorStore
from ncp.types import SubconsciousChunk

DSN = os.environ.get("NCP_PGVECTOR_DSN", "")
REDIS_URL = os.environ.get("NCP_REDIS_URL")
OPENERS = 4
SCENARIOS = {"current": 100, "first": 25, "upgrade": 25, "interrupted": 10, "exhausted": 1}


def _dsn(role: str) -> str:
    return psycopg.conninfo.make_conninfo(DSN, application_name=f"ncp_open_{role}")


def _state(exc: BaseException | None) -> str:
    """The SQLSTATE somewhere in the causes of ``exc``, or what it is."""
    name = type(exc).__name__
    while exc is not None:
        if getattr(exc, "sqlstate", None):
            return str(exc.sqlstate)  # type: ignore[attr-defined]
        exc = exc.__cause__
    return name


class Writer(threading.Thread):
    """Writes chunks that rest on each other, each of them once, until it is stopped."""

    def __init__(self, store: PgvectorStore) -> None:
        super().__init__(daemon=True)
        self.store, self.acked, self.errors = store, [], Counter()  # type: ignore[var-annotated]
        self.slowest, self._halt = 0.0, threading.Event()

    def run(self) -> None:
        last = None
        while not self._halt.is_set():
            chunk_id = f"w_{uuid4().hex}"
            started = time.perf_counter()
            try:
                self.store.write(SubconsciousChunk(
                    chunk_id=chunk_id, layer="semantic", content=f"fact {chunk_id}", src="tool_result",
                    written_by="writer", pipeline_id="p", base_trust=0.8, caused_by=last), allow_duplicate=True)
                self.acked.append(chunk_id)
                last = chunk_id
            except Exception as exc:
                self.errors[_state(exc)] += 1
            self.slowest = max(self.slowest, time.perf_counter() - started)

    def stop(self) -> None:
        self._halt.set()
        self.join(120)


class Waits(threading.Thread):
    """Looks every few milliseconds who waits for a lock."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.seen: Counter[str] = Counter()
        self.looks, self.longest, self._halt = 0, 0.0, threading.Event()

    def run(self) -> None:
        with psycopg.connect(_dsn("watch"), autocommit=True) as connection:
            while not self._halt.wait(0.003):
                self.looks += 1
                for name, event, waited in connection.execute(
                    "SELECT application_name, wait_event, extract(epoch FROM clock_timestamp() - query_start)"
                    " FROM pg_stat_activity WHERE wait_event_type='Lock' AND application_name LIKE 'ncp_open_%'"
                    " AND datname=current_database()"):
                    self.seen[f"{name.removeprefix('ncp_open_')}:{event}"] += 1
                    self.longest = max(self.longest, float(waited))

    def stop(self) -> None:
        self._halt.set()
        self.join(10)


def _open(schema: str, number: int, start: threading.Barrier) -> dict[str, Any]:
    options: dict[str, Any] = {"schema": schema, "table_prefix": "t_", "redis_url": REDIS_URL,
                               "min_pool_connections": 1, "max_pool_connections": 2}
    begun, found = 0.0, "ok"
    message = ""
    try:
        if number % 2:
            async def main() -> None:
                nonlocal begun
                store = AsyncPgvectorStore(_dsn("opener"), **options)
                await asyncio.to_thread(start.wait, 60)
                begun = time.perf_counter()
                await store.open()
                await store.close()

            asyncio.run(main())
        else:
            start.wait(60)
            begun = time.perf_counter()
            PgvectorStore(_dsn("opener"), **options).close()
    except Exception as exc:
        found, message = _state(exc), f"{type(exc).__name__}: {str(exc).replace(_dsn('opener'), '...')[-300:]}"
    return {"state": found, "message": message, "ms": (time.perf_counter() - begun) * 1000}


def _one(connection: Any, sql: str) -> Any:
    return connection.execute(sql).fetchone()[0]


def _left_open(connection: Any) -> int:
    for _ in range(100):
        left = int(_one(connection, "SELECT count(*) FROM pg_stat_activity WHERE application_name='ncp_open_opener'"
                                     " AND datname=current_database()"))
        if not left:
            return 0
        time.sleep(0.05)
    return left


def _objects(connection: Any, schema: str) -> set[str]:
    return {row[0] for row in connection.execute(
        "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=%s UNION ALL"
        " SELECT table_name || '.' || column_name FROM information_schema.columns WHERE table_schema=%s",
        (schema, schema))}


def _outdate(connection: Any, schema: str) -> None:
    for sql in ("DROP TABLE IF EXISTS {}.t_sidecar_witness", "ALTER TABLE {}.t_whispers DROP COLUMN IF EXISTS task_id",
                "DROP INDEX IF EXISTS {}.t_idx_chunks_caused_by", "DROP INDEX IF EXISTS {}.t_idx_chunks_expiry"):
        while True:  # the writer is at work
            try:
                connection.execute(sql.format(schema))
                break
            except psycopg.errors.DeadlockDetected:
                pass


def _terminate(done: threading.Event) -> None:
    """End the first opener that has got somewhere."""
    with psycopg.connect(_dsn("control"), autocommit=True) as connection:
        while not done.is_set():
            if connection.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='ncp_open_opener'"
                " AND datname=current_database() AND backend_xid IS NOT NULL LIMIT 1").fetchone():
                return


def scenario(name: str, rounds: int) -> dict[str, Any]:
    schema = f"ncp_open_{uuid4().hex[:8]}"
    states: Counter[str] = Counter()
    messages: set[str] = set()
    took: list[float] = []
    incomplete = leaked = lost = acked = 0
    writer_errors: Counter[str] = Counter()
    slowest = 0.0
    with psycopg.connect(_dsn("control"), autocommit=True) as connection:
        waits = Waits()
        waits.start()
        commits = _one(connection, "SELECT xact_commit FROM pg_stat_database WHERE datname=current_database()")
        deadlocks = _one(connection, "SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()")
        try:
            keeper = writer = None
            if name != "first":
                keeper = PgvectorStore(_dsn("writer"), schema=schema, table_prefix="t_", redis_url=REDIS_URL,
                                       max_working_chunks=1_000_000)
                complete = _objects(connection, schema)
                writer = Writer(keeper)
                writer.start()
            for _ in range(rounds):
                if name == "first":
                    connection.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
                elif name != "current":
                    _outdate(connection, schema)
                done = threading.Event()
                holder = None
                if name == "exhausted":
                    assert writer is not None
                    writer.stop()
                    holder = psycopg.connect(_dsn("holder"))
                    holder.execute(f"SELECT count(*) FROM {schema}.t_whispers")
                    release = threading.Timer(90, holder.close)
                    release.start()
                start = threading.Barrier(OPENERS)
                with ThreadPoolExecutor(OPENERS + 1) as pool:
                    if name == "interrupted":
                        pool.submit(_terminate, done)
                    results = list(pool.map(lambda n: _open(schema, n, start), range(OPENERS)))
                    done.set()
                if holder is not None:
                    release.cancel()
                    holder.close()
                states.update(r["state"] for r in results)
                messages.update(r["message"] for r in results if r["message"])
                took += [r["ms"] for r in results]
                leaked += _left_open(connection)
                if name == "interrupted" and any(r["state"] != "ok" for r in results):
                    PgvectorStore(_dsn("opener"), schema=schema, table_prefix="t_", min_pool_connections=1).close()
                if name == "first":
                    now = _objects(connection, schema)
                    complete = now if _ == 0 else complete
                    incomplete += now != complete
                elif name != "exhausted":
                    incomplete += _objects(connection, schema) != complete
            if writer is not None and keeper is not None:
                writer.stop()
                keeper.close()
                acked, writer_errors, slowest = len(writer.acked), writer.errors, writer.slowest
                stored = {row[0] for row in connection.execute(f"SELECT chunk_id FROM {schema}.t_chunks")}
                lost = len(set(writer.acked) - stored)
            time.sleep(1.1)  # the statistics are sent once a second
            commits = _one(connection, "SELECT xact_commit FROM pg_stat_database WHERE datname=current_database()") - commits
            deadlocks = _one(
                connection, "SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()") - deadlocks
        finally:
            waits.stop()
            connection.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    took.sort()
    return {
        "rounds": rounds, "openers": dict(states), "messages": sorted(messages)[:5],
        "open_ms": {"p50": round(took[len(took) // 2], 1), "p95": round(took[int(len(took) * 0.95)], 1),
                    "max": round(took[-1], 1)},
        "writer": {"acknowledged": acked, "errors": dict(writer_errors), "acknowledged_but_missing": lost,
                   "slowest_ms": round(slowest * 1000, 1)},
        "server": {"commits": commits, "deadlocks": deadlocks, "lock_wait_samples": dict(waits.seen),
                   "samples": waits.looks, "longest_wait_ms": round(waits.longest * 1000, 1)},
        "schema_incomplete_after": incomplete, "connections_left_open": leaked,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scenario", choices=list(SCENARIOS), action="append")
    parser.add_argument("--rounds", type=int, help="instead of the usual number for each scenario")
    parser.add_argument("--label", default="")
    parser.add_argument("--output", type=Path)
    given = parser.parse_args()
    found: dict[str, Any] = {
        "label": given.label, "ncp": str(Path(ncp.__file__).parent), "python": platform.python_version(),
        "openers": OPENERS, "scenarios": {}}
    with psycopg.connect(DSN) as connection:
        found["postgres"] = _one(connection, "SHOW server_version")
    for name in given.scenario or SCENARIOS:
        found["scenarios"][name] = scenario(name, given.rounds or SCENARIOS[name])
        print(name, json.dumps(found["scenarios"][name], indent=1), flush=True)
    if given.output:
        given.output.write_text(json.dumps(found, indent=1) + "\n")


if __name__ == "__main__":
    main()
