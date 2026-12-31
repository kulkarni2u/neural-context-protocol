"""Opening a pgvector store: what it does to its schema, who it keeps waiting, and how it gives up.

``benchmarks/integration/startup.py`` runs the same contention for many more rounds.
"""

from __future__ import annotations

import re
import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import Any
from uuid import uuid4

import anyio
import pytest

from ncp.stores import pgvector_schema
from ncp.stores.base import NCPStoreUnavailableError
from ncp.stores.migrations import MigrationRunner
from ncp.stores.pgvector import PGVECTOR_SCHEMA_TEMPLATE, PgvectorStore, calibration_lock_key
from ncp.stores.pgvector_async import AsyncPgvectorStore
from integration_live import DSN as SERVER
from integration_live import LIVE, LIVE_REASON

DSN = SERVER or ""
live = pytest.mark.skipif(not LIVE, reason=LIVE_REASON)
STATEMENTS = pgvector_schema._statements(PGVECTOR_SCHEMA_TEMPLATE, "ncp", "ncp_")[1]


# --- What is missing: no server needed -------------------------------------------------------------


def test_every_statement_of_the_schema_can_be_checked() -> None:
    text = re.sub(r"--[^\n]*", "", PGVECTOR_SCHEMA_TEMPLATE)
    assert len(STATEMENTS) == sum(bool(part.strip()) for part in text.split(";")) - 1  # the lock
    assert len({statement.creates for statement in STATEMENTS}) == len(STATEMENTS)
    created = {s.table for s in STATEMENTS if s.creates == f"relation {s.table}"}
    assert {s.table for s in STATEMENTS} - {None} == created
    assert len(created) == text.count("CREATE TABLE")


@pytest.mark.parametrize("statement", ["DROP TABLE {schema}.x", "ALTER TABLE {schema}.x ADD COLUMN IF NOT EXISTS a INT, ADD b INT"])
def test_a_statement_that_cannot_be_checked_is_an_error(statement: str) -> None:
    with pytest.raises(ValueError, match="cannot tell"):
        pgvector_schema.SchemaSetup(statement, "ncp", "ncp_")


@pytest.mark.parametrize("cls", [PgvectorStore, AsyncPgvectorStore])
@pytest.mark.parametrize("options", [{"schema": "1ncp"}, {"table_prefix": "1_"}, {"schema": "a-b"}, {"table_prefix": "a;b"}])
def test_names_that_postgresql_cannot_take_are_refused(cls: Any, options: dict[str, str]) -> None:
    with pytest.raises(ValueError, match="digit|only contain|must contain only"):
        cls("postgresql://nowhere", **options)


def test_a_prefix_that_makes_two_tables_one_is_refused() -> None:
    # PostgreSQL cuts names off at 63 bytes: CREATE TABLE IF NOT EXISTS would then find the wrong table.
    with pytest.raises(ValueError, match="too long"):
        PgvectorStore("unused", table_prefix="p" * 63, connect_factory=lambda dsn: _Connection([]))


class _Connection:
    """Knows which parts of the schema exist, records what is executed and may fail."""

    def __init__(self, present: list[str], fail: Any = None) -> None:
        self.present, self.fail, self.executed, self.closed = present, fail, [], 0  # type: ignore[var-annotated]
        self.autocommit = False

    def cursor(self) -> _Connection:
        return self

    def execute(self, sql: str, params: Any = None) -> None:
        self.executed.append(sql)
        if self.fail is not None and "CREATE" in sql:
            raise self.fail

    def fetchall(self) -> list[tuple[str]]:
        return [(name,) for name in self.present]

    def commit(self) -> None: ...

    def rollback(self) -> None: ...

    def close(self) -> None:
        self.closed += 1


def test_a_complete_schema_costs_one_query() -> None:
    connection = _Connection([statement.creates for statement in STATEMENTS])
    PgvectorStore("unused", schema="ncp", connect_factory=lambda dsn: connection)
    [only] = connection.executed
    assert only.startswith("SELECT 'extension '") and "advisory" not in only


@pytest.mark.parametrize("missing", ["column ncp_whispers.task_id", "relation ncp_idx_whispers_task"])
def test_only_what_is_missing_is_created(missing: str) -> None:
    connection = _Connection([s.creates for s in STATEMENTS if s.creates != missing])
    PgvectorStore("unused", schema="ncp", connect_factory=lambda dsn: connection)
    [change] = [sql for sql in connection.executed if "IF NOT EXISTS" in sql]
    assert change.count(";") == 1 and missing.split(".")[-1].split()[-1] in change
    assert "SET LOCAL lock_timeout" in connection.executed[1] and "pg_advisory_xact_lock" in connection.executed[1]


class _Failure(Exception):
    def __init__(self, sqlstate: str | None) -> None:
        super().__init__(f"failed with {sqlstate}")
        self.sqlstate = sqlstate


@pytest.mark.parametrize(("state", "again"), [("55P03", True), ("40P01", True), ("57P01", False), ("42501", False), (None, False)])
def test_only_a_lock_is_worth_another_attempt(monkeypatch: pytest.MonkeyPatch, state: str | None, again: bool) -> None:
    monkeypatch.setattr(pgvector_schema, "GIVE_UP_AFTER_SECONDS", 0.5)
    connection = _Connection([], _Failure(state))
    started = time.monotonic()
    with pytest.raises(NCPStoreUnavailableError, match="keeps a lock" if again else "failed with"):
        PgvectorStore("unused", schema="ncp", connect_factory=lambda dsn: connection)
    assert time.monotonic() - started < 2
    assert (sum("CREATE" in sql for sql in connection.executed) > 1) is again


# --- On a server ------------------------------------------------------------------------------------


@pytest.fixture
def schema() -> Iterator[str]:
    import psycopg

    name = f"ncp_start_{uuid4().hex[:8]}"
    yield name
    with psycopg.connect(DSN, autocommit=True) as connection:
        connection.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")


@contextmanager
def _session(schema: str) -> Iterator[Any]:
    import psycopg

    with psycopg.connect(DSN, autocommit=True) as connection:
        yield connection


def _name(schema: str, server: str = "") -> str:
    """The DSN with an application name, so that a test sees its own connections only."""
    from psycopg.conninfo import make_conninfo

    return make_conninfo(DSN, application_name=schema, options=server)


def _options(schema: str) -> dict[str, Any]:
    return {"schema": schema, "table_prefix": "t_", "min_pool_connections": 1, "max_pool_connections": 2}


def _open(cls: Any, schema: str, server: str = "") -> None:
    """Open a store and close it. ``server`` has settings of the sessions."""
    if cls is PgvectorStore:
        cls(_name(schema, server), **_options(schema)).close()
        return

    async def main() -> None:
        store = cls(_name(schema, server), **_options(schema))
        await store.open()
        await store.close()

    anyio.run(main)


def _definition(connection: Any, schema: str) -> set[tuple[Any, ...]]:
    """Columns and indexes; not in which order the columns are, which an upgrade changes."""
    return set(connection.execute(
        "SELECT table_name, column_name, data_type, is_nullable, column_default FROM information_schema.columns"
        " WHERE table_schema=%s UNION ALL SELECT tablename, indexname, indexdef, NULL, NULL FROM pg_indexes"
        " WHERE schemaname=%s", (schema, schema)))


def _outdate(connection: Any, schema: str) -> None:
    connection.execute(
        f"DROP TABLE {schema}.t_sidecar_witness; ALTER TABLE {schema}.t_whispers DROP COLUMN task_id;"
        f"DROP INDEX {schema}.t_idx_chunks_caused_by; DROP INDEX {schema}.t_idx_outcomes_consumed")


def _open_connections(connection: Any, schema: str) -> int:
    for _ in range(100):
        count = connection.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name=%s", (schema,)).fetchone()[0]
        if not count:
            return 0
        time.sleep(0.02)
    return int(count)


STORES = pytest.mark.parametrize("cls", [
    pytest.param(PgvectorStore, id="pgvector-sync"), pytest.param(AsyncPgvectorStore, id="pgvector-async")])


@live
@STORES
def test_a_current_schema_is_opened_while_every_table_is_locked(schema: str, cls: Any) -> None:
    import psycopg

    _open(cls, schema)
    with _session(schema) as look, psycopg.connect(DSN) as other:
        before = _definition(look, schema)
        tables = look.execute("SELECT string_agg(schemaname||'.'||tablename, ',') FROM pg_tables WHERE schemaname=%s",
                              (schema,)).fetchone()[0]
        other.execute(f"LOCK TABLE {tables} IN ACCESS EXCLUSIVE MODE")
        other.execute(f"SELECT pg_advisory_xact_lock(hashtextextended(lower('ncp.schema:{schema}'), 0))")
        started = time.monotonic()
        _open(cls, schema)
        assert time.monotonic() - started < pgvector_schema.LOCK_TIMEOUT_SECONDS
        other.rollback()  # reading the definition waits for the lock too
        assert _definition(look, schema) == before


@live
@STORES
@pytest.mark.parametrize("default", ["read committed", "repeatable read"])
def test_an_outdated_schema_ends_up_as_a_new_one_does(schema: str, cls: Any, default: str) -> None:
    with _session(schema) as look:
        _open(cls, schema)
        assert _open_connections(look, schema) == 0
        new = _definition(look, schema)
        _outdate(look, schema)
        assert _definition(look, schema) != new
        isolation = default.replace(" ", "\\ ")
        _open(cls, schema, server=f"-c default_transaction_isolation={isolation}")
        assert _definition(look, schema) == new


@live
@pytest.mark.parametrize("prefix", ["Mixed_", "p" * 40])
def test_names_that_postgresql_changes_are_found_again(schema: str, prefix: str) -> None:
    import psycopg

    name = schema.upper()
    PgvectorStore(DSN, schema=name, table_prefix=prefix).close()
    with _session(schema) as look, psycopg.connect(DSN) as other:
        # Cut off, two indexes may have one name. PostgreSQL then keeps the first, as it always has.
        assert _definition(look, schema)
        other.execute(f"SELECT pg_advisory_xact_lock(hashtextextended(lower('ncp.schema:{name}'), 0))")
        PgvectorStore(DSN, schema=name, table_prefix=prefix).close()


@live
def test_a_role_that_may_only_read_and_write_can_open_a_current_schema(schema: str) -> None:
    role = f"{schema}_role"
    _open(PgvectorStore, schema)
    with _session(schema) as admin:
        admin.execute(f"CREATE ROLE {role} LOGIN; GRANT USAGE ON SCHEMA {schema} TO {role};"
                      f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {schema} TO {role}")
        try:
            _open(PgvectorStore, schema, server=f"-c role={role}")
        finally:
            admin.execute(f"DROP OWNED BY {role}; DROP ROLE {role}")


@live
@pytest.mark.parametrize(("name", "rounds"), [("current", 8), ("first", 4), ("upgrade", 4), ("interrupted", 2)])
def test_openers_and_a_writer_do_not_fail_each_other_pgvector(name: str, rounds: int) -> None:
    from benchmarks.integration import startup

    found = startup.scenario(name, rounds)
    if name == "interrupted":  # the one that the server ends says so; the others are done
        assert found["openers"].pop("57P01", 0) <= rounds, found
    assert set(found["openers"]) == {"ok"}, found
    assert not found["writer"]["errors"] and not found["writer"]["acknowledged_but_missing"], found
    assert not found["server"]["deadlocks"] or name == "upgrade", found
    assert not found["schema_incomplete_after"] and not found["connections_left_open"], found


@live
def test_stores_and_the_migrations_can_start_together_pgvector(schema: str) -> None:
    import psycopg

    def migrate() -> int:
        with psycopg.connect(DSN) as connection:
            runner = MigrationRunner(connection, schema, "t_")
            runner.bootstrap()
            return len(runner.apply_all())

    for outdated in (False, True, True):
        start = threading.Barrier(5)

        def after(work: Any, *args: Any) -> Any:
            start.wait(30)
            return work(*args)

        with ThreadPoolExecutor(5) as pool:
            openers = [pool.submit(after, _open, (PgvectorStore, AsyncPgvectorStore)[n % 2], schema) for n in range(4)]
            applied = pool.submit(after, migrate).result(120)
            for opener in openers:
                opener.result(120)
        with _session(schema) as look:
            now = _definition(look, schema)
            if not outdated:
                complete = now
                assert applied
            assert now == complete
            _outdate(look, schema)


@live
@STORES
def test_a_lock_that_stays_ends_in_an_error_and_leaves_nothing_behind(
    schema: str, cls: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import psycopg

    _open(cls, schema)
    monkeypatch.setattr(pgvector_schema, "LOCK_TIMEOUT_SECONDS", 0.2)
    monkeypatch.setattr(pgvector_schema, "GIVE_UP_AFTER_SECONDS", 1.0)
    with _session(schema) as look:
        complete = _definition(look, schema)
        _outdate(look, schema)
        with psycopg.connect(DSN) as other:
            other.execute(f"SELECT count(*) FROM {schema}.t_whispers")
            started = time.monotonic()
            with pytest.raises(NCPStoreUnavailableError, match="another session keeps a lock .SQLSTATE 55P03") as caught:
                _open(cls, schema)
            assert time.monotonic() - started < 5
            assert "postgresql://" not in str(caught.value)
            assert _open_connections(look, schema) == 0
        _open(cls, schema)
        assert _definition(look, schema) == complete


@live
def test_a_connection_of_the_caller_in_autocommit_mode_keeps_the_lock_pgvector(
    schema: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import psycopg

    def factory(dsn: str) -> Any:
        return psycopg.connect(dsn, autocommit=True)

    monkeypatch.setattr(pgvector_schema, "LOCK_TIMEOUT_SECONDS", 0.2)
    monkeypatch.setattr(pgvector_schema, "GIVE_UP_AFTER_SECONDS", 1.0)
    PgvectorStore(DSN, connect_factory=factory, **_options(schema)).close()
    with _session(schema) as look, psycopg.connect(DSN) as other:
        complete = _definition(look, schema)
        _outdate(look, schema)
        other.execute("SET idle_in_transaction_session_timeout = '8s'")  # not to hang if nothing limits the wait
        other.execute(f"LOCK TABLE {schema}.t_chunks IN ROW EXCLUSIVE MODE")
        started = time.monotonic()
        with pytest.raises(NCPStoreUnavailableError, match="another session keeps a lock"):
            PgvectorStore(DSN, connect_factory=factory, **_options(schema)).close()
        assert time.monotonic() - started < 5
        other.rollback()
        PgvectorStore(DSN, connect_factory=factory, **_options(schema)).close()
        assert _definition(look, schema) == complete


@live
def test_a_client_that_gets_bytes_sees_a_current_schema_pgvector(schema: str) -> None:
    import psycopg

    executed: list[str] = []

    class Cursor(psycopg.Cursor[Any]):
        def execute(self, query: Any, params: Any = None, **more: Any) -> Any:
            executed.append(query)
            return super().execute(query, params, **more)

    def factory(dsn: str) -> Any:
        return psycopg.connect(dsn, client_encoding="SQL_ASCII", cursor_factory=Cursor)

    _open(PgvectorStore, schema)
    PgvectorStore(DSN, connect_factory=factory, **_options(schema)).close()
    assert len(executed) == 1


@live
def test_a_cancelled_opening_closes_its_pool_pgvector_async(schema: str) -> None:
    import asyncio

    import psycopg

    _open(AsyncPgvectorStore, schema)
    with _session(schema) as look, psycopg.connect(DSN) as other:
        _outdate(look, schema)
        other.execute(f"SELECT pg_advisory_xact_lock(hashtextextended(lower('ncp.schema:{schema}'), 0))")

        async def main() -> None:
            store = AsyncPgvectorStore(_name(schema), **_options(schema))
            opening = asyncio.create_task(store.open())
            await asyncio.sleep(0.4)
            opening.cancel()
            with pytest.raises(asyncio.CancelledError):
                await opening
            assert store._apool is None
            assert await asyncio.to_thread(_open_connections, look, schema) == 0
            other.rollback()
            await store.open()  # it can still be opened
            await store.close()

        asyncio.run(main())


@live
def test_opening_does_not_repeat_what_a_caller_wrote_pgvector(schema: str) -> None:
    """Attempts are for the schema only: a write that fails for a lock fails once."""
    import psycopg

    store = PgvectorStore(DSN, **_options(schema))
    try:
        with psycopg.connect(DSN) as other:
            other.execute("SELECT pg_advisory_xact_lock(%s)", (calibration_lock_key(schema, "t_"),))
            calls = 0
            with pytest.raises(NCPStoreUnavailableError):
                with store._connect() as connection:
                    calls += 1
                    connection.execute("SET LOCAL lock_timeout = 50")
                    connection.execute("SELECT pg_advisory_xact_lock(%s)", (calibration_lock_key(schema, "t_"),))
            assert calls == 1
    finally:
        store.close()
