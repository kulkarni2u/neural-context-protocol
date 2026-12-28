"""The store's sidecar witness record: compare-and-set, durable, one winner."""

from __future__ import annotations

import os
import sqlite3
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from uuid import uuid4

import anyio
import pytest

from ncp.consistency import FileWitness
from ncp.stores.base import BaseStore
from ncp.stores.sqlite import SQLiteStore


# Not imported from conftest: tests/consistency has one of that name too.
DSN = os.getenv("NCP_PGVECTOR_DSN")


def reopen(d: Any) -> Any:
    if isinstance(d.store, SQLiteStore):
        return SQLiteStore(d.store.path)
    return type(d.store)(d.store.dsn, schema=d.store.schema, table_prefix=d.store.table_prefix)


def test_swap_is_compare_and_set(deployment: Callable[..., Any], kind: str) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            assert await d.raw("get_sidecar_witness", "p") is None
            assert not await d.raw("swap_sidecar_witness", "p", "absent", "one")
            assert await d.raw("get_sidecar_witness", "p") is None
            assert await d.raw("swap_sidecar_witness", "p", None, "one")
            assert not await d.raw("swap_sidecar_witness", "p", None, "two")
            assert not await d.raw("swap_sidecar_witness", "p", "stale", "two")
            assert await d.raw("get_sidecar_witness", "p") == "one"
            assert await d.raw("swap_sidecar_witness", "p", "one", "two")
            assert await d.raw("get_sidecar_witness", "p") == "two"
            assert await d.raw("get_sidecar_witness", "other") is None

    anyio.run(main)


def test_a_record_is_removed_by_compare_and_set(deployment: Callable[..., Any], kind: str) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            with pytest.raises(ValueError):
                await d.raw("swap_sidecar_witness", "p", None, None)
            assert not await d.raw("swap_sidecar_witness", "p", "absent", None)
            for project in ("p", "other"):
                assert await d.raw("swap_sidecar_witness", project, None, "one")
            assert not await d.raw("swap_sidecar_witness", "p", "stale", None)
            assert await d.raw("get_sidecar_witness", "p") == "one"
            assert await d.raw("swap_sidecar_witness", "p", "one", None)
            assert await d.raw("get_sidecar_witness", "p") is None
            assert not await d.raw("swap_sidecar_witness", "p", "one", None)
            assert await d.raw("get_sidecar_witness", "other") == "one"
            assert await d.raw("swap_sidecar_witness", "p", None, "again")

    anyio.run(main)


def _facts(records: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Without the age, which grows between two reads."""
    return {i: (r["chunk"] and r["chunk"].model_copy(update={"age_seconds": 0.0}), r["tombstoned"], r.get("created_at"))
            for i, r in records.items()}


def _tombstone(d: Any, chunk_id: str) -> None:
    if isinstance(d.store, SQLiteStore):
        return d.store.tombstone(chunk_id)
    import psycopg

    with psycopg.connect(DSN, autocommit=True) as connection:
        connection.execute(f"INSERT INTO {d.store.schema}.t_tombstones (chunk_id, tombstoned_at, expires_at)"
                           " VALUES (%s, 0, 1e12)", (chunk_id,))


class Plain:
    """A backend that only has the two calls."""

    get_chunk_records_and_witness = BaseStore.get_chunk_records_and_witness

    def __init__(self, store: Any) -> None:
        self.get_chunk_records_by_ids = store.get_chunk_records_by_ids
        self.get_sidecar_witness = store.get_sidecar_witness


def test_records_and_witness_come_from_one_connection(
    deployment: Callable[..., Any], kind: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            for name in ("a", "b", "gone"):
                await d.write(name, f"fact {name}")
            _tombstone(d, "gone")
            ids = ["a", "gone", "", "missing", "b", "a"]
            records = _facts(await d.raw("get_chunk_records_by_ids", ids))
            assert set(records) == {"a", "b", "gone"} and records["gone"][1]

            async def together(wanted: list[str], project: str = "p") -> Any:
                found, record = await d.raw("get_chunk_records_and_witness", wanted, project)
                return _facts(found), record

            assert await together(ids) == (records, None)
            assert await d.raw("swap_sidecar_witness", "p", None, "one")
            opened: list[int] = []
            name = "_aconnect" if d.is_async else "_connect"
            connect = getattr(d.store, name)
            monkeypatch.setattr(d.store, name, lambda: (opened.append(1), connect())[1])
            assert await together(ids) == (records, "one")
            assert await together([]) == ({}, "one")
            assert await together(["a"], "other") == ({"a": records["a"]}, None)
            assert len(opened) == 3
            if not d.is_async:  # what a backend without a query of its own for it does
                found, record = await BaseStore.async_get_chunk_records_and_witness(Plain(d.store), ids, "p")
                assert (_facts(found), record) == (records, "one")

    anyio.run(main)


@pytest.mark.parametrize("kind", ["pgvector-sync", "pgvector-async"], indirect=True)
def test_the_witness_costs_postgres_no_statement_of_its_own(
    deployment: Callable[..., Any], kind: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def main() -> None:
        import psycopg

        async with deployment(kind) as d:
            ids = [f"c{number}" for number in range(501)]  # the first batch is 500
            for name in (ids[0], ids[-1]):
                await d.write(name, f"fact {name}")
                _tombstone(d, name)
            # Neither a chunk called like the project nor a record that looks like an id is taken for the other.
            assert await d.raw("swap_sidecar_witness", "c1", None, "c2")
            sent: list[str] = []
            cursor = psycopg.AsyncCursor if d.is_async else psycopg.Cursor
            execute = cursor.execute
            monkeypatch.setattr(cursor, "execute", lambda self, query, *args, **kwargs: (
                sent.append(str(query)), execute(self, query, *args, **kwargs))[1])
            records = await d.raw("get_chunk_records_by_ids", ids)
            alone = len(sent)
            assert not any("sidecar_witness" in query for query in sent)
            sent.clear()
            found, record = await d.raw("get_chunk_records_and_witness", ids, "c1")
            assert (_facts(found), record) == (_facts(records), "c2") and set(found) == {ids[0], ids[-1]}
            assert all(r["tombstoned"] for r in found.values())
            assert len(sent) == alone == 4
            assert ["sidecar_witness" in query for query in sent] == [True, False, False, False]

    anyio.run(main)


def test_a_swap_on_sqlite_is_synced_whatever_the_store_does_otherwise(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    file = FileWitness(tmp_path / "w.db").create()
    store = SQLiteStore(tmp_path / "ncp.db")
    sent: list[str] = []
    connect = sqlite3.connect

    def traced(*args: Any, **kwargs: Any) -> Any:
        connection = connect(*args, **kwargs)
        connection.set_trace_callback(sent.append)
        return connection

    monkeypatch.setattr(sqlite3, "connect", traced)
    for swap, level in ((store.swap_sidecar_witness, "FULL"), (file.advance, "EXTRA")):
        for old, new in ((None, "one"), ("one", "two"), ("two", None)):
            sent.clear()
            assert swap("p", old, new)
            changed = next(i for i, s in enumerate(sent) if s.startswith(("INSERT", "UPDATE", "DELETE")))
            levels = [s for s in sent[:changed] if s.startswith("PRAGMA synchronous=")]
            assert levels[-1] == f"PRAGMA synchronous={level}"
            assert not any("synchronous" in s for s in sent[changed:])


@pytest.mark.parametrize("kind", ["pgvector-sync", "pgvector-async"], indirect=True)
def test_a_swap_on_postgres_waits_for_the_log_whatever_the_default(deployment: Callable[..., Any], kind: str) -> None:
    async def main() -> None:
        import psycopg

        async with deployment(kind) as d:
            schema, careless = d.store.schema, f"{DSN}?options=-csynchronous_commit%3Doff"
            with psycopg.connect(careless, autocommit=True) as connection:
                assert connection.execute("SHOW synchronous_commit").fetchone() == ("off",)
                connection.execute(f"CREATE TABLE {schema}.seen (level text)")
                connection.execute(
                    f"CREATE FUNCTION {schema}.note() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN"
                    f" INSERT INTO {schema}.seen VALUES (current_setting('synchronous_commit'));"
                    " RETURN COALESCE(NEW, OLD); END $$")
                connection.execute(
                    f"CREATE TRIGGER note BEFORE INSERT OR UPDATE OR DELETE ON {schema}.t_sidecar_witness"
                    f" FOR EACH ROW EXECUTE FUNCTION {schema}.note()")
            d.store = type(d.store)(careless, schema=schema, table_prefix=d.store.table_prefix)
            try:
                if d.is_async:
                    await d.store.open()
                for old, new in ((None, "one"), ("one", "two"), ("two", None)):
                    assert await d.raw("swap_sidecar_witness", "p", old, new)
            finally:
                if d.is_async:
                    await d.store.close()
                else:
                    d.store.close()
            with psycopg.connect(DSN, autocommit=True) as connection:
                assert connection.execute(f"SELECT level FROM {schema}.seen").fetchall() == [("on",)] * 3

    anyio.run(main)


def test_record_survives_reopening_the_store(deployment: Callable[..., Any], kind: str) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            assert await d.raw("swap_sidecar_witness", "p", None, "kept")
            d.store = reopen(d)
            try:
                if d.is_async:
                    await d.store.open()
                assert await d.raw("get_sidecar_witness", "p") == "kept"
            finally:
                if d.is_async:
                    await d.store.close()

    anyio.run(main)


def test_existing_sqlite_database_gains_the_table(tmp_path: Path) -> None:
    path = tmp_path / "ncp.db"
    store = SQLiteStore(path)
    store.log_cost_raw(agent_id="a", model="m", input_tokens=1, output_tokens=1, cost_usd=0.0, turn_id="t")
    with sqlite3.connect(path) as connection:
        connection.execute("DROP TABLE sidecar_witness")
        before = connection.execute("SELECT count(*) FROM cost_log").fetchone()[0]

    reopened = SQLiteStore(path)

    assert reopened.swap_sidecar_witness("p", None, "one")
    with sqlite3.connect(path) as connection:
        assert connection.execute("SELECT count(*) FROM cost_log").fetchone()[0] == before == 1


def race(stores: list[Any]) -> None:
    """Every store tries to replace the same record at once: one may."""
    assert stores[0].swap_sidecar_witness("p", None, "start")
    barrier = threading.Barrier(len(stores))

    def attempt(index: int, old: str, turn: int) -> bool:
        barrier.wait()
        return stores[index].swap_sidecar_witness("p", old, f"{turn}:{index}")

    with ThreadPoolExecutor(len(stores)) as pool:
        for turn in range(20):
            old = stores[0].get_sidecar_witness("p")
            won = list(pool.map(lambda i: attempt(i, old, turn), range(len(stores))))
            assert won.count(True) == 1
            assert stores[0].get_sidecar_witness("p") == f"{turn}:{won.index(True)}"


def test_one_winner_per_race_on_sqlite(tmp_path: Path) -> None:
    race([SQLiteStore(tmp_path / "ncp.db") for _ in range(8)])


def test_one_winner_per_race_on_pgvector() -> None:
    if os.getenv("NCP_RUN_PGVECTOR_INTEGRATION") != "1" or not DSN:
        pytest.skip("set NCP_RUN_PGVECTOR_INTEGRATION=1 and NCP_PGVECTOR_DSN to run the live race")
    import psycopg

    from ncp.stores.pgvector import PgvectorStore

    schema = f"ncp_wit_{uuid4().hex[:8]}"
    stores: list[PgvectorStore] = []
    try:
        for _ in range(8):
            stores.append(PgvectorStore(DSN, schema=schema, table_prefix="t_", min_pool_connections=1))
        race(stores)
    finally:
        for store in stores:
            store.close()
        with psycopg.connect(DSN, autocommit=True) as connection:
            connection.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
