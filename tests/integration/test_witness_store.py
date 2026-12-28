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
