"""Live Postgres checks for ``list_chunks``/``list_turns``/``list_whispers``
parity with SQLite, and for the migration-only schema.

Gated like the other live pgvector tests: NCP_RUN_PGVECTOR_INTEGRATION=1 and
NCP_PGVECTOR_DSN. The Redis whisper case also needs NCP_REDIS_URL.
"""

from __future__ import annotations

import importlib.util
import os
import time
from pathlib import Path
from typing import Any, Iterator
from uuid import uuid4

import pytest

from ncp import refine
from ncp.skill_cache import cache_skill, latest_registered_skill, latest_skill, list_skills
from ncp.stores.migrations import MigrationRunner
from ncp.stores.pgvector import PgvectorStore
from ncp.stores.sqlite import SQLiteStore
from ncp.types import SubconsciousChunk, TurnRecord, Whisper

LIVE_DSN = os.getenv("NCP_PGVECTOR_DSN")
REDIS_URL = os.getenv("NCP_REDIS_URL")
PREFIX = "t_"

pytestmark = pytest.mark.skipif(
    os.getenv("NCP_RUN_PGVECTOR_INTEGRATION") != "1"
    or not LIVE_DSN
    or importlib.util.find_spec("psycopg") is None,
    reason="set NCP_RUN_PGVECTOR_INTEGRATION=1 and NCP_PGVECTOR_DSN to run live pgvector tests",
)


@pytest.fixture
def admin() -> Iterator[Any]:
    import psycopg

    connection = psycopg.connect(LIVE_DSN, autocommit=True)
    try:
        yield connection
    finally:
        connection.close()


@pytest.fixture
def schemas(admin: Any) -> Iterator[list[str]]:
    """Unique schema names, dropped afterwards."""
    names = [f"ncp_lp_{uuid4().hex[:8]}" for _ in range(2)]
    try:
        yield names
    finally:
        for name in names:
            admin.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")


def _pg(schema: str, **kwargs: Any) -> PgvectorStore:
    import psycopg

    return PgvectorStore(
        LIVE_DSN,
        schema=schema,
        table_prefix=PREFIX,
        connect_factory=lambda dsn: psycopg.connect(dsn),
        **kwargs,
    )


def _chunk(chunk_id: str, **kwargs: Any) -> SubconsciousChunk:
    fields: dict[str, Any] = {
        "layer": "semantic",
        "content": f"note about {chunk_id}",
        "src": "tool_result",
        "pipeline_id": "p1",
        **kwargs,
    }
    return SubconsciousChunk(chunk_id=chunk_id, **fields)


def _whisper(whisper_id: str, created_at: float, **kwargs: Any) -> Whisper:
    fields: dict[str, Any] = {
        "from_agent": "a",
        "target": "b",
        "whisper_type": "nudge",
        "payload": whisper_id,
        "confidence": 0.9,
        "pipeline_id": "p1",
        "ttl_seconds": 600,
        **kwargs,
    }
    return Whisper(whisper_id=whisper_id, created_at=created_at, **fields)


def _flag_tombstoned(store: Any, chunk_id: str, now: float) -> None:
    """A tombstone row beside a surviving chunk (``tombstone()`` would delete it)."""
    sqlite = isinstance(store, SQLiteStore)
    table = "tombstones" if sqlite else f"{store.schema}.{PREFIX}tombstones"
    mark = "?" if sqlite else "%s"
    with store._connect() as connection:
        connection.cursor().execute(
            f"INSERT INTO {table} (chunk_id, tombstoned_at, expires_at) VALUES ({mark}, {mark}, {mark})",
            (chunk_id, now, now + 3600),
        )


def _set_created_at(store: Any, chunk_id: str, created_at: float) -> None:
    sqlite = isinstance(store, SQLiteStore)
    table = "chunks" if sqlite else f"{store.schema}.{PREFIX}chunks"
    mark = "?" if sqlite else "%s"
    with store._connect() as connection:
        connection.cursor().execute(
            f"UPDATE {table} SET created_at = {mark} WHERE chunk_id = {mark}", (created_at, chunk_id)
        )


def _seed(store: Any, base: float) -> None:
    # (chunk, created_at offset). The store stamps created_at itself, so it is
    # set afterwards; three rows tie, with mixed-case ids that SQLite orders
    # bytewise.
    chunks = [
        (_chunk("Zulu"), 0),
        (_chunk("alpha"), 0),
        (_chunk("mike"), 0),
        (_chunk("older", pipeline_id="p2", written_by="bob", src="agent_inferred"), -10),
        (_chunk("global", pipeline_id=None, scope="global", zone="proven", expiry=base + 3600), 1),
        (_chunk("child", caused_by="older", pipeline_id="p2", source_refs=["x:1", "y"]), 2),
        (_chunk("old-version", layer="procedural"), 3),
        (_chunk("new-version", layer="procedural", supersedes="old-version", generation=1), 4),
        (_chunk("dead"), 5),
    ]
    for chunk, offset in chunks:
        assert store.write(chunk, allow_duplicate=True)
        _set_created_at(store, chunk.chunk_id, base + offset)
    assert store.supersede("old-version", "new-version")
    _flag_tombstoned(store, "dead", base)
    for turn_id, offset, pipeline_id in (
        ("t-B", 0, "p1"),
        ("t-a", 0, "p1"),
        ("t-c", 1, "p2"),
        ("t-d", 2, None),
    ):
        store.log_turn_record(
            TurnRecord(
                turn_id=turn_id,
                agent_id="a",
                pipeline_id=pipeline_id,
                task="t",
                slot="s",
                result=f"r {turn_id}",
                result_full=f"full {turn_id}",
                created_at=base + offset,
                expires_at=base + 3600,
            )
        )


def _seed_whispers(store: Any, base: float) -> None:
    for whisper in (
        _whisper("w-B", base),
        _whisper("w-a", base),
        _whisper("w-star", base + 1, target="*", ref="r:sub/x"),
        _whisper("w-p2", base + 2, pipeline_id="p2"),
        _whisper("w-none", base + 3, pipeline_id=None),
        # Expired, but young enough that neither backend has removed it yet.
        _whisper("w-expired", base - 3, ttl_seconds=1),
    ):
        store.emit_whisper(whisper)


CHUNK_FILTERS: list[dict[str, Any]] = [
    {},
    {"pipeline_id": "p1"},
    {"pipeline_id": "p2"},
    {"layer": "procedural"},
    {"zone": "proven"},
    {"src": "agent_inferred"},
    {"written_by": "bob"},
    {"pipeline_id": "p1", "layer": "semantic", "zone": "working"},
    {"pipeline_id": "missing"},
    {"limit": 2},
    {"limit": 2, "offset": 2},
    {"limit": 3, "offset": 7},
    {"offset": 100},
    {"limit": 0, "offset": -5},
    {"limit": 1000},
]


def test_list_chunks_and_turns_match_sqlite(tmp_path: Path, schemas: list[str]) -> None:
    sqlite_store = SQLiteStore(tmp_path / "store.db")
    pg_store = _pg(schemas[0])
    base = time.time() - 100
    _seed(sqlite_store, base)
    _seed(pg_store, base)

    for filters in CHUNK_FILTERS:
        expected = sqlite_store.list_chunks(**filters)
        actual = pg_store.list_chunks(**filters)
        assert actual == expected, filters
        for got, want in zip(actual["chunks"], expected["chunks"], strict=True):
            assert {k: type(v) for k, v in got.items()} == {k: type(v) for k, v in want.items()}

    rows = {row["chunk_id"]: row for row in pg_store.list_chunks()["chunks"]}
    assert rows["dead"]["tombstoned"] is True
    assert rows["old-version"]["superseded_by"] == "new-version"
    assert rows["child"]["source_refs"] == ["x:1", "y"]

    for kwargs in ({}, {"pipeline_id": "p1"}, {"pipeline_id": "missing"}, {"limit": 1}, {"limit": 3}, {"limit": 0}):
        assert pg_store.list_turns(**kwargs) == sqlite_store.list_turns(**kwargs), kwargs
    assert [t.turn_id for t in pg_store.list_turns(pipeline_id="p1")] == ["t-B", "t-a"]


@pytest.mark.parametrize("backend", ["postgres", "redis"])
def test_list_whispers_matches_sqlite(tmp_path: Path, schemas: list[str], admin: Any, backend: str) -> None:
    sqlite_store = SQLiteStore(tmp_path / "store.db")
    base = time.time()
    _seed_whispers(sqlite_store, base)

    stream = f"ncp:test:{uuid4().hex}"
    client = None
    if backend == "redis":
        if not REDIS_URL or importlib.util.find_spec("redis") is None:
            pytest.skip("set NCP_REDIS_URL to run the Redis whisper case")
        pg_store = _pg(schemas[0], redis_url=REDIS_URL, redis_stream=stream)
        _seed_whispers(pg_store, base)
    else:
        # Without coordination nothing emits into the table; fill it directly.
        pg_store = _pg(schemas[0])
        for w in sqlite_store.list_whispers(include_expired=True):
            columns = [key for key in w if key != "expired"]
            admin.execute(
                f"INSERT INTO {schemas[0]}.{PREFIX}whispers ({', '.join(columns)})"
                f" VALUES ({', '.join(['%s'] * len(columns))})",
                [w[key] for key in columns],
            )
    try:
        for kwargs in (
            {},
            {"include_expired": True},
            {"pipeline_id": "p1"},
            {"target": "*"},
            {"pipeline_id": "p2", "target": "b"},
            {"pipeline_id": "missing"},
            {"limit": 2},
            {"limit": 0},
        ):
            expected = sqlite_store.list_whispers(**kwargs)
            actual = pg_store.list_whispers(**kwargs)
            assert actual == expected, kwargs
            for got, want in zip(actual, expected, strict=True):
                assert {k: type(v) for k, v in got.items()} == {k: type(v) for k, v in want.items()}
        assert any(w["expired"] for w in pg_store.list_whispers(include_expired=True))
    finally:
        if backend == "redis":
            import redis

            client = redis.from_url(REDIS_URL)
            keys = list(client.scan_iter(match=f"{stream}:*"))
            if keys:
                client.delete(*keys)
            client.close()


def test_registered_skill_and_procedure_are_found(schemas: list[str]) -> None:
    store = _pg(schemas[0])
    cache_skill(
        "# Deploy\n\nRun the tests.\n\n## Verify\n\nWatch the dashboards.\n",
        skill_id="ops/deploy",
        store=store,
        pipeline_id="p1",
        registered_by="user",
    )

    assert latest_skill("ops/deploy", store=store, pipeline_id="p1") is not None
    assert latest_registered_skill("ops/deploy", store=store, pipeline_id="p1") is not None
    assert [info.skill_id for info in list_skills(store=store, pipeline_id="p1")] == ["ops/deploy"]

    chunk = refine.ingest_procedure(store, key="release", content="Run tests, then tag.", pipeline_id="p1")
    head = refine.find_procedure_head(store, key="release", pipeline_id="p1")
    assert head is not None and head.content == "Run tests, then tag."
    chain = refine.procedure_chain(store, key="release", pipeline_id="p1")
    assert [c.chunk_id for c in chain] == [chunk.chunk_id]


def test_migrated_schema_matches_auto_created_and_accepts_writes(admin: Any, schemas: list[str]) -> None:
    import psycopg

    auto, migrated = schemas
    _pg(auto)
    with psycopg.connect(LIVE_DSN) as connection:
        runner = MigrationRunner(connection, schema=migrated, prefix=PREFIX)
        runner.bootstrap()
        runner.apply_all()

    def columns(schema: str) -> set[tuple[str, str, str]]:
        return set(
            admin.execute(
                "SELECT table_name, column_name, udt_name FROM information_schema.columns"
                " WHERE table_schema = %s AND table_name <> %s",
                (schema, f"{PREFIX}schema_versions"),
            ).fetchall()
        )

    assert columns(migrated) == columns(auto)

    # The auto-create pass on top of a migrated schema must not be what fixes it,
    # and cannot be: CREATE TABLE IF NOT EXISTS adds no columns.
    store = _pg(migrated)
    assert store.write(_chunk("migrated-write"))
    assert [row["chunk_id"] for row in store.list_chunks()["chunks"]] == ["migrated-write"]

    with psycopg.connect(LIVE_DSN) as connection:
        runner = MigrationRunner(connection, schema=migrated, prefix=PREFIX)
        runner.rollback(26)
        runner.rollback(25)
        runner.rollback(24)
    # 026 and 025 drop their own tables again; 024 deliberately keeps its column.
    assert columns(migrated) == {
        row for row in columns(auto) if row[0] != f"{PREFIX}sidecar_witness" and not row[0].startswith(f"{PREFIX}policy_")}
