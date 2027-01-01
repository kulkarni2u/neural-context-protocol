"""Store-layer regressions: SQLite always, live Postgres (sync and async) when gated.

The live cases need NCP_RUN_PGVECTOR_INTEGRATION=1 and NCP_PGVECTOR_DSN.
"""

from __future__ import annotations

import asyncio
import importlib.util
import os
import random
import time
from pathlib import Path
from typing import Any, Iterator
from uuid import uuid4

import pytest

from ncp.refine import _supersede_override
from ncp.stores.base import BaseStore
from ncp.stores.consolidation import merged_dissent_count
from ncp.stores.sqlite import SQLiteStore
from ncp.types import OutcomeRecord, SubconsciousChunk

LIVE_DSN = os.getenv("NCP_PGVECTOR_DSN")
live = pytest.mark.skipif(
    os.getenv("NCP_RUN_PGVECTOR_INTEGRATION") != "1"
    or not LIVE_DSN
    or importlib.util.find_spec("psycopg") is None
    or importlib.util.find_spec("psycopg_pool") is None,
    reason="set NCP_RUN_PGVECTOR_INTEGRATION=1 and NCP_PGVECTOR_DSN to run live pgvector tests",
)

TEXT = "the deploy pipeline uses blue green rollout strategy for service alpha in production"


def _chunk(chunk_id: str, content: str | None = None, **kwargs: Any) -> SubconsciousChunk:
    base: dict[str, Any] = dict(
        chunk_id=chunk_id,
        layer="semantic",
        content=content or f"{chunk_id} {uuid4().hex} {uuid4().hex}",
        src="tool_result",
        written_by="bob",
        pipeline_id="p1",
        base_trust=0.8,
    )
    base.update(kwargs)
    return SubconsciousChunk(**base)


class _Backend:
    """One store plus a uniform way to call it and to read a chunk row."""

    def __init__(self, store: Any, *, asynchronous: bool = False) -> None:
        self.store = store
        self.asynchronous = asynchronous

    def call(self, name: str, *args: Any, **kwargs: Any) -> Any:
        if not self.asynchronous:
            return getattr(self.store, name)(*args, **kwargs)

        async def run() -> Any:
            await self.store.open()
            try:
                return await getattr(self.store, f"async_{name}")(*args, **kwargs)
            finally:
                await self.store.close()

        return asyncio.run(run())

    def row(self, chunk_id: str) -> Any:
        if isinstance(self.store, SQLiteStore):
            with self.store._connect() as conn:
                return conn.execute("SELECT * FROM chunks WHERE chunk_id = ?", (chunk_id,)).fetchone()
        import psycopg
        from psycopg.rows import dict_row

        with psycopg.connect(LIVE_DSN, row_factory=dict_row) as conn:
            return conn.execute(
                f"SELECT * FROM {self.store.schema}.ncp_chunks WHERE chunk_id = %s", (chunk_id,)
            ).fetchone()


@pytest.fixture
def pg_schema() -> Iterator[str]:
    import psycopg

    name = f"ncp_r2_{uuid4().hex[:8]}"
    with psycopg.connect(LIVE_DSN, autocommit=True) as admin:
        admin.execute(f"CREATE SCHEMA {name}")
        try:
            yield name
        finally:
            admin.execute(f"DROP SCHEMA {name} CASCADE")


@pytest.fixture(params=["sqlite", pytest.param("pg", marks=live), pytest.param("apg", marks=live)])
def backend(request: pytest.FixtureRequest, tmp_path: Path) -> _Backend:
    if request.param == "sqlite":
        return _Backend(SQLiteStore(tmp_path / "ncp.db"))
    from ncp.stores.pgvector import PgvectorStore
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    schema = request.getfixturevalue("pg_schema")
    sync = PgvectorStore(LIVE_DSN, schema=schema)
    sync.write(_chunk("bootstrap", pipeline_id="other"))  # creates the tables
    if request.param == "pg":
        return _Backend(sync)
    return _Backend(AsyncPgvectorStore(LIVE_DSN, schema=schema), asynchronous=True)


def test_keeper_drops_references_to_the_source_merged_into_it(backend: _Backend) -> None:
    backend.call("write", _chunk("loser", TEXT), allow_duplicate=True)
    time.sleep(0.02)
    backend.call("write", _chunk("keeper", TEXT + " today", caused_by="loser"), allow_duplicate=True)

    report = backend.call("consolidate", pipeline_id="p1")
    assert report.merge_log[0]["kept"] == "keeper"
    assert backend.row("keeper")["caused_by"] is None

    # Neither another author nor the original one can take the retired id back.
    for author in ("mallory", "bob"):
        reuse = _chunk("loser", written_by=author, src="agent_inferred", base_trust=0.0)
        assert backend.call("write", reuse, allow_duplicate=True) is False
    assert backend.row("loser") is None
    assert backend.row("keeper")["base_trust"] == pytest.approx(0.8)


def test_keeper_counts_each_dissenter_once(backend: _Backend) -> None:
    writer = backend.store
    if backend.asynchronous:
        from ncp.stores.pgvector import PgvectorStore

        writer = PgvectorStore(LIVE_DSN, schema=writer.schema)
    for i, suffix in enumerate(("one", "two", "three")):
        writer.write(_chunk(f"d{i}", f"{TEXT} {suffix}", base_trust=0.6), allow_duplicate=True)
        writer.record_dissent(f"d{i}", identity_id="mallory")
    writer.record_dissent("d0", identity_id="carol")
    writer.record_dissent("d1")  # anonymous: no dissent_log row

    report = backend.call("consolidate", pipeline_id="p1")
    kept = report.merge_log[0]["kept"]
    assert len(report.merge_log[0]["merged"]) == 2
    assert backend.row(kept)["dissent_count"] == 3  # mallory, carol, anonymous

    writer.record_dissent(kept, identity_id="mallory")
    assert backend.row(kept)["dissent_count"] == 3


def test_merged_dissent_count_leaves_a_single_chunk_unchanged() -> None:
    assert merged_dissent_count({"a": 3}, {"a": {"x"}}) == 3
    assert merged_dissent_count({"a": 0}, {"a": {"gated"}}) == 0
    assert merged_dissent_count({"a": 2, "b": 1}, {}) == 3


@pytest.mark.parametrize("source_first", [True, False])
def test_user_verified_is_never_lowered_by_its_sources(backend: _Backend, source_first: bool) -> None:
    source = _chunk("src", src="agent_inferred", base_trust=0.3)
    human = _chunk("human", src="user_verified", base_trust=0.95, scope="global", caused_by="src")
    for chunk in (source, human) if source_first else (human, source):
        backend.call("write", chunk, allow_duplicate=True)
    row = backend.row("human")
    assert (row["base_trust"], row["scope"]) == (pytest.approx(0.95), "global")


def test_list_outcomes_newest_first_with_filters(backend: _Backend) -> None:
    for i, chunk_ids in enumerate((["a"], ["b"], ["a", "b"])):
        backend.call(
            "record_outcome",
            OutcomeRecord(outcome_id=f"o{i}", chunk_ids=chunk_ids, success=False, created_at=1000.0 + i),
        )

    def ids(**kwargs: Any) -> list[str]:
        return [o.outcome_id for o in backend.call("list_outcomes", **kwargs)]

    assert ids() == ["o2", "o1", "o0"]
    assert ids(chunk_ids=["a"]) == ["o2", "o0"]
    assert ids(limit=1) == ["o2"]
    assert ids(consumed=True) == []


def test_async_store_sync_list_outcomes_is_not_silently_empty() -> None:
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    with pytest.raises(NotImplementedError):
        AsyncPgvectorStore.list_outcomes(object.__new__(AsyncPgvectorStore))


class _ThirdPartyStore(SQLiteStore):
    """A backend written against the earlier ``BaseStore`` signatures."""

    async_query = BaseStore.async_query

    def query(  # type: ignore[override]
        self, text: str, *, k: int = 4, min_score: float = 0.01, layer: str | None = None,
        pipeline_id: str | None = None, scope: str | None = None, zone: str = "working",
        retrieval_mode: str = "hybrid", embedding: list[float] | None = None,
        diversity_limit: int = 2, as_of: float | None = None, allow_embedding: bool = True,
    ) -> list[SubconsciousChunk]:
        return super().query(text, k=k, layer=layer, pipeline_id=pipeline_id)

    def supersede(self, old_chunk_id: str, new_chunk_id: str, *, valid_to: float | None = None) -> bool:  # type: ignore[override]
        return super().supersede(old_chunk_id, new_chunk_id, valid_to=valid_to)


def test_third_party_store_with_old_signatures_still_works(tmp_path: Path) -> None:
    store = _ThirdPartyStore(tmp_path / "ncp.db")
    store.write(_chunk("a", "alpha beta", src="synthesis"))
    assert [c.chunk_id for c in asyncio.run(store.async_query("alpha", pipeline_id="p1"))] == ["a"]
    assert _supersede_override(store) == {}
    assert _supersede_override(SQLiteStore(tmp_path / "other.db")) == {"override_verified": True}


def test_sqlite_caused_by_lookup_uses_an_index_on_old_and_new_databases(tmp_path: Path) -> None:
    path = tmp_path / "ncp.db"
    with SQLiteStore(path)._connect() as conn:
        conn.execute("DROP INDEX idx_chunks_caused_by")  # a database from before the index
    with SQLiteStore(path)._connect() as conn:
        plan = conn.execute(
            "EXPLAIN QUERY PLAN SELECT chunk_id FROM chunks WHERE caused_by = ? AND chunk_id != ?",
            ("x", "x"),
        ).fetchall()
    assert any("idx_chunks_caused_by" in str(row["detail"]) for row in plan)


@live
@pytest.mark.parametrize("existing", [False, True])
def test_migrate_applies_on_fresh_and_existing_schemas(pg_schema: str, existing: bool) -> None:
    from ncp.stores.migrations import MigrationRunner, connect
    from ncp.stores.pgvector import PgvectorStore

    def column_types(conn: Any) -> set[str]:
        return {
            row[0]
            for row in conn.execute(
                "SELECT data_type FROM information_schema.columns WHERE table_schema = %s"
                " AND table_name = 'ncp_outcomes' AND column_name IN ('weight', 'created_at')",
                (pg_schema,),
            ).fetchall()
        }

    if existing:  # tables already created and used by a running store
        PgvectorStore(LIVE_DSN, schema=pg_schema).write(_chunk("existing"))
    with connect(LIVE_DSN) as conn:
        runner = MigrationRunner(conn, schema=pg_schema)
        runner.bootstrap()
        assert {m["version"] for m in runner.apply_all()} >= {22, 23}
        assert column_types(conn) == {"double precision"}
        runner.rollback(26)
        runner.rollback(25)
        runner.rollback(24)
        runner.rollback(23)
        runner.rollback(22)
        assert column_types(conn) == {"real"}
        assert [m["version"] for m in runner.apply_all()] == [22, 23, 24, 25, 26]
        assert column_types(conn) == {"double precision"}


@live
@pytest.mark.parametrize("asynchronous", [False, True])
def test_pgvector_ranking_matches_python_scoring_without_loading_vectors(
    pg_schema: str, asynchronous: bool
) -> None:
    from ncp.stores.pgvector import PgvectorStore
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    rng = random.Random(5)

    def vector() -> list[float]:
        return [rng.random() - 0.5 for _ in range(1536)]

    sync = PgvectorStore(LIVE_DSN, schema=pg_schema)
    stored = {f"v{i}": vector() for i in range(30)}
    for chunk_id, embedding in stored.items():
        sync.write(
            _chunk(chunk_id, f"budget {chunk_id}", written_by=chunk_id, embedding=embedding),
            allow_duplicate=True,
        )
    sync.write(_chunk("plain", "budget plain", written_by="plain"), allow_duplicate=True)
    query_vector = vector()
    store: Any = sync
    if asynchronous:
        store = AsyncPgvectorStore(LIVE_DSN, schema=pg_schema)
    backend = _Backend(store, asynchronous=asynchronous)

    results = backend.call("query", "budget", k=31, pipeline_id="p1", embedding=query_vector)
    assert len(results) == 31
    for chunk in results:
        if chunk.chunk_id == "plain":
            assert chunk.embedding is None
        else:
            assert chunk.embedding == pytest.approx(stored[chunk.chunk_id], abs=1e-6)

    # Equal lexical signal, age and trust: order follows the vector similarity.
    def similarity(chunk_id: str) -> float:
        return float(sync._vector_similarity_score(
            query_embedding=query_vector, row_embedding=stored[chunk_id]
        ) or 0.0)

    ranked = [c.chunk_id for c in results if c.chunk_id != "plain"]
    assert ranked == sorted(stored, key=similarity, reverse=True)

    with sync._connect() as connection:
        rows = sync._load_query_rows(
            connection, layer=None, pipeline_id="p1", scope=None, zone="working",
            with_embedding=False, distance_to=query_vector,
        )
    assert all("embedding" not in row and "vec_distance" in row for row in rows)
