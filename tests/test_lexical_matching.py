"""One query matches the same chunks in every store, whatever its case and punctuation."""

from __future__ import annotations

import asyncio
import importlib.util
import os
import sqlite3
import time
from pathlib import Path
from uuid import uuid4

import pytest

from ncp.stores.retrieval import build_lexical_candidates, lexical_query_terms, lexical_words
from ncp.stores.sqlite import SQLiteStore
from ncp.types import SubconsciousChunk

DOCS = [
    "The skill cache has to preserve its content, across a restart.",
    "Fix_payment_bug: the refund is booked twice",
    "A payment has a bug; fix it",
    "See ncp/stores/retrieval.py (build_lexical_candidates)",
    "Café naïve ÜBER Straße",
    "C++ and C# don't match, state-of-the-art",
    "Invoices are numbered by region and year",
    "---",
    "",
]
QUERIES = [
    "content", "Content", "CONTENT,", "(restart)", "keep the Skill Cache's content",
    "fix_payment_bug", "Fix payment bug", "payment-bug", "bug_payment_fix",
    "retrieval.py", "stores/retrieval", "build_lexical_candidates", "candidates build_lexical", "lexical",
    "cafe", "CAFÉ", "über", "uber", "straße", "strasse", "don't", "dont", "c++", "c#", "state-of-the-art", "the-art",
    "-", "--- ,", '"', "- region", "nothing_here", "zebra", "2.0",
]


def _found(query: str) -> set[int]:
    return {i for i, c in enumerate(build_lexical_candidates(query, DOCS)) if c.lexical_signal is not None}


@pytest.mark.parametrize("query", QUERIES)
def test_matches_what_sqlites_index_matches(query: str) -> None:
    db = sqlite3.connect(":memory:")
    db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)")
    db.executemany("INSERT INTO docs(rowid, content) VALUES (?, ?)", list(enumerate(DOCS)))
    # The same query as SQLiteStore._fts_lexical_candidates makes.
    match = " OR ".join('"' + term.replace('"', '""') + '"' for term in sorted(set(query.lower().split())))
    rows = db.execute("SELECT rowid FROM docs WHERE docs MATCH ?", (match,)).fetchall()
    assert _found(query) == {row[0] for row in rows}


def test_case_and_punctuation_do_not_change_the_ranking() -> None:
    plain = [c.lexical_signal for c in build_lexical_candidates("skill cache content", DOCS)]
    assert max(signal or 0.0 for signal in plain) == pytest.approx(1.0)
    for query in ("Skill Cache Content", "SKILL, cache; (content)!"):
        assert [c.lexical_signal for c in build_lexical_candidates(query, DOCS)] == pytest.approx(plain)


def test_a_name_is_a_phrase_and_words_are_not() -> None:
    assert lexical_query_terms("Fix_Payment_Bug now, -") == {"fix payment bug", "now", "-"}
    assert _found("fix_payment_bug") == {1}
    assert _found("fix payment bug") == {1, 2}


def test_blank_query_leaves_every_chunk_in_and_punctuation_none() -> None:
    assert _found(" \n") == set(range(len(DOCS)))
    assert _found("- !") == set()
    assert [c.lexical_signal for c in build_lexical_candidates("a", ["", "-"])] == [None, None]
    assert build_lexical_candidates("a", []) == []
    assert lexical_words("Été, ncp/stores_2.py") == ["ete", "ncp", "stores", "2", "py"]


def _chunks() -> list[SubconsciousChunk]:
    # Trust is highest where the words are not, so that only matching can put the first one on top.
    return [
        SubconsciousChunk(
            chunk_id=f"c{i}", content=text, layer="semantic", src="tool_result", written_by=f"a{i}",
            pipeline_id="p", base_trust=trust, created_at=time.time(),
        )
        for i, (text, trust) in enumerate([(DOCS[0], 0.5), (DOCS[6], 0.9), (DOCS[2], 0.9)])
    ]


QUERY = "Preserve Content!"


def test_sqlite_with_and_without_embeddings(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    for chunk in _chunks():
        store.write(chunk)
    assert [c.chunk_id for c in store.query(QUERY, pipeline_id="p")] == ["c0"]
    # With a query embedding SQLite takes the shared matcher and not its index. No chunk has a vector here.
    assert [c.chunk_id for c in store.query(QUERY, pipeline_id="p", embedding=[1.0, 0.0])] == ["c0"]


live = pytest.mark.skipif(
    os.getenv("NCP_RUN_PGVECTOR_INTEGRATION") != "1" or importlib.util.find_spec("psycopg") is None,
    reason="needs NCP_RUN_PGVECTOR_INTEGRATION=1 and psycopg",
)
DSN = os.getenv("NCP_PGVECTOR_DSN", "postgresql://postgres:postgres@127.0.0.1:5432/ncp")


@live
def test_pgvector_sync() -> None:
    from ncp.stores.pgvector import PgvectorStore

    store = PgvectorStore(DSN, schema=f"ncp_lex_{uuid4().hex[:8]}")
    for chunk in _chunks():
        store.write(chunk)
    assert [c.chunk_id for c in store.query(QUERY, pipeline_id="p")] == ["c0"]
    assert store.query("preserve_content", pipeline_id="p") == []


@live
def test_pgvector_async() -> None:
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    async def run() -> list[str]:
        store = AsyncPgvectorStore(DSN, schema=f"ncp_lex_{uuid4().hex[:8]}")
        try:
            for chunk in _chunks():
                await store.async_write(chunk)
            return [c.chunk_id for c in await store.async_query(QUERY, pipeline_id="p")]
        finally:
            await store.close()

    assert asyncio.run(run()) == ["c0"]
