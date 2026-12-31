"""``ncp_get_context`` retrieves for the words of ``query_text`` when it is given."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from ncp.config import load_config
from ncp.mcp.server import MAX_QUERY_TEXT_CHARS, _handle_request, make_handlers
from ncp.stores.sqlite import SQLiteStore
from ncp.types import SubconsciousChunk

PIPELINE = "pipe_query"
WANTED = "The skill cache has to preserve its content across a restart"
OTHER = "Invoices are numbered by region and year"


@pytest.fixture
def store(tmp_path: Path) -> SQLiteStore:
    store = SQLiteStore(tmp_path / "ncp.db")
    for chunk_id, content, trust in (("wanted", WANTED, 0.5), ("other", OTHER, 0.9)):
        store.write(
            SubconsciousChunk(
                chunk_id=chunk_id, content=content, layer="semantic", src="tool_result", written_by=chunk_id,
                pipeline_id=PIPELINE, base_trust=trust,
            )
        )
    return store


def _ask(store: SQLiteStore, **arguments: object) -> dict:
    request = {
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": "ncp_get_context", "arguments": {
            "agent_id": "builder", "role": "build", "task": "fix_skill_cache_to_preserve_content",
            "slot": "review", "intent": "test", "pipeline_id": PIPELINE, "k": 1, **arguments,
        }},
    }
    return json.loads(_handle_request(request, make_handlers(store)))


def _shown(answer: dict) -> list[str]:
    assert "error" not in answer, answer
    return json.loads(answer["result"]["content"][0]["text"])["retrieved_chunk_ids"]


def test_finds_what_the_words_are_about(store: SQLiteStore) -> None:
    # The name of the task matches nothing, so trust and age choose.
    assert _shown(_ask(store)) == ["other"]
    assert _shown(_ask(store, query_text="fix the skill cache to preserve content")) == ["wanted"]


@pytest.mark.parametrize("blank", [None, "", "  \n"])
def test_without_words_the_search_is_for_task_and_slot(store: SQLiteStore, blank: object) -> None:
    assert _shown(_ask(store, task="invoices", query_text=blank)) == ["other"]
    assert _shown(_ask(store, task="skill", query_text=blank)) == ["wanted"]


def test_words_replace_task_and_slot(store: SQLiteStore) -> None:
    assert _shown(_ask(store, task="invoices", slot="region", query_text="skill cache")) == ["wanted"]


def test_more_words_do_not_ask_for_more_tokens(tmp_path: Path, store: SQLiteStore) -> None:
    handler = make_handlers(store, config=load_config(cwd=tmp_path))["ncp_get_context"]
    base = {"agent_id": "a", "role": "build", "task": "t", "slot": "s", "intent": "i", "pipeline_id": PIPELINE}
    without, with_words = handler(base), handler({**base, "query_text": "skill cache " * 50})
    assert without["budget_tokens"] == with_words["budget_tokens"]


def test_words_are_neither_shown_nor_stored(store: SQLiteStore) -> None:
    answer = _ask(store, query_text="skill cache zebra")
    assert "zebra" not in json.dumps(answer)
    assert b"zebra" not in b"".join(p.read_bytes() for p in Path(store.path).parent.iterdir() if p.is_file())


@pytest.mark.parametrize("text", ['"', "-", "a AND (b", "it's a \"quoted\" * NEAR/2 thing", "chunks_fts:x"])
def test_words_are_data_and_not_search_syntax(store: SQLiteStore, text: str) -> None:
    assert len(_shown(_ask(store, query_text=text))) == 1


@pytest.mark.parametrize("bad", [5, ["skill"], "x" * (MAX_QUERY_TEXT_CHARS + 1)])
def test_refuses_what_is_no_text_or_too_long(store: SQLiteStore, bad: object) -> None:
    assert "query_text" in _ask(store, query_text=bad)["error"]["message"]
    assert _shown(_ask(store, query_text="skill " * (MAX_QUERY_TEXT_CHARS // 6))) == ["wanted"]
