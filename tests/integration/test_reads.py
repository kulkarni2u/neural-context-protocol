"""PR 3B: every supported read goes through the decision, on every backend.

Readers run in a worker thread in all of these tests, so that a test can
change the world from inside a provider call.
"""

from __future__ import annotations

import os
import time
from datetime import datetime, timedelta, timezone
from functools import partial
from itertools import count as count_from
from pathlib import Path
from typing import Any

import anyio
import pytest

import ncp.api as api
from ncp.adapters.base import BaseAdapter
from ncp.assembler import Assembler
from ncp.config import NCPConfig, load_config
from ncp.consistency import Assumption, Comparison
from ncp.consistency.errors import AccessDenied
from ncp.consistency.impact import WalkLimits
from ncp.consistency.sources import revision_token
from ncp.context_policy import AccessFilter
from ncp.insights.ablation import TrialOutcome
from ncp.insights.consensus import assess_support
from ncp.insights.debt import rank_issues
from ncp.insights.models import InsightScope, PolicyContextError
from ncp.insights.regret import LaterSolution, RetrievalTraceWrapper, TurnSnapshot, missed
from ncp.insights.snapshot import AccessCheckedCache, recheck_access_before_export
from ncp.integration import (
    Findings, ProtectedStore, ReadInterrupted, RevalidationRequired, VisibilityUnavailable, analyze, analyze_async,
)
from ncp.principals import Principal
from ncp.types import BudgetContext, ConsciousBlock, NCPResponse, SubconsciousChunk, TurnRecord, Whisper

from test_visibility import PIPE, _bind, _merge, _snapshot, _visibility

QUERY = "kafka partitions"


def _agent(name: str = "alice", **fields: Any) -> ConsciousBlock:
    return ConsciousBlock(**{
        "agent_id": name, "role": "engineer", "owns": ["kafka"], "must_not": ["billing"], "task": "partitions",
        "slot": "s1", "intent": "size_topic", "pipeline_id": PIPE, **fields,
    })


def _config(d: Any) -> NCPConfig:
    return NCPConfig(values={"memoization": {"enabled": True, "allow_unverified": True}}, project_root=d.project)


class Provider(BaseAdapter):
    """Repeats its context, so a leak into an answer is visible. ``during`` runs inside a call or a stream."""

    ctx_window = 200000

    def __init__(self, *during: Any) -> None:
        self.contexts: list[str] = []
        self.during = list(during)

    def call(self, ncp_context: str, user_turn: str) -> str:
        self.contexts.append(ncp_context)
        self._meanwhile()
        return f"answer from {ncp_context}"

    def stream(self, ncp_context: str, user_turn: str) -> Any:
        self.contexts.append(ncp_context)
        yield "first "
        self._meanwhile()
        yield "second "
        yield "third"

    def _meanwhile(self) -> None:
        if self.during and (step := self.during.pop(0)) is not None:
            anyio.from_thread.run(step)


async def _read(d: Any, function: Any, *args: Any, name: str = "alice", guard: Any = None, **kwargs: Any) -> Any:
    guard = guard or _visibility(d).guard(d.scope(name))
    if d.is_async:
        return await guard.call(function, *args, **kwargs)
    return await anyio.to_thread.run_sync(partial(function, *args, guard=guard, **kwargs))


async def _context(d: Any, name: str = "alice", **fields: Any) -> str:
    return await _read(d, api.get_context, agent=_agent(name, **fields), name=name, query_text=QUERY, config=_config(d), k=4,
                       diversity_limit=9)


async def _run(d: Any, provider: Provider, *, name: str = "alice", turn: str = QUERY, **kwargs: Any) -> Any:
    return await _read(d, api.run, agent=_agent(name), turn=turn, adapter=provider, name=name, config=_config(d),
                       **{"diversity_limit": 9, **kwargs})


def _drain(*, out: list[str], **kwargs: Any) -> None:
    for piece in api.stream(**kwargs):
        out.append(piece)


async def _stream(d: Any, provider: Provider, out: list[str], **kwargs: Any) -> None:
    await _read(d, _drain, agent=_agent(), turn=QUERY, adapter=provider, out=out, config=_config(d),
                **{"diversity_limit": 9, **kwargs})


def _on_store(method: str, *args: Any, guard: Any, **kwargs: Any) -> Any:
    return getattr(guard.store(), method)(*args, **kwargs)


async def _store(d: Any, method: str, *args: Any, name: str = "alice", **kwargs: Any) -> Any:
    return await _read(d, partial(_on_store, method), *args, name=name, **kwargs)


async def _seed(d: Any) -> None:
    _bind(d)
    await d.write("secret", "kafka partitions are SECRET 250")
    await d.write("open", "kafka partitions need OPENLY known brokers")


async def _turn(d: Any, turn_id: str, *chunk_ids: str, pipeline: str = PIPE) -> str:
    await d.raw("log_turn_record", TurnRecord(
        turn_id=turn_id, agent_id="alice", pipeline_id=pipeline, conscious_hash="h", slot="s1", intent="i", task="task",
        result=f"summary of {turn_id}", result_summary=f"summary of {turn_id}", result_full=f"summary of {turn_id}"))
    records = await d.raw("get_chunk_records_by_ids", list(chunk_ids)) if chunk_ids else {}
    if chunk_ids:
        await d.raw("link_turn_chunks", turn_id, list(chunk_ids), relation="retrieved")
        await d.raw("link_turn_sources", turn_id, {
            i: revision_token(record["chunk"]).rpartition("@")[2] for i, record in records.items()})
    return f"r:sub/{turn_id}"


async def _whisper(d: Any, whisper_id: str, payload: Any = "note", **fields: Any) -> None:
    await d.raw("emit_whisper", Whisper(**{
        "whisper_id": whisper_id, "from_agent": "bob", "target": "alice", "whisper_type": "nudge", "payload": payload,
        "confidence": 0.9, "pipeline_id": PIPE, **fields}))


async def _whispers(d: Any) -> set[str]:
    return {w.whisper_id for w in await _store(d, "peek_whispers", agent_id="alice", max_items=9)}


# -- 01 quarantine ---------------------------------------------------------


@pytest.mark.parametrize("warm", [True, False])
def test_no_read_returns_a_held_source_again(deployment, kind, warm) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            await d.write("copy", "kafka partitions SECRET again", raw_ref="secret")
            await d.edge("open", "secret", "supports")
            recent = await _turn(d, "t_old", "secret")
            await d.raw("emit_whisper", Whisper(
                from_agent="bob", target="alice", whisper_type="nudge", payload="look at SECRET", confidence=0.9,
                ref="secret", pipeline_id=PIPE))
            provider = Provider()

            async def everything() -> dict[str, Any]:
                pieces: list[str] = []
                context = await _context(d, recent=[recent])
                whispers = len(await _store(d, "peek_whispers", agent_id="alice"))
                await _run(d, provider)  # acknowledges the whisper, if it was shown
                answer = await _run(d, provider)
                await _stream(d, provider, pieces)  # answered from the memo of the run
                assert len(pieces) == 1
                return {
                    "context": context,
                    "run": answer.content,
                    "stream": pieces[0],
                    "query": [c.chunk_id for c in await _store(d, "query", QUERY, k=5, diversity_limit=9)],
                    "ids": [c.chunk_id for c in await _store(d, "get_chunks_by_ids", ["secret", "copy", "open"])],
                    "edges": len(await _store(d, "get_chunk_edges", ["open"], direction="both")),
                    "recent": await _store(d, "resolve_recent_ref", recent) is not None,
                    "whispers": whispers,
                    "support": assess_support("c", ["secret"], await _snapshot(d)).supporting_count,
                }

            if warm:
                before = await everything()
                assert "SECRET" in before["context"] and "SECRET" in before["run"] and "summary of t_old" in before["context"]
                assert set(before["query"]) == set(before["ids"]) == {"secret", "copy", "open"}
                assert (before["edges"], before["recent"], before["whispers"], before["support"]) == (1, True, 1, 1)
                calls = len(provider.contexts)
                assert (await _run(d, provider)).content == before["run"] and len(provider.contexts) == calls, "memo hit"

            revision = await d.quarantine("secret")
            for _ in range(2):
                held = await everything()
                assert "SECRET" not in repr(held) and "summary of" not in repr(held)
                assert "secret" not in repr(held).replace("SECRET", "")
                assert "OPENLY" in held["context"] and "OPENLY" in held["run"]
                assert held["query"] == held["ids"] == ["open"]
                assert (held["edges"], held["recent"], held["whispers"], held["support"]) == (0, False, 0, 0)

            await d.release("secret", revision)
            after = await everything()
            assert "SECRET" in after["context"] and "SECRET" in after["run"] and after["recent"]
            assert after["whispers"] == (0 if warm else 1), "a hidden whisper is not acknowledged"

    anyio.run(main)


def test_a_dropped_result_is_replaced_within_the_same_budget(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            for n, topic in enumerate(("retention policy days", "consumer lag alert", "leader election broker",
                                       "schema registry avro", "disk throughput limits", "tls certificate rotation")):
                await d.write(f"n{n}", f"kafka partitions {topic}")
            plain = [c.chunk_id for c in await _store(d, "query", QUERY, k=3, diversity_limit=9)]
            assert len(plain) == 3
            await d.quarantine(plain[0])
            # Neither of these is in the list of held ids.
            await d.write(plain[1], "kafka partitions kafka partitions marked", conditions=["status:quarantined"])
            await d.write("late_copy", "kafka partitions kafka partitions copied", raw_ref=plain[0])
            seen = [c.chunk_id for c in await _store(d, "query", QUERY, k=3, diversity_limit=9)]
            assert len(seen) == 3 and not {plain[0], plain[1], "late_copy"} & set(seen)
            assert await _store(d, "query", QUERY, k=3, access_filter=AccessFilter(pipelines=frozenset({"other"}))) == []

    anyio.run(main)


def test_references_to_a_held_chunk_are_removed_from_what_is_returned(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            await d.write("derived", "kafka partitions derived", caused_by="secret", source_refs=["secret", "open"],
                          conditions=["claim_id:secret", "dissent_from:secret", "key:open", "status:final"])
            await d.quarantine("secret")
            for chunk in (*await _store(d, "query", "derived", k=5), *await _store(d, "get_chunks_by_ids", ["derived"])):
                assert "secret" not in chunk.model_dump_json()
            [chunk] = await _store(d, "get_chunks_by_ids", ["derived"])
            assert chunk.source_refs == ["open"] and chunk.conditions == ["key:open", "status:final"]
            assert "secret" not in await _context(d)

    anyio.run(main)


# -- 02 isolation ----------------------------------------------------------


def test_memos_and_identities_are_not_shared(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            d.grant("carol", pipelines=(PIPE, "side"))
            await d.write("global", "kafka partitions known GLOBALLY", scope="global", pipeline_id=None)
            await d.write("aside", "kafka partitions ASIDE", pipeline_id="side")
            provider = Provider()
            await _run(d, provider)
            await _run(d, provider)
            assert len(provider.contexts) == 1
            await _run(d, provider, name="bob")
            assert len(provider.contexts) == 2, "the same question by somebody else is a new call"
            carol = await _context(d, "carol")
            assert "GLOBALLY" in carol and "ASIDE" not in carol, "only the pipeline that was asked for"

            foreign = await _turn(d, "t_side", "aside", pipeline="side")
            assert await _store(d, "resolve_recent_ref", foreign, name="carol") is None
            unlinked = await _turn(d, "t_unlinked")
            assert await _store(d, "resolve_recent_ref", unlinked) is None, "it cannot be checked"

            guard = _visibility(d).guard(d.scope())
            with pytest.raises(AccessDenied):
                await _read(d, api.get_context, agent=_agent("bob"), guard=guard, config=_config(d))
            with pytest.raises(PolicyContextError):
                await _read(d, api.get_context, agent=_agent(pipeline_id="side"), guard=guard, config=_config(d))
            assert "OPENLY" in await _context(d, pipeline_id=None)

    anyio.run(main)


# -- changes while an answer is made ---------------------------------------


def test_run_starts_again_once(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            await d.write("third", "kafka partitions THIRD thing")
            provider = Provider(partial(d.quarantine, "secret"))
            answer = await _run(d, provider)
            assert len(provider.contexts) == 2 and "SECRET" in provider.contexts[0]
            assert "SECRET" not in answer.content and "OPENLY" in answer.content
            assert "SECRET" not in (await _run(d, provider)).content

            again = Provider(partial(d.quarantine, "open"), partial(d.quarantine, "third"))
            with pytest.raises(ReadInterrupted) as refused:
                await _run(d, again, turn="other kafka partitions question")
            assert len(again.contexts) == 2 and refused.value.code == "read_interrupted"
            assert "third" not in str(refused.value) and "held" not in str(refused.value)

    anyio.run(main)


def test_a_stream_stops_and_leaves_nothing_behind(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            provider = Provider(partial(d.quarantine, "secret"))
            pieces: list[str] = []
            with pytest.raises(ReadInterrupted):
                await _stream(d, provider, pieces)
            assert pieces == ["first "], "what was delivered cannot be recalled, but nothing follows it"
            pieces.clear()
            await _stream(d, provider, pieces)
            assert pieces == ["first ", "second ", "third"], "the interrupted answer was not kept for reuse"
            assert "SECRET" not in provider.contexts[-1]

            # Something else that is held does not concern this answer.
            await d.write("unrelated", "nothing about it")
            pieces.clear()
            await _read(d, _drain, agent=_agent(), turn="another question", query_text="kafka brokers", out=pieces,
                        adapter=Provider(partial(d.quarantine, "unrelated")), config=_config(d))
            assert pieces == ["first ", "second ", "third"]

    anyio.run(main)


def test_sections_are_checked_one_by_one(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            guard = _visibility(d).guard(d.scope())
            sections = Assembler(guard=guard, config=_config(d)).assemble_incremental(
                conscious=_agent(), budget=BudgetContext(), query_text=QUERY)
            assert next(sections)[0] == "conscious"
            await d.quarantine("secret")
            with pytest.raises(ReadInterrupted):
                next(sections)
            with pytest.raises(ValueError):
                Assembler(guard=guard, ontology=object())  # type: ignore[arg-type]
            with pytest.raises(ValueError):
                Assembler()

    anyio.run(main)


# -- what an answer rests on -----------------------------------------------


def test_whispers_that_name_something_hidden_stay_queued(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            await d.write("aside", "kafka partitions ASIDE", pipeline_id="side")
            await _turn(d, "t_secret", "secret")
            await _turn(d, "t_open", "open")

            def result(**fields: Any) -> dict[str, Any]:
                return {"payload": {"status": "succeeded", "summary": "done", **fields}, "whisper_type": "result",
                        "task_id": "t"}

            await _whisper(d, "chunk", **result(result_chunk_ids=["open", "secret"]))
            await _whisper(d, "foreign", **result(result_chunk_ids=["aside"]))
            await _whisper(d, "turn", **result(turn_id="t_secret"))
            await _whisper(d, "turn_ref", ref="r:sub/t_secret")
            await _whisper(d, "fine", ref="r:sub/t_open")
            await _whisper(d, "also_fine", **result(result_chunk_ids=["open"], turn_id="t_open"))
            assert await _whispers(d) == {"chunk", "turn", "turn_ref", "fine", "also_fine"}
            await d.quarantine("secret")
            assert await _whispers(d) == {"fine", "also_fine"}
            assert "secret" not in await _context(d)

    anyio.run(main)


@pytest.mark.parametrize("through", ["recent", "whisper", "result"])
@pytest.mark.parametrize("streamed", [False, True])
def test_an_answer_is_tied_to_the_sources_of_the_turns_it_was_shown(deployment, kind, through, streamed) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            earlier = await _turn(d, "t_old", "secret")
            if through == "whisper":
                await _whisper(d, "w", ref=earlier)
            elif through == "result":
                await _whisper(d, "w", {"status": "succeeded", "summary": "SECRET 250", "turn_id": "t_old"},
                               whisper_type="result", task_id="t")
            options = {"agent": _agent(recent=[earlier] if through == "recent" else []), "turn": "brokers",
                       "adapter": Provider(), "config": _config(d), "k": 2 if through == "recent" else 1, "query_text": "known brokers"}
            if streamed:
                await _read(d, _drain, out=[], **options)
            else:
                await _read(d, api.run, **options)
            [answer] = [t.turn_id for t in await d.raw("recent_turns", pipeline_id=PIPE, limit=9) if t.turn_id != "t_old"]
            assert set((await d.raw("get_turn_sources", [answer]))[answer]) == {"secret", "open"}
            assert await _store(d, "resolve_recent_ref", f"r:sub/{answer}") is not None
            await d.quarantine("secret")
            assert await _store(d, "resolve_recent_ref", f"r:sub/{answer}") is None

    anyio.run(main)


def test_a_turn_stays_hidden_when_its_source_is_deleted_or_corrected(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            deleted, corrected = await _turn(d, "t_deleted", "secret", "open"), await _turn(d, "t_corrected", "open")

            async def readable(ref: str) -> bool:
                return await _store(d, "resolve_recent_ref", ref) is not None

            assert await readable(deleted) and await readable(corrected)
            revision = await d.quarantine("open")
            await d.write("open", "kafka partitions CORRECTED")
            await d.release("open", revision)
            assert "CORRECTED" in await _context(d) and not await readable(corrected)

            deleted = await _turn(d, "t_deleted", "secret", "open")
            assert await readable(deleted), "posted again with what it rests on now"
            await d.quarantine("secret")
            if d.is_async:  # the async store has no forget of its own; this is what the sync one does
                import psycopg

                with psycopg.connect(d.store.dsn, autocommit=True) as connection:
                    for table in ("chunks", "turn_chunks"):
                        connection.execute(
                            f"DELETE FROM {d.store.schema}.{d.store.table_prefix}{table} WHERE chunk_id='secret'")
            else:
                d.store.forget(chunk_ids=["secret"])
            assert not await readable(deleted)
            await d.raw("log_turn_record", TurnRecord(
                turn_id="t_corrected", agent_id="alice", pipeline_id=PIPE, task="t", slot="s", result="other",
                result_full="other"))
            assert await d.raw("get_turn_sources", ["t_corrected"]) == {}, "another text, other sources"

    anyio.run(main)


def test_a_turn_that_is_replaced_while_it_is_read_is_not_paired_with_its_new_sources(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            earlier = await _turn(d, "t_old", "secret")
            await d.quarantine("secret")
            real, races = d.store.resolve_recent_ref, [partial(_turn, d, "t_old", "open")]

            def read(ref: str) -> Any:
                record = real(ref)
                if races:
                    anyio.from_thread.run(races.pop())
                return record

            monkeypatch.setattr(d.store, "resolve_recent_ref", read)
            assert await _store(d, "resolve_recent_ref", earlier) is None, "the old text, which rests on a held chunk"
            assert await _store(d, "resolve_recent_ref", earlier) is not None, "the new one"

    anyio.run(main)


@pytest.mark.parametrize("how", ["superseded", "expired"])
def test_a_turn_made_from_an_outdated_source_is_not_used(deployment, kind, how) -> None:
    """The revision stays the same, so only the source's own state shows it."""
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            await d.write("old", "zookeeper OLDVALUE", expiry=d.clock.now() + 60)
            earlier = await _turn(d, "t_old", "old")
            await _whisper(d, "w", ref=earlier)
            assert "summary of t_old" in await _context(d, recent=[earlier]) and await _whispers(d) == {"w"}
            if how == "expired":
                d.clock.advance(61)
            else:
                await d.write("new", "zookeeper NEWVALUE")
                await d.raw("supersede", "old", "new")
            assert "summary of t_old" not in await _context(d, recent=[earlier]) and await _whispers(d) == set()
            provider = Provider()
            await _read(d, api.run, agent=_agent(recent=[earlier]), turn=QUERY, adapter=provider, config=_config(d))
            assert provider.contexts and "summary of t_old" not in provider.contexts[0]

    anyio.run(main)


def test_a_turn_replaced_after_its_text_was_read_is_noticed(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            await d.write("other", "zookeeper note")
            earlier = await _turn(d, "t_old", "other")

            def read(*, guard: Any) -> tuple[Any, Any]:
                assembler = Assembler(guard=guard, config=_config(d))
                shown = assembler.assemble(
                    conscious=_agent(recent=[earlier]), budget=BudgetContext(), query_text=QUERY)
                before = assembler.store.basis_of(shown)
                anyio.from_thread.run(partial(_turn, d, "t_old", "open"))
                return before, assembler.store.basis_of(shown)

            before, after = await _read(d, read)
            assert before is not None and after is None, "the text shown is that of the old turn"

    anyio.run(main)


def test_what_a_turn_fetched_counts_in_the_version_it_was_given(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            for name in ("same", "changed", "twice"):
                await d.write(name, f"zookeeper {name} OLD")

            async def rewrite(name: str) -> None:
                await d.write(name, f"zookeeper {name} NEW")

            def post(turn_id: str, *fetched: str, change: str | None = None, also: str = "same", guard: Any) -> Any:
                store = guard.store()
                for chunk_id in fetched:
                    store.get_chunks_by_ids([chunk_id])
                if change is not None:
                    anyio.from_thread.run(rewrite, change)
                    if change == "twice":
                        store.get_chunks_by_ids([change])
                store.log_turn_record(TurnRecord(
                    turn_id=turn_id, agent_id="alice", pipeline_id=PIPE, slot="s1", task="task", result="r", result_full="r"))
                store.record_sources(turn_id, {}, retrieved=[*fetched, also])
                return store.resolve_recent_ref(f"r:sub/{turn_id}")

            assert await _read(d, partial(post, "t1", "same")) is not None
            assert await _read(d, partial(post, "t2", "same", "changed", change="changed")) is None
            assert await _read(d, partial(post, "t3", "same", "twice", change="twice")) is None
            assert await _read(d, partial(post, "t4", "same", also="open")) is None, "this store did not return it, so which version?"
            sources = await d.raw("get_turn_sources", ["t1", "t2", "t3", "t4"])
            assert set(sources) == {"t1", "t2"}, "nothing is recorded for the other two"

    anyio.run(main)


def test_a_turn_posted_by_hand_needs_the_sources_of_its_context(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            earlier = await _turn(d, "t_old", "secret")
            guard = _visibility(d).guard(d.scope())
            assembler = Assembler(guard=guard, config=_config(d))
            agent = _agent(recent=[earlier])
            shown = assembler.assemble(conscious=agent, budget=BudgetContext(), query_text="known brokers", k=2)
            assert shown.stored_evidence_ids() == ["open"] and set(shown.sources or ()) == {"open", "secret"}

            def post(turn_id: str, **fields: Any) -> bool:
                response = NCPResponse(content="text", turn_id=turn_id, pipeline_id=PIPE, model="m", input_tokens=1,
                                       output_tokens=1, cost_usd=0.0, latency_ms=1)
                assembler.post_turn(conscious=agent, response=response, result_summary="s", result_full="text",
                                    retrieved_chunk_ids=shown.stored_evidence_ids(), **fields)
                return guard.store().resolve_recent_ref(f"r:sub/{turn_id}") is not None

            assert not post("unknown")
            note = SubconsciousChunk(chunk_id="note", layer="semantic", content="a note about it", src="agent_inferred",
                                     written_by="alice", pipeline_id=PIPE)
            assert post("known", sources=shown.sources, memory_chunks=[note])
            assert set(d.store.get_turn_sources(["known"])["known"]) == {"open", "secret", "note"}
            await d.quarantine("note")
            assert guard.store().resolve_recent_ref("r:sub/known") is None
            assert not post("too_late", sources=shown.sources, memory_chunks=[note.model_copy(update={"content": "new"})])

    anyio.run(main)


def test_what_is_hidden_takes_no_place(deployment, kind) -> None:
    """However many hidden whispers, edges or marked chunks come first."""
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            await d.write("held", "zookeeper")
            await d.quarantine("held")
            for n in range(210):
                await _whisper(d, f"hidden{n:03}", ref="held", confidence=0.99)
            await _whisper(d, "good", ref="open")
            assert await _whispers(d) == {"good"}
            assert len(await d.raw("peek_whispers", agent_id="alice", pipeline_id=PIPE, max_items=999)) == 211

            await d.edge("open", "secret", "caused_by")
            for n in range(45):
                await d.write(f"m{n}", f"kafka partitions kafka partitions {n}", conditions=["status:quarantined"],
                              base_trust=1.0)
                await d.edge("open", f"m{n}", "caused_by")
            for k, expected in ((1, 1), (2, 2)):
                found = await _store(d, "query", "kafka partitions", k=k, diversity_limit=99)
                assert len(found) == expected and {c.chunk_id for c in found} <= {"open", "secret"}
            edges = await _store(d, "get_chunk_edges", ["open"], limit=1)
            assert [e.dst_chunk_id for e in edges] == ["secret"]
            await d.write("third", "zookeeper")
            await d.edge("open", "third", "caused_by")
            assert len(await _store(d, "get_chunk_edges", ["open"], limit=1)) == 1
            assert len(await _store(d, "get_chunk_edges", ["open"])) == 2

    anyio.run(main)


def test_marked_chunks_of_one_author_are_left_out_in_a_few_queries(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            for n in range(200):
                await d.write(f"m{n}", f"kafka partitions kafka partitions {n}", conditions=["status:quarantined"],
                              base_trust=1.0)
            asked: list[int] = []
            real = d.store.query
            monkeypatch.setattr(d.store, "query", lambda text, **o: asked.append(o["k"]) or real(text, **o))
            found = await _store(d, "query", "kafka partitions", k=2)
            assert {c.chunk_id for c in found} == {"open", "secret"}
            assert len(asked) < 9 and asked[-1] == 2

    anyio.run(main)


def test_a_memo_is_checked_by_itself(deployment, kind) -> None:
    """The key of a memo changes with its evidence; this looks only at what ``peek_memo`` does."""
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            await d.write("keeper", "kafka partitions keeper")
            memos = {"held": ["open", "secret"], "fine": ["open"], "none": [], "missing": ["open", "nothing"],
                     "merged": ["copy"], "old": ["former"]}
            await d.write("copy", "kafka partitions copy")
            await d.write("former", "kafka partitions former")
            for name, sources in memos.items():
                await d.raw("record_memo", signature=name, task="t", chunk_ids=sources, result_summary=name,
                            output_tokens_est=1)

            async def usable() -> set[str]:
                return {name for name in memos if await _store(d, "peek_memo", name) is not None}

            assert await usable() == {"held", "fine", "merged", "old"}
            await d.quarantine("secret")
            await _merge(d, "copy", "keeper")
            await d.write("latest", "kafka partitions latest", supersedes="former")
            await d.raw("supersede", "former", "latest")
            assert await usable() == {"fine"}

    anyio.run(main)


def test_memos_differ_by_principal_and_by_filter(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            # The same agent, twice.
            d.directory.grant("team", Principal("second", "alice", frozenset({PIPE}), frozenset()))
            narrow = AccessFilter(min_trust=0.1)
            provider = Provider()
            guards = [_visibility(d).guard(d.scope()), _visibility(d).guard(d.scope("second")),
                      _visibility(d).guard(d.scope(), access_filter=narrow)]
            for calls, guard in enumerate(guards, 1):
                for _ in range(2):
                    await _read(d, api.run, agent=_agent(), turn=QUERY, adapter=provider, guard=guard, config=_config(d))
                assert len(provider.contexts) == calls

    anyio.run(main)


def test_a_context_is_assembled_again_if_a_hold_comes_in_between(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            await d.write("third", "kafka partitions THIRD thing")
            real = Assembler._assemble
            holds = ["secret"]

            def assemble(self: Any, **kwargs: Any) -> Any:
                result = real(self, **kwargs)
                result.evicted_high_relevance.append(("third", 0.9))
                if holds:
                    anyio.from_thread.run(d.quarantine, holds.pop(0))
                return result

            monkeypatch.setattr(Assembler, "_assemble", assemble)
            assert "SECRET" not in await _context(d)
            holds.extend(["open", "third"])
            with pytest.raises(ReadInterrupted):
                await _context(d)

            def whole(*, guard: Any) -> Any:
                return Assembler(guard=guard, config=_config(d)).assemble(
                    conscious=_agent(), budget=BudgetContext(), query_text=QUERY)

            assert (await _read(d, whole)).evicted_high_relevance == [], "nor is a held chunk named as left out"

    anyio.run(main)


@pytest.mark.parametrize("streamed", [False, True])
def test_a_memo_hit_is_checked_again_before_it_is_delivered(deployment, monkeypatch, streamed) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            await _run(d, Provider())
            real = ProtectedStore.peek_memo

            def peek(self: Any, signature: str) -> Any:
                memo = real(self, signature)
                if memo is not None:
                    anyio.from_thread.run(d.quarantine, "secret")
                return memo

            monkeypatch.setattr(ProtectedStore, "peek_memo", peek)
            pieces: list[str] = []
            if streamed:
                with pytest.raises(ReadInterrupted):
                    await _stream(d, Provider(), pieces)
                assert pieces == []
            else:
                assert "SECRET" not in (await _run(d, Provider())).content

    anyio.run(main)


def test_a_discarded_call_is_billed_whatever_ended_it(deployment, tmp_path: Path) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)

            async def lose() -> None:
                os.replace(d.state.path, tmp_path / "away.db")

            async def revoke() -> None:
                d.directory.revoke("team", "alice")

            for step, error in ((lose, VisibilityUnavailable), (revoke, AccessDenied)):
                before = d.store.cost_summary(pipeline_id=PIPE)
                with pytest.raises(error):
                    await _run(d, Provider(step), turn=f"kafka partitions {step.__name__}")
                assert d.store.cost_summary(pipeline_id=PIPE) != before
                if step is lose:
                    os.replace(tmp_path / "away.db", d.state.path)

    anyio.run(main)


def test_a_principal_without_an_agent_is_its_own_agent(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            d.directory.grant("team", Principal("service", None, None, frozenset()))
            assert "OPENLY" in await _context(d, "service")
            guard = _visibility(d).guard(d.scope("service"))
            with pytest.raises(AccessDenied):
                await _read(d, api.get_context, agent=_agent("bob"), guard=guard, config=_config(d))

    anyio.run(main)


def test_findings_keep_to_a_narrower_filter(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            await d.quarantine("secret")
            visibility = _visibility(d)
            assert [f.cause_id for f in visibility.guard(d.scope("rita")).findings().items] == ["secret"]
            assert visibility.guard(d.scope("rita"), access_filter=AccessFilter(min_trust=0.95)).findings().items == ()

    anyio.run(main)


@pytest.mark.parametrize("change", ["rewrite", "supersede", "expire", "earlier_turn", "task", "task_expired", "unrelated"])
def test_a_stream_stops_before_the_next_piece_when_its_basis_changes(deployment, kind, change) -> None:
    """Grants and holds stay as they are here; only the evidence or the contract changes (review finding P3B-01)."""
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("topic", "kafka partitions are 250", expiry=d.clock.now() + 600)
            await d.write("old_basis", "consumer lag was 7")
            await d.write("elsewhere", "unrelated payroll note")
            earlier = await _turn(d, "t_old", "old_basis")
            lifetime = 60 if change == "task_expired" else 3600
            await d.do("alice", "register", "size", [Assumption("lag", "elsewhere")], d.clock.now() + lifetime)

            async def happens() -> None:
                if change == "rewrite":
                    await d.write("topic", "kafka partitions are 500", expiry=d.clock.now() + 600)
                elif change == "supersede":
                    await d.write("newer", "kafka partitions are 500")
                    await d.raw("supersede", "topic", "newer")
                elif change == "expire":
                    d.clock.advance(601)
                elif change == "earlier_turn":
                    await d.raw("supersede", "old_basis", "elsewhere")
                elif change == "task":
                    await d.write("elsewhere", "unrelated payroll note, corrected")
                elif change == "task_expired":
                    d.clock.advance(61)
                else:
                    await d.write("stranger", "nobody asked for this")
                    await d.write("stranger", "nobody asked for this, corrected")

            memos: list[str] = []
            name = "async_record_memo" if d.is_async else "record_memo"
            record = getattr(d.store, name)
            setattr(d.store, name, lambda **memo: (memos.append(memo["signature"]), record(**memo))[1])
            pieces: list[str] = []
            options = {"agent": _agent(recent=[earlier]), "turn": QUERY, "config": _config(d), "k": 2, "task_id": "size"}
            provider = Provider(happens)
            if change == "unrelated":
                await _read(d, _drain, out=pieces, adapter=provider, **options)
                assert pieces == ["first ", "second ", "third"] and len(memos) == 1
                return
            with pytest.raises(ReadInterrupted):
                await _read(d, _drain, out=pieces, adapter=provider, **options)
            assert "250" in provider.contexts[0] and "summary of t_old" in provider.contexts[0]
            assert "payroll" not in provider.contexts[0], "the task depends on something the context does not show"
            assert pieces == ["first "] and memos == []
            assert [t.turn_id for t in await d.raw("recent_turns", pipeline_id=PIPE, limit=9)] == ["t_old"]

    anyio.run(main)


def test_a_stream_notices_a_change_that_only_its_policy_or_a_whisper_makes_relevant(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("topic", "kafka partitions are 250", base_trust=0.9)
            await d.write("named", "something else entirely", base_trust=0.9)
            await _whisper(d, "w", ref="named")
            strict = load_config(cwd=d.project, env={})
            strict.values["context_policies"] = {"strict": {"version": 1, "access": {"min_trust": 0.8}}}
            for chunk_id, content, trust in (
                ("topic", "kafka partitions are 250", 0.3),  # the same text, but no longer good enough
                ("named", "something else, corrected", 0.9),
            ):
                pieces: list[str] = []
                change = partial(d.write, chunk_id, content, base_trust=trust)
                with pytest.raises(ReadInterrupted):
                    await _read(d, _drain, agent=_agent(), turn=QUERY, out=pieces, adapter=Provider(change), k=1,
                                config=strict, context_policy="strict")
                assert pieces == ["first "]
                await d.write("topic", "kafka partitions are 250", base_trust=0.9)

    anyio.run(main)


def test_a_context_that_is_cut_down_afterwards_keeps_its_sources(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)

            def cut(*, guard: Any) -> tuple[Any, Any]:
                assembler = Assembler(guard=guard, config=_config(d))
                whole = assembler.assemble(conscious=_agent(), budget=BudgetContext(), query_text=QUERY)
                return whole, assembler.refit(whole, budget=BudgetContext(), max_tokens=60, query_text=QUERY)

            whole, less = await _read(d, cut)
            assert len(less.chunks) < len(whole.chunks) and less.sources == whole.sources and whole.sources

    anyio.run(main)


def test_a_context_as_of_an_earlier_time_is_judged_at_that_time(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            now = d.clock.now()
            await d.write("topic", "kafka partitions were 250", valid_from=now - 100, valid_to=now + 50)

            def assemble(*, guard: Any) -> Any:
                return Assembler(guard=guard, config=_config(d)).assemble(
                    conscious=_agent(), budget=BudgetContext(), query_text=QUERY, as_of=now + 10)

            d.clock.advance(60)  # no longer valid now, but it was then
            assert (await _read(d, assemble)).stored_evidence_ids() == ["topic"]

    anyio.run(main)


def test_a_stricter_filter_applies_to_everything_a_context_shows(deployment, kind) -> None:
    """References, whispers and earlier turns follow the same filter as the chunks (as P3A-01 for snapshots)."""
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("weak", "kafka partitions are maybe 250", base_trust=0.1)
            await d.write("strong", "kafka partitions are 250", base_trust=0.9, source_refs=["weak"], raw_ref="weak")
            earlier = await _turn(d, "t_old", "weak")
            await _whisper(d, "w", ref="weak")

            def assemble(*, guard: Any, access_filter: AccessFilter | None = None) -> Any:
                return Assembler(guard=guard, access_filter=access_filter, config=_config(d)).assemble(
                    conscious=_agent(recent=[earlier]), budget=BudgetContext(), query_text=QUERY, k=4)

            everything = await _read(d, assemble)
            assert set(everything.sources) == {"weak", "strong"} and len(everything.whispers) == 1
            strict = await _read(d, assemble, access_filter=AccessFilter(min_trust=0.8))
            assert set(strict.sources) == {"strong"} and strict.whispers == []
            assert "summary of t_old" not in strict.context
            assert "weak" not in strict.context and "weak" not in "".join(c.model_dump_json() for c in strict.chunks)

    anyio.run(main)


@pytest.mark.parametrize("change", ["rewrite", "supersede"])
def test_an_answer_is_not_tied_to_a_revision_its_context_did_not_show(deployment, monkeypatch, change) -> None:
    """The text was read, then changed, and only then were the sources noted down."""
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            await d.write("topic", "kafka partitions are 250")
            await d.write("newer", "kafka brokers: 3")
            real, times = Assembler._assemble, []

            def then_change(self: Any, **kwargs: Any) -> Any:
                result = real(self, **kwargs)
                if not times:
                    times.append(1)
                    if change == "rewrite":
                        anyio.from_thread.run(partial(d.write, "topic", "kafka partitions are 500"))
                    else:
                        anyio.from_thread.run(partial(d.raw, "supersede", "topic", "newer"))
                return result

            monkeypatch.setattr(Assembler, "_assemble", then_change)
            shown = await _context(d)
            assert "250" not in shown and "brokers" in shown, "assembled once more, from what is there now"

    anyio.run(main)


# -- 03 change -------------------------------------------------------------


def test_partitions_change_from_250_to_500_during_a_task(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("topic", {"partitions": 250}, conditions=["key:partitions"])
            await d.write("other", "brokers: there are 3 brokers", base_trust=0.95)
            old = await d.do("alice", "source", "topic")
            sized = await d.do("alice", "register", "size_consumers", [
                Assumption("partitions", "topic", Comparison("eq", "partitions", 250))], d.clock.now() + 3600)
            await d.do("alice", "register", "count_brokers", [Assumption("b", "other")], d.clock.now() + 3600)
            provider = Provider()
            await _run(d, provider, task_id="size_consumers", turn="size kafka consumers")
            await _run(d, provider, task_id="count_brokers", turn="brokers", k=1)
            assert len(provider.contexts) == 2

            async def grow() -> None:
                await d.write("topic", {"partitions": 500}, conditions=["key:partitions"])
                fresh = await d.do("alice", "source", "topic")
                await d.do("alice", "ingest", "change-1", "topic", old.revision, fresh.revision)

            during = Provider(grow)
            with pytest.raises(RevalidationRequired) as stale:
                await _run(d, during, task_id="size_consumers", turn="size kafka consumers now")
            assert len(during.contexts) == 1, "the first answer was thrown away and no second one was started"
            assert stale.value.validation.requires_revalidation

            with pytest.raises(RevalidationRequired):
                await _run(d, provider, task_id="size_consumers", turn="size kafka consumers")
            await _run(d, provider, task_id="count_brokers", turn="brokers", k=1)
            assert len(provider.contexts) == 2, "the unrelated task still reuses its answer"

            guard = _visibility(d).guard(d.scope())
            report = rank_issues(await _snapshot(d), findings=await _read_findings(d, guard))
            impact = [i for i in report if i.category == "unresolved_impact"]
            assert [(i.cause_id, i.affected_tasks) for i in impact] == [("topic", ("size_consumers",))], "one warning"
            assert not [i for i in rank_issues(await _snapshot(d, "bob"), findings=await _read_findings(
                d, _visibility(d).guard(d.scope("bob")))) if i.category == "unresolved_impact"]

            # Only a new contract, checked against the new value, lets the work go on.
            await d.do("alice", "retire", sized.contract_id, stale.value.validation.revision, "resized")
            await d.do("alice", "register", "size_consumers", [
                Assumption("partitions", "topic", Comparison("eq", "partitions", 500))], d.clock.now() + 3600)
            assert "500" in (await _run(d, provider, task_id="size_consumers", turn="size kafka consumers")).content
            assert not [i for i in rank_issues(await _snapshot(d), findings=await _read_findings(d, guard))
                        if i.category == "unresolved_impact"]
            with pytest.raises(RevalidationRequired):
                await _run(d, provider, task_id="never_registered")

    anyio.run(main)


async def _read_findings(d: Any, guard: Any) -> Any:
    return await guard.findings() if d.is_async else guard.findings()


# -- context debt ----------------------------------------------------------


def test_open_holds_are_debt_for_reviewers_only(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            for task in ("one", "two"):
                await d.do("alice", "register", task, [Assumption("s", "secret")], d.clock.now() + 3600)
            revision = await d.quarantine("secret")

            async def debt(name: str) -> Any:
                findings = await _read_findings(d, _visibility(d).guard(d.scope(name)))
                return rank_issues(await _snapshot(d, name), findings=findings)

            [hold] = [i for i in await debt("rita") if i.category in ("open_hold", "unresolved_impact")]
            assert (hold.cause_id, hold.affected_tasks, hold.score) == ("secret", ("one", "two"), 9.0)
            assert hold.next_check.action == "review_hold"
            assert "SECRET" not in str((await debt("rita")).to_dict())
            for name in ("alice", "bob"):
                report = str((await debt(name)).to_dict())
                assert "secret" not in report and "hold" not in report
            await d.release("secret", revision)
            assert not [i for i in await debt("rita") if i.category == "open_hold"], "closing it removes it"
            with pytest.raises(PolicyContextError):
                rank_issues(await _snapshot(d, "rita"), findings=Findings("elsewhere", "rita"))
            for_rita = await _read_findings(d, _visibility(d).guard(d.scope("rita")))
            with pytest.raises(PolicyContextError):
                rank_issues(await _snapshot(d, "bob"), findings=for_rita)

    anyio.run(main)


def test_an_unfinished_impact_walk_is_reported_apart(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            guard = _visibility(d).guard(d.scope())
            assert guard.findings().walks_complete
            old = (await d.do("alice", "source", "secret")).revision
            await d.do("alice", "add_dependency", "secret", "open", required=True, justification="uses it")
            for n in range(4):
                await d.write(f"dep{n}", f"dep {n}")
                await d.do("alice", "add_dependency", "open", f"dep{n}", required=True, justification="uses it")
            await d.write("secret", "kafka partitions SECRET 500")
            new = (await d.do("alice", "source", "secret")).revision
            await d.do("alice", "ingest", "change-1", "secret", old, new, limits=WalkLimits(max_nodes=1))
            report = rank_issues(await _snapshot(d), findings=guard.findings())
            assert [(i.item_id, i.status) for i in report.incomplete_coverage if i.item_id == "impact_walk"] == [
                ("impact_walk", "incomplete_walk")]
            await d.do("alice", "resume", "change-1")
            assert guard.findings().walks_complete

    anyio.run(main)


# -- 04 replay -------------------------------------------------------------


class Runner:
    def __init__(self, during: Any = None) -> None:
        self.calls = 0
        self.during = during

    def __call__(self, items: Any, **_: Any) -> TrialOutcome:
        self.calls += 1
        if self.during is not None:
            during, self.during = self.during, None
            anyio.from_thread.run(during)
        good = any(item.item_id == "candidate" for item in items)
        return TrialOutcome(quality=0.9 if good else 0.2, tokens=50)


def _record(chunks: list[SubconsciousChunk], principal: str | None = "alice") -> TurnSnapshot:
    scope = InsightScope(scope_id=PIPE, policy_revision="p1", principal_id=principal, visible_pipelines=(PIPE,),
                         as_of=datetime.now(timezone.utc) + timedelta(seconds=1),
                         access_filter=AccessFilter(allowed_src=frozenset({"tool_result", "synthesis", "user_verified"})))
    return RetrievalTraceWrapper(scope).capture(
        turn_id="t1", task_id="task", task_class="analysis", model_family="m", budget_tokens=1000,
        candidates=chunks, selected_ids=["base"], stage_reasons={"candidate": ("rank", "below_cutoff")},
        with_revisions=True)


def test_replay_needs_current_authorization(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            for name in ("base", "candidate", "bystander", "injected"):
                await d.write(name, f"kafka partitions {name}", base_trust=0.9)
            records = await d.raw("get_chunk_records_by_ids", ["base", "candidate", "bystander", "injected"])
            chunks = {name: record["chunk"] for name, record in records.items()}
            turn = _record([chunks["base"], chunks["candidate"], chunks["bystander"]])
            digest = turn.trace_digest()
            later = LaterSolution(candidate_id="candidate", observed_at=turn.as_of, pipeline_id=PIPE)

            async def replay(snapshot: Any = turn, solution: Any = later, *, name: str = "alice", runner: Any = None,
                             trace: str | None = digest, **kwargs: Any) -> tuple[Any, int]:
                runner = runner or Runner()
                result = await _read(d, missed, snapshot, solution, runner, name=name, trace_digest=trace, **kwargs)
                return result, runner.calls

            result, calls = await replay()
            assert result.claimed_saving and calls == 2 and result.exclusion_stage == "rank"
            stored = TurnSnapshot.model_validate_json(turn.model_dump_json())
            assert stored.trace_digest() == digest
            result, calls = await replay(stored)
            assert result.claimed_saving and calls == 2, "the same principal, after it was written down and read back"

            first, second, third = turn.selections

            def changed(*selections: Any, **fields: Any) -> TurnSnapshot:
                return turn.model_copy(update={"selections": selections or turn.selections, **fields})

            extra = first.model_copy(update={"candidate_id": "injected", "selected": False, "stage": "rank"})
            foreign = _record([chunks["base"], chunks["candidate"]], principal="bob")
            anonymous = _record([chunks["base"], chunks["candidate"]], principal=None)
            refusals = {
                "injected": await replay(changed(first, second, third, extra)),
                "injected later": await replay(solution=later.model_copy(update={"candidate_id": "injected"})),
                "membership": await replay(changed(first, second)),
                "baseline": await replay(changed(first.model_copy(update={"selected": False}), second, third)),
                "rank": await replay(changed(first, second.model_copy(update={"rank": 0}), third)),
                "tokens": await replay(changed(first, second.model_copy(update={"tokens": 1}), third)),
                "time": await replay(changed(as_of=turn.as_of + timedelta(days=1))),
                "no digest": await replay(trace=None),
                "other principal": await replay(name="bob"),
                "somebody else's": await replay(foreign, trace=foreign.trace_digest()),
                "nobody's": await replay(anonymous, trace=anonymous.trace_digest()),
                "no turn": await replay(None),
            }
            for held in ("candidate", "base"):
                revision = await d.quarantine(held)
                refusals[f"held {held}"] = await replay()
                await d.release(held, revision)
                assert (await replay())[1] == 2
            for reason, (refused, calls) in refusals.items():
                assert calls == 0 and not refused.claimed_saving, reason
                assert refused.reasons == ("replay_not_authorized",) and refused.avoided_tokens_estimate is None, reason

            # The same chunk with another text is not what the turn saw.
            await d.write("candidate", "kafka partitions rewritten", base_trust=0.9)
            assert (await replay())[1] == 0
            await d.write("candidate", "kafka partitions candidate", base_trust=0.9)
            assert (await replay())[1] == 2
            unversioned = turn.model_copy(update={"revisions": None})
            assert (await replay(unversioned, trace=unversioned.trace_digest()))[1] == 0

            # What the turn did not depend on does not matter.
            await d.quarantine("bystander")
            assert (await replay())[0].claimed_saving
            # Revoked during the replay: the calls were made, but nothing is claimed.
            async def rewrite() -> None:
                await d.write("base", "kafka partitions base REWRITTEN", base_trust=0.9)

            async def supersede() -> None:
                await d.write("base", "kafka partitions base", base_trust=0.9)
                assert (await replay())[1] == 2
                await d.raw("supersede", "candidate", "injected")

            for during in (partial(d.quarantine, "base", revision=2), rewrite, supersede):
                if during is rewrite:
                    await d.release("base", 3)
                    assert (await replay())[1] == 2
                elif during is supersede:
                    await d.write("base", "kafka partitions base", base_trust=0.9)
                late, calls = await replay(runner=Runner(during), seed=list(range(20)))
                assert calls == 1 and not late.claimed_saving and late.reasons == ("replay_not_authorized",)
            with pytest.raises(ValueError):
                await replay(reauthorized_selections=turn.selections)

    anyio.run(main)


def test_a_replayed_chunk_must_still_exist_and_pass_the_policy(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            for name in ("base", "candidate", "keeper"):
                await d.write(name, f"kafka {name}", base_trust=0.9)
            records = await d.raw("get_chunk_records_by_ids", ["base", "candidate"])
            turn = _record([records["base"]["chunk"], records["candidate"]["chunk"]])
            later = LaterSolution(candidate_id="candidate", observed_at=turn.as_of, base_trust=1.0, verified=True)

            def calls(access_filter: AccessFilter | None = None) -> int:
                runner = Runner()
                guard = _visibility(d).guard(d.scope(), access_filter=access_filter)
                missed(turn, later, runner, guard=guard, trace_digest=turn.trace_digest())
                return runner.calls

            assert calls() == 2
            assert calls(AccessFilter(min_trust=0.95)) == 0, "the store's trust counts, not the caller's"
            await _merge(d, "candidate", "keeper")
            assert calls() == 0

    anyio.run(main)


# -- reuse of results ------------------------------------------------------


def test_cached_reports_are_checked_when_they_are_read(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            scope = InsightScope(scope_id=PIPE, policy_revision="p1", principal_id="alice")
            visibility = _visibility(d)
            alice, bob = visibility.guard(d.scope()), visibility.guard(d.scope("bob"))
            cache = AccessCheckedCache()

            def put(*ids: str, guard: Any = alice) -> None:
                cache.put("k", scope, "report", guard=guard, sources=guard.resolve(ids) if ids else None)

            put("secret", "open")
            assert cache.get("k", scope, guard=alice) == "report"
            assert cache.get("k", scope, guard=bob) is None, "same policy, another principal"
            put("open")
            assert cache.get("k", scope) is None, "an unguarded reader does not get it either"
            for ids in ((), ("open", "missing")):
                put(*ids)
                assert cache.get("k", scope, guard=alice) is None, "sources that are not known"
            put("open")
            await d.write("open", "kafka partitions CHANGED")
            assert cache.get("k", scope, guard=alice) is None
            put("open")
            await d.write("newer", "kafka partitions NEWER", supersedes="open")
            await d.raw("supersede", "open", "newer")
            assert cache.get("k", scope, guard=alice) is None, "no longer current"
            put("secret")

            def export(ids: list[str], sources: Any) -> None:
                recheck_access_before_export(scope=scope, exported_ids=ids, guard=alice, sources=sources)

            await d.write("third", "kafka partitions THIRD")
            of_secret, of_both = alice.resolve(["secret"]), alice.resolve(["secret", "third"])
            export(["secret"], of_secret)
            export(["secret"], of_both)
            for ids, sources in ((["secret"], None), (["secret", "third"], of_secret), (["open"], alice.resolve(["open"]))):
                with pytest.raises(PolicyContextError):  # not known, not among them, superseded
                    export(ids, sources)
            await d.write("third", "kafka partitions THIRD, corrected")
            export(["secret"], of_secret)
            with pytest.raises(PolicyContextError):
                export(["secret"], of_both)
            await d.quarantine("secret")
            assert cache.get("k", scope, guard=alice) is None
            for ids in (["secret"], ["secret", "newer"]):  # nothing readable, not all readable
                with pytest.raises(PolicyContextError):
                    export([], alice.resolve(ids))
            with pytest.raises(PolicyContextError) as blocked:
                export(["secret"], of_secret)
            assert "secret" not in str(blocked.value)
            cache.put("plain", scope, "report")
            assert cache.get("plain", scope) == "report"

    anyio.run(main)


def test_an_analysis_is_made_again_if_its_input_changed(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            seen: list[int] = []
            versions = count_from(1)
            source = d.store

            def write(text: str) -> None:
                """Straight to the database: the analysis runs on the event loop here."""
                if type(source).__name__ == "SQLiteStore":
                    source.write(SubconsciousChunk(chunk_id="open", layer="semantic", content=text, src="tool_result",
                                                   written_by="seed", pipeline_id=PIPE, verified=True), allow_duplicate=True)
                    return
                import psycopg

                with psycopg.connect(source.dsn, autocommit=True) as connection:
                    connection.execute(
                        f"UPDATE {source.schema}.{source.table_prefix}chunks SET content=%s WHERE chunk_id='open'", (text,))

            def count(snapshot: Any, *, changes: int) -> int:
                seen.append(len(snapshot.observations))
                if len(seen) <= changes:
                    write(f"changed {next(versions)}")
                return len(snapshot.observations)

            guard = _visibility(d).guard(d.scope())

            async def run(changes: int, **kwargs: Any) -> int:
                seen.clear()
                function = partial(count, changes=changes)
                return await analyze_async(guard, function, **kwargs) if d.is_async else analyze(guard, function, **kwargs)

            assert await run(0) == 2 and len(seen) == 1
            assert await run(1) == 2 and len(seen) == 2
            with pytest.raises(ReadInterrupted):
                await run(9)
            assert len(seen) == 2
            with pytest.raises(RevalidationRequired):
                await run(0, task_id="never_registered")
            assert not seen

            async def lapse(*fields: str, **options: Any) -> int:
                """How often the function runs if these times of a chunk pass meanwhile."""
                at = time.time() + 0.5
                await d.write("brief", "zookeeper", **dict.fromkeys(fields, at))
                seen.clear()

                def wait(snapshot: Any) -> None:
                    seen.append(len(snapshot.observations))
                    time.sleep(max(0.0, at + 0.02 - time.time()))

                if d.is_async:
                    await analyze_async(guard, wait, **options)
                else:
                    analyze(guard, wait, **options)
                return len(seen)

            assert await lapse("expiry") == 2, "made again, because it expired meanwhile"
            assert await lapse("valid_to") == 2
            assert await lapse() == 1
            assert await lapse("expiry", as_of=datetime.now(timezone.utc)) == 1, "judged at the time asked for"

    anyio.run(main)


# -- 05 recovery and 06 compatibility --------------------------------------


def test_nothing_is_read_while_the_sidecar_is_away(deployment, kind, tmp_path: Path) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            guard = _visibility(d).guard(d.scope())
            provider = Provider()
            await _read(d, api.run, agent=_agent(), turn=QUERY, adapter=provider, guard=guard, config=_config(d))
            os.replace(d.state.path, tmp_path / "away.db")
            for read in (
                partial(_read, d, api.run, agent=_agent(), turn=QUERY, adapter=provider), partial(_read, d, api.get_context, agent=_agent()),
                partial(_read, d, _drain, agent=_agent(), turn=QUERY, adapter=provider, out=[]),
            ):
                with pytest.raises(VisibilityUnavailable):
                    await read(guard=guard, config=_config(d))
            assert len(provider.contexts) == 1 and not Path(d.state.path).exists()
            os.replace(tmp_path / "away.db", d.state.path)
            assert "OPENLY" in await _read(d, api.get_context, agent=_agent(), guard=guard, config=_config(d))

    anyio.run(main)


def test_enabled_reads_match_when_nothing_is_held(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            assert [c.chunk_id for c in await d.raw("query", QUERY, k=5, pipeline_id=PIPE)] == [
                c.chunk_id for c in await _store(d, "query", QUERY, k=5)]
            if not d.is_async:
                plain = api.get_context(agent=_agent(), query_text=QUERY, store=d.store, config=_config(d), k=4,
                                        diversity_limit=9)
                guarded = await _context(d)
                assert [line for line in plain.splitlines() if "kafka partitions" in line and "age" not in line] == [
                    line for line in guarded.splitlines() if "kafka partitions" in line and "age" not in line]
                assert len(plain) == pytest.approx(len(guarded), abs=4)

    anyio.run(main)


def test_what_the_guarded_store_does_not_offer_fails(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            guard = _visibility(d).guard(d.scope())
            for name in ("list_chunks", "graph_data", "list_outcomes", "forget", "drain_whispers", "path", "_connect"):
                with pytest.raises(AttributeError):
                    getattr(guard.store(), name)
            with pytest.raises(ValueError):
                api.get_context(agent=_agent(), store=d.store, guard=guard, config=_config(d))
            with pytest.raises(ValueError):
                api.run(agent=_agent(), turn=QUERY, store=d.store, task_id="t", config=_config(d))

    anyio.run(main)
