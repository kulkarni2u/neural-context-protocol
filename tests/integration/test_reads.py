"""PR 3B: every supported read goes through the decision, on every backend.

Readers run in a worker thread in all of these tests, so that a test can
change the world from inside a provider call.
"""

from __future__ import annotations

import os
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
from ncp.config import NCPConfig
from ncp.consistency import Assumption, Comparison
from ncp.consistency.errors import AccessDenied
from ncp.consistency.impact import WalkLimits
from ncp.context_policy import AccessFilter
from ncp.insights.ablation import TrialOutcome
from ncp.insights.consensus import assess_support
from ncp.insights.debt import rank_issues
from ncp.insights.models import InsightScope, PolicyContextError
from ncp.insights.regret import LaterSolution, RetrievalTraceWrapper, TurnSnapshot, missed
from ncp.insights.snapshot import AccessCheckedCache, recheck_access_before_export
from ncp.integration import (
    ReadInterrupted, RevalidationRequired, VisibilityUnavailable, analyze, analyze_async,
)
from ncp.types import BudgetContext, ConsciousBlock, SubconsciousChunk, TurnRecord, Whisper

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
    if chunk_ids:
        await d.raw("link_turn_chunks", turn_id, list(chunk_ids), relation="retrieved")
    return f"r:sub/{turn_id}"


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
            await _stream(d, Provider(partial(d.quarantine, "unrelated")), pieces, query_text="kafka brokers")
            assert "".join(pieces).startswith("first second third") or len(pieces) == 1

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
                rank_issues(await _snapshot(d, "rita"), findings=type(await _read_findings(
                    d, _visibility(d).guard(d.scope("rita"))))("elsewhere"))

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
        candidates=chunks, selected_ids=["base"], stage_reasons={"candidate": ("rank", "below_cutoff")})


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

            # What the turn did not depend on does not matter.
            await d.quarantine("bystander")
            assert (await replay())[0].claimed_saving
            # Revoked during the replay: the calls were made, but nothing is claimed.
            late, calls = await replay(runner=Runner(partial(d.quarantine, "base", revision=2)))
            assert calls == 2 and not late.claimed_saving and late.reasons == ("replay_not_authorized",)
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
            put("secret")
            recheck_access_before_export(scope=scope, exported_ids=["secret"], guard=alice)
            await d.quarantine("secret")
            assert cache.get("k", scope, guard=alice) is None
            with pytest.raises(PolicyContextError) as blocked:
                recheck_access_before_export(scope=scope, exported_ids=["open", "secret"], guard=alice)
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
