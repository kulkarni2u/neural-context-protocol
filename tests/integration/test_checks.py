"""Phase 4A: one check reads each fact once, and decides what the strict path decides.

``Outcome`` is everything a caller or an operator could tell the two paths
apart by. Each event is replayed on a fresh project for either path.
"""

from __future__ import annotations

import random
import sqlite3
import time
from collections import Counter
from contextlib import suppress
from dataclasses import dataclass
from functools import partial
from typing import Any

import anyio
import pytest

import ncp.api as api
from ncp.consistency import Assumption, Comparison, Sidecar
from ncp.consistency.errors import AccessDenied, ConsistencyError, EvidenceRejected
from ncp.consistency.sources import Sources, revision_token
from ncp.context_policy import AccessFilter
from ncp.integration import ReadInterrupted, RevalidationRequired, VisibilityUnavailable, checks
from ncp.integration.reads import Emission, ShownParts

from test_reads import PIPE, QUERY, Provider, _agent, _config, _drain, _read, _turn, _whisper
from test_visibility import _bind, _merge, _visibility

TASK = "size"
UNFINISHED = (
    "INSERT INTO impacts (principal_scope, pipeline_id, change_id, impact_ref, payload_sha256, actor, source_id,"
    " old_revision, new_revision, current_revision, out_of_order, status, walk_revision, cursor_json, created_at,"
    " updated_at) VALUES ('team','pipe','c','i','p','rita','x','a','b','b',0,'incomplete',1,'{}',0,0)")
MARKER = "STALE250"


class Marked(Provider):
    """Repeats the marker in each later piece if its context has it. ``last`` runs after the last piece."""

    def __init__(self, during: Any = None, last: Any = None) -> None:
        super().__init__(during)
        self.last = last

    def stream(self, ncp_context: str, user_turn: str) -> Any:
        self.contexts.append(ncp_context)
        known = MARKER if MARKER in ncp_context else "nothing"
        yield "first "
        self._meanwhile()
        yield f"second {known} "
        yield f"third {known}"
        if self.last is not None:
            anyio.from_thread.run(self.last)


async def _seed(d: Any, *, lifetime: float = 3600) -> str:
    """A chunk the context shows, one only an earlier turn rests on, one only the task depends on."""
    _bind(d)
    await d.write("topic", f"kafka partitions are {MARKER}", expiry=d.clock.now() + 600)
    await d.write("old_basis", "consumer lag was 7")
    await d.write("elsewhere", "unrelated payroll note")
    await d.write("bystander", "unrelated travel note")
    await d.write("optional", "unrelated garden note")
    await d.quarantine("bystander")
    await d.do("alice", "register", TASK, [
        Assumption("lag", "elsewhere"), Assumption("nice_to_know", "optional", required=False),
    ], d.clock.now() + lifetime)
    return await _turn(d, "t_old", "old_basis")


async def _rewrite(d: Any) -> None:
    await d.write("topic", "kafka partitions are 500", expiry=d.clock.now() + 600)


async def _supersede(d: Any) -> None:
    await d.write("newer", "kafka partitions are 500")
    await d.raw("supersede", "topic", "newer")


async def _revoke(d: Any) -> None:
    d.directory.revoke("team", "alice")


async def _narrow(d: Any) -> None:
    d.grant("alice", access_filter=AccessFilter(min_trust=0.99))


async def _expire(d: Any) -> None:
    d.clock.advance(601)


async def _hold(d: Any) -> None:
    await d.quarantine("topic")


async def _merge_into_held(d: Any) -> None:
    """The hold names an id that is merged into the shown chunk only afterwards."""
    await d.write("twin", "another text")
    await d.quarantine("twin")
    await _merge(d, "twin", "topic")


async def _merge_twice(d: Any) -> None:
    """As before, but through a third id that nothing holds."""
    for name in ("twin", "between"):
        await d.write(name, f"text of {name}")
    await d.quarantine("twin")
    await _merge(d, "twin", "between")
    await _merge(d, "between", "topic")


async def _changed_back(d: Any) -> None:
    """Every revision is as the contract expects. Only the recorded hold says that it was not."""
    old = await d.do("alice", "source", "elsewhere")
    await d.write("elsewhere", "unrelated payroll note, corrected")
    new = await d.do("alice", "source", "elsewhere")
    await d.do("alice", "ingest", "change", "elsewhere", old.revision, new.revision)
    await d.write("elsewhere", "unrelated payroll note")


async def _unfinished_walk(d: Any) -> None:
    with d.state.transaction() as connection:
        connection.execute(UNFINISHED)


async def _earlier_turn(d: Any) -> None:
    await d.write("old_basis", "consumer lag was 9")


async def _task_only(d: Any) -> None:
    await d.write("elsewhere", "unrelated payroll note, corrected")


async def _task_held(d: Any) -> None:
    await d.quarantine("elsewhere")


async def _task_expired(d: Any) -> None:
    d.clock.advance(61)  # the shown chunk is valid for longer


async def _task_retired(d: Any) -> None:
    with d.state.read() as connection:
        row = connection.execute("SELECT contract_id, revision FROM contracts").fetchone()
    await d.do("alice", "retire", row["contract_id"], row["revision"], "over")


async def _task_registered_twice(d: Any) -> None:
    await d.do("alice", "register", TASK, [Assumption("b", "bystander2")], d.clock.now() + 3600)


async def _unrelated(d: Any) -> None:
    await d.write("stranger", "nobody asked for this")
    await d.write("stranger", "nobody asked for this, corrected")
    await d.quarantine("stranger")


STOPS = {
    "same_id": _rewrite, "supersession": _supersede, "revocation": _revoke, "narrower_filter": _narrow,
    "clock_only": _expire, "hold": _hold, "merge_into_held": _merge_into_held, "merge_twice": _merge_twice,
    "changed_back": _changed_back, "unfinished_walk": _unfinished_walk, "earlier_turn": _earlier_turn,
    "task_only": _task_only, "task_held": _task_held, "task_expired": _task_expired, "task_retired": _task_retired,
}
async def _optional_only(d: Any) -> None:
    await d.write("optional", "unrelated garden note, corrected")


GOES_ON = {"optional_only": _optional_only, "unrelated": _unrelated, "second_contract": _task_registered_twice}


@dataclass
class Outcome:
    error: str | None
    pieces: list[str]
    context: str
    sources: dict[str, str]
    readable: dict[str, str]
    memos: int
    turns: list[str]
    contracts: list[tuple[Any, ...]]
    audit: list[tuple[Any, ...]]


async def _replay(d: Any, event: Any, *, strict: bool, at: str) -> Outcome:
    earlier = await _seed(d, lifetime=60 if event is _task_expired else 3600)
    await d.write("bystander2", "unrelated weather note")
    memos: list[Any] = []
    name = "async_record_memo" if d.is_async else "record_memo"
    record = getattr(d.store, name)
    setattr(d.store, name, lambda **memo: (memos.append(1), record(**memo))[1])
    guard = _visibility(d, strict=strict).guard(d.scope())
    happens = partial(event, d)
    provider = Marked(happens) if at == "next_piece" else Marked(last=happens)
    pieces: list[str] = []
    error = None
    seen: list[dict[str, str]] = []

    def drain(**kwargs: Any) -> None:
        begin = api._begin_turn

        def noted(**arguments: Any) -> Any:
            started = begin(**arguments)
            seen.append(dict(started.assembly.sources or {}))
            return started

        api._begin_turn = noted
        try:
            _drain(**kwargs)
        finally:
            api._begin_turn = begin

    try:
        await _read(d, drain, guard=guard, out=pieces, adapter=provider, agent=_agent(recent=[earlier]), turn=QUERY,
                    config=_config(d), k=2, task_id=TASK)
    except Exception as exc:  # noqa: BLE001  which one it is, is compared
        error = type(exc).__name__
    readable: dict[str, str] = {}
    if error != "AccessDenied":
        found = guard.resolve(["topic", "newer", "old_basis", "elsewhere", "bystander", "stranger"])
        found = await found if d.is_async else found
        readable = {i: r.revision for i, r in found.records.items()}
    with d.state.read() as connection:
        contracts = [tuple(row) for row in connection.execute(
            "SELECT c.task, c.revision, c.status, (SELECT COUNT(*) FROM holds h WHERE h.contract_id=c.contract_id"
            " AND h.status='open') FROM contracts c ORDER BY c.rowid")]
        audit = [tuple(row) for row in connection.execute("SELECT action, actor, entity_kind FROM audit ORDER BY seq")]
    turns = sorted(t.result or "" for t in await d.raw("recent_turns", pipeline_id=PIPE, limit=9))
    return Outcome(error, pieces, provider.contexts[0], seen[0], readable, len(memos), turns, contracts, audit)


@pytest.mark.parametrize("at", ["next_piece", "completion"])
@pytest.mark.parametrize("name", [*STOPS, *GOES_ON])
def test_both_paths_stop_at_the_same_boundary(deployment, kind, name, at) -> None:
    async def main() -> None:
        found = []
        for strict in (True, False):
            async with deployment(kind, f"strict_{strict}") as d:
                found.append(await _replay(d, {**STOPS, **GOES_ON}[name], strict=strict, at=at))
        strict_outcome, outcome = found
        assert outcome == strict_outcome
        assert MARKER in outcome.context and "summary of t_old" in outcome.context
        assert "payroll" not in outcome.context, "only the task depends on it"
        assert set(outcome.sources) == {"topic", "old_basis"}
        every = ["first ", f"second {MARKER} ", f"third {MARKER}"]
        if name in GOES_ON:
            assert (outcome.error, outcome.pieces, outcome.memos) == (None, every, 1)
            return
        assert outcome.error == ("AccessDenied" if name == "revocation" else "ReadInterrupted")
        assert outcome.pieces == (["first "] if at == "next_piece" else every)
        assert outcome.memos == 0 and outcome.turns == ["summary of t_old"], "it is never finished"

    anyio.run(main)


@pytest.mark.parametrize("kind", ["sqlite", "pgvector-sync"], indirect=True)
def test_without_a_guard_the_stale_marker_does_come_out(deployment, kind) -> None:
    """The control: the same events really do put stale text into later pieces.

    Not on the async store: it assembles no context of its own, so there is nothing unguarded.
    """

    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            pieces: list[str] = []
            await anyio.to_thread.run_sync(partial(
                _drain, out=pieces, adapter=Marked(partial(_rewrite, d)), agent=_agent(), turn=QUERY, store=d.store,
                config=_config(d), k=2))
            assert "500" in await d.content("topic")
            assert pieces == ["first ", f"second {MARKER} ", f"third {MARKER}"]

    anyio.run(main)


# -- cost ------------------------------------------------------------------


class Counting:
    """A store that notes each call and the ids it is asked for."""

    def __init__(self, store: Any) -> None:
        self.path, self.config, self._store = store.path, store.config, store
        self.calls: list[str] = []
        self.ids: Counter[tuple[str, str]] = Counter()

    def __getattr__(self, name: str) -> Any:
        def call(*args: Any, **kwargs: Any) -> Any:
            self.calls.append(name)
            if args and isinstance(args[0], (list, tuple)):
                self.ids.update((name, i) for i in args[0])
            return getattr(self._store, name)(*args, **kwargs)

        return call


def _emission(d: Any, store: Any = None, *, with_task: bool = True, **options: Any) -> Emission:
    """The check of a context that shows ``topic``, and the whispers there are."""
    guard = _visibility(d, store=store or d.store, **options).guard(d.scope())
    protected = guard.store()
    chunks = protected.get_chunks_by_ids(["topic"])
    whispers = protected.peek_whispers(agent_id="alice")
    return Emission(protected, ShownParts(chunks, whispers, {"topic": "retrieval"}), task_id=TASK if with_task else None)


def test_a_check_reads_each_fact_once(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            await _whisper(d, "w", ref="old_basis")
            with d.state.transaction() as connection:
                connection.executemany(  # more than two batches of held ids
                    "INSERT INTO quarantines VALUES ('team','pipe',?,'quarantined',1,?,'r','r','rita',NULL,0)",
                    [(f"h{i}", f'["h{i}"]') for i in range(900)])
            store = Counting(d.store)
            emission = _emission(d, store)
            transactions: list[int] = []
            real, parsed, loaded = Sidecar.read, checks.ids_of_holds, []
            monkeypatch.setattr(Sidecar, "read", lambda self: (transactions.append(1), real(self))[1])
            monkeypatch.setattr(checks, "ids_of_holds", lambda rows: (loaded.append(1), parsed(rows))[1])
            store.calls.clear()
            store.ids.clear()
            emission.check()
            assert len(loaded) == 1, "the holds are taken apart once"
            assert len(transactions) == 2, "one read of the sidecar before the store, one after"
            assert max(store.ids.values()) == 1, "no id is asked for twice"
            assert Counter(store.calls) == {
                # With the witness record, also without enrolment: only outside the file can an older copy be told.
                "get_chunk_records_and_witness": 1, "get_chunk_aliases_for": 3,
            }

    anyio.run(main)


def test_a_check_sends_at_most_half_the_statements(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            made = {strict: _emission(d, strict=strict) for strict in (True, False)}
            sent: list[str] = []
            connect = sqlite3.connect

            def traced(*args: Any, **kwargs: Any) -> Any:
                connection = connect(*args, **kwargs)
                connection.set_trace_callback(lambda s: None if s.startswith("PRAGMA") else sent.append(s))
                return connection

            monkeypatch.setattr(sqlite3, "connect", traced)
            counts = {}
            for strict, emission in made.items():
                sent.clear()
                emission.check()
                counts[strict] = len(sent)
            assert counts[False] * 2 <= counts[True], counts

    anyio.run(main)


# -- nothing is kept between checks, and what happens during one -----------


def test_nothing_is_kept_for_the_next_check(deployment, kind) -> None:
    """Every write goes around the guard, as another process would make it, and nothing announces it."""
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)

            def twice(*, guard: Any) -> None:
                protected = guard.store()
                chunks = protected.get_chunks_by_ids(["topic"])
                emission = Emission(protected, ShownParts(chunks, [], {"topic": "retrieval"}), task_id=TASK)
                emission.check()
                anyio.from_thread.run(partial(d.write, "topic", "kafka partitions are 500"))
                with pytest.raises(ReadInterrupted):
                    emission.check()
                anyio.from_thread.run(partial(
                    d.write, "topic", f"kafka partitions are {MARKER}", expiry=d.clock.now() + 600))
                emission.check()

            await _read(d, twice)

    anyio.run(main)


async def _second_contract_and_change(d: Any) -> None:
    await d.write("second", "a note for the second contract")
    await d.do("alice", "register", TASK, [Assumption("s", "second")], d.clock.now() + 3600)
    await d.write("second", "a note for the second contract, corrected")


async def _contract_hold(d: Any) -> None:
    with d.state.transaction() as connection:
        connection.execute("UPDATE contracts SET revision=revision+1")
        connection.execute(
            "INSERT INTO holds SELECT principal_scope, pipeline_id, 'hld', contract_id, 'elsewhere', 'elsewhere',"
            " 'elsewhere@0123456789abcdef', 'c', 'open', 0, NULL, NULL FROM contracts")


async def _renewal(d: Any) -> None:
    with d.state.transaction() as connection:
        connection.execute("UPDATE contracts SET revision=revision+1")


# What happens, and whether it concerns the answer or only its task. None: it concerns neither.
DURING = {
    "quarantine_shown": (_hold, "answer"), "quarantine_task_only": (_task_held, "task"), "expiry": (_expire, "answer"),
    "contract_hold": (_contract_hold, "task"), "unfinished_walk": (_unfinished_walk, "task"),
    "second_contract": (_second_contract_and_change, "task"), "renewal": (_renewal, None),
    "quarantine_elsewhere": (_unrelated, None),
}


@pytest.mark.parametrize("strict", [True, False])
@pytest.mark.parametrize("with_task", [True, False])
@pytest.mark.parametrize("name", DURING)
def test_what_is_committed_while_the_store_is_read_counts(deployment, name, with_task, strict) -> None:
    """It happens after the first look at the sidecar and before the store has answered."""
    event, concerns = DURING[name]

    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            armed: list[int] = []

            class Slow(Counting):
                def __getattr__(self, method: str) -> Any:
                    if armed:
                        armed.clear()
                        anyio.from_thread.run(event, d)
                    return super().__getattr__(method)

            emission = _emission(d, Slow(d.store), with_task=with_task, strict=strict)
            armed.append(1)
            if concerns == "answer" or (concerns == "task" and with_task):
                with pytest.raises(ReadInterrupted):
                    await anyio.to_thread.run_sync(emission.check)
            else:
                await anyio.to_thread.run_sync(emission.check)
            assert not armed

    anyio.run(main)


# -- a change that is undone before it is recorded -------------------------


def _once_seen(monkeypatch: Any, d: Any, chunk_id: str, revision: str, then: Any) -> list[str]:
    """Run ``then`` right after a check has read this revision, before it does anything with it."""
    real, waiting = Sources.records, [revision]

    def records(self: Sources, ids: Any) -> Any:
        found = real(self, ids)
        if waiting and chunk_id in found and revision_token(found[chunk_id]["chunk"]) == revision:
            waiting.clear()
            anyio.from_thread.run(then)
        return found

    monkeypatch.setattr(Sources, "records", records)
    return waiting


async def _limit(d: Any, size: int) -> str:
    await d.write("limit", {"size": size})
    return (await d.do("alice", "source", "limit")).revision


def _rows(d: Any, sql: str) -> list[tuple[Any, ...]]:
    with d.state.read() as connection:
        return [tuple(row) for row in connection.execute(sql)]


HOLDS = "SELECT source_id, required_revision, change_id, status FROM holds ORDER BY rowid"


async def _undone(d: Any, monkeypatch: Any, *, strict: bool, at: str, then: Any = None) -> str:
    """A stream whose task needs a size of 250. A check sees 500, and it is 250 again before that is recorded."""
    _bind(d)
    await d.write("topic", f"kafka partitions are {MARKER}")
    expected = await _limit(d, 250)
    await d.do("alice", "register", TASK, [Assumption("size", "limit", Comparison.equals("size", 250))],
               d.clock.now() + 3600)
    seen: list[str] = []

    async def back() -> None:
        assert await _limit(d, 250) == expected
        if then is not None:
            await then(d)

    async def change() -> None:
        seen.append(await _limit(d, 500))
        seen.append(_once_seen(monkeypatch, d, "limit", seen[0], back))  # type: ignore[arg-type]

    memos: list[Any] = []
    name = "async_record_memo" if d.is_async else "record_memo"
    monkeypatch.setattr(d.store, name, lambda *a, **k: memos.append(a))
    guard, pieces = _visibility(d, strict=strict).guard(d.scope()), []
    provider = Marked(change) if at == "next_piece" else Marked(last=change)
    with pytest.raises(ReadInterrupted):
        await _read(d, _drain, guard=guard, out=pieces, adapter=provider, agent=_agent(), turn=QUERY, config=_config(d),
                    k=2, task_id=TASK)
    assert len(pieces) == (1 if at == "next_piece" else 3) and not memos
    assert MARKER in provider.contexts[0] and '"size"' not in provider.contexts[0], "only the task depends on it"
    assert not seen[1], "the check has read the change"
    assert not [t for t in await d.raw("recent_turns", pipeline_id=PIPE, limit=9)]
    return seen[0]


@pytest.mark.parametrize("at", ["next_piece", "completion"])
def test_a_change_that_is_undone_before_it_is_recorded_is_still_held(deployment, kind, at) -> None:
    async def main() -> None:
        audits = []
        for strict in (True, False):
            async with deployment(kind, f"strict_{strict}") as d:
                with pytest.MonkeyPatch.context() as patch:
                    observed = await _undone(d, patch, strict=strict, at=at)
                hold = ("limit", observed, "validate", "open")
                assert _rows(d, HOLDS) == [hold]
                guard = _visibility(d, strict=strict).guard(d.scope())
                for _ in range(2):  # the source is as expected again, but nobody has looked into it
                    with pytest.raises(RevalidationRequired):
                        await _read(d, _drain, guard=guard, out=[], adapter=Marked(), agent=_agent(), turn=QUERY,
                                    config=_config(d), k=2, task_id=TASK)
                assert _rows(d, HOLDS) == [hold]

                [(contract, revision)] = _rows(d, "SELECT contract_id, revision FROM contracts")
                with pytest.raises(EvidenceRejected):
                    await d.do("alice", "revalidate", contract, revision, [])
                with pytest.raises(ConsistencyError):
                    await d.do("bob", "revalidate", contract, revision, [])
                current = (await d.do("alice", "source", "limit")).revision
                await d.write("measured", "the size is 250", source_refs=[current])
                await d.do("alice", "revalidate", contract, revision, ["measured"])
                pieces: list[str] = []
                await _read(d, _drain, guard=guard, out=pieces, adapter=Marked(), agent=_agent(), turn=QUERY,
                            config=_config(d), k=2, task_id=TASK)
                assert len(pieces) == 3 and [row[3] for row in _rows(d, HOLDS)] == ["cleared"]
                audits.append(_rows(d, "SELECT action, actor, entity_kind FROM audit ORDER BY seq"))
        assert audits[0] == audits[1] and [row[0] for row in audits[1]].count("hold_opened") == 1

    anyio.run(main)


@pytest.mark.parametrize("strict", [True, False])
@pytest.mark.parametrize("where", ["shown", "earlier_turn", "both"])
def test_a_change_of_what_the_answer_rests_on_is_held_for_the_task_too(deployment, kind, where, strict) -> None:
    """The task depends on it as well. The answer stops because of the text, and that must not be all."""
    source, text = ("old_basis", "consumer lag was 7") if where == "earlier_turn" else (
        "topic", f"kafka partitions are {MARKER}")

    async def main() -> None:
        async with deployment(kind) as d:
            earlier = await _seed(d)
            if where == "both":  # the strict check reads it twice
                earlier = await _turn(d, "t_topic", "topic")
            await d.do("alice", "register", TASK, [Assumption("shown", source)], d.clock.now() + 3600)
            seen: list[Any] = []

            async def back() -> None:
                await d.write(source, text, expiry=d.clock.now() + 600)

            async def change() -> None:
                await d.write(source, f"{text}, corrected", expiry=d.clock.now() + 600)
                seen.append((await d.do("alice", "source", source)).revision)
                seen.append(_once_seen(patch, d, source, seen[0], back))

            guard, pieces = _visibility(d, strict=strict).guard(d.scope()), []
            with pytest.MonkeyPatch.context() as patch, pytest.raises(ReadInterrupted):
                await _read(d, _drain, guard=guard, out=pieces, adapter=Marked(change), agent=_agent(recent=[earlier]),
                            turn=QUERY, config=_config(d), k=2, task_id=TASK)
            assert pieces == ["first "] and not seen[1]
            assert _rows(d, HOLDS) == [(source, seen[0], "validate", "open")]
            with pytest.raises(RevalidationRequired):
                await _read(d, _drain, guard=guard, out=[], adapter=Marked(), agent=_agent(), turn=QUERY,
                            config=_config(d), k=2, task_id=TASK)

    anyio.run(main)


def test_the_strict_check_keeps_a_change_between_two_of_its_readings(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            earlier = await _turn(d, "t_topic", "topic")  # so it reads the shown chunk twice
            await d.do("alice", "register", TASK, [Assumption("shown", "topic")], d.clock.now() + 3600)
            before = (await d.do("alice", "source", "topic")).revision
            waiting: list[Any] = []

            async def soon() -> None:
                waiting.append(_once_seen(monkeypatch, d, "topic", before, partial(_rewrite, d)))

            with pytest.raises(ReadInterrupted):
                await _read(d, _drain, guard=_visibility(d, strict=True).guard(d.scope()), out=[], adapter=Marked(soon),
                            agent=_agent(recent=[earlier]), turn=QUERY, config=_config(d), k=2, task_id=TASK)
            assert not waiting[0]
            changed = (await d.do("alice", "source", "topic")).revision
            assert _rows(d, HOLDS) == [("topic", changed, "validate", "open")]

    anyio.run(main)


@pytest.mark.parametrize("strict", [True, False])
def test_a_source_that_may_not_be_read_opens_no_hold_of_its_own(deployment, strict) -> None:
    """It is under quarantine, so what it says by now is nobody's evidence. The task is blocked by that already."""
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            await d.do("alice", "register", TASK, [Assumption("shown", "topic")], d.clock.now() + 3600)
            emission = _emission(d, strict=strict)
            await _rewrite(d)
            await _hold(d)
            with pytest.raises(ReadInterrupted):
                emission.check()
            assert _rows(d, HOLDS) == []
            assert _visibility(d).guard(d.scope()).validate(TASK).requires_revalidation

    anyio.run(main)


@pytest.mark.parametrize("strict", [True, False])
def test_a_change_is_held_once_and_the_next_one_as_well(deployment, kind, strict) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            text = "unrelated payroll note"
            revisions = []
            for later in ("corrected twice", "corrected"):
                await d.write("elsewhere", f"{text}, {later}")
                revisions.insert(0, (await d.do("alice", "source", "elsewhere")).revision)
            await d.write("elsewhere", text)

            def checked(*, guard: Any) -> None:
                protected = guard.store()
                shown = ShownParts(protected.get_chunks_by_ids(["topic"]), [], {"topic": "retrieval"})
                emission = Emission(protected, shown, task_id=TASK)
                emission.check()

                def write(content: str) -> None:
                    anyio.from_thread.run(d.write, "elsewhere", content)

                write(f"{text}, corrected")
                for _ in range(3):  # still changed, and held by now
                    with pytest.raises(ReadInterrupted):
                        emission.check()
                first = ("elsewhere", revisions[0], "validate")
                assert _rows(d, HOLDS) == [(*first, "open")]

                async def back() -> None:
                    await d.write("elsewhere", text)

                write(f"{text}, corrected twice")
                with pytest.MonkeyPatch.context() as patch:
                    waiting = _once_seen(patch, d, "elsewhere", revisions[1], back)
                    with pytest.raises(ReadInterrupted):
                        emission.check()
                assert not waiting
                assert _rows(d, HOLDS) == [
                    (*first, "superseded"), ("elsewhere", revisions[1], "validate", "open")]

            await _read(d, checked, guard=_visibility(d, strict=strict).guard(d.scope()))

    anyio.run(main)


async def _renew(d: Any) -> None:
    [(contract, revision)] = _rows(d, "SELECT contract_id, revision FROM contracts")
    await d.do("alice", "renew", contract, revision, d.clock.now() + 7200)


@pytest.mark.parametrize("strict", [True, False])
@pytest.mark.parametrize("name", ["renewed", "retired"])
def test_what_was_seen_is_not_held_against_a_contract_that_moved_on(deployment, monkeypatch, name, strict) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _undone(d, monkeypatch, strict=strict, at="next_piece",
                          then={"renewed": _renew, "retired": _task_retired}[name])
            assert _rows(d, HOLDS) == []
            assert _rows(d, "SELECT revision, status FROM contracts") == [
                (2, "active" if name == "renewed" else "retired")]
            assert _visibility(d).guard(d.scope()).validate(TASK).requires_revalidation == (name == "retired")

    anyio.run(main)


async def _revalidate(d: Any) -> None:
    await d.write("topic", "kafka partitions are 600")
    current = (await d.do("alice", "source", "topic")).revision
    await d.write("measured", "it is 600", source_refs=[current])
    [(contract, revision)] = _rows(d, "SELECT contract_id, revision FROM contracts WHERE task='shown'")
    await d.do("alice", "revalidate", contract, revision, ["measured"])


async def _register_again(d: Any) -> None:
    await d.write("topic", "kafka partitions are 600")
    await d.do("alice", "register", "shown", [Assumption("t", "topic")], d.clock.now() + 3600)


async def _renew_restored(d: Any) -> None:
    await d.write("topic", f"kafka partitions are {MARKER}")
    [(contract, revision)] = _rows(d, "SELECT contract_id, revision FROM contracts WHERE task='shown'")
    await d.do("alice", "renew", contract, revision, d.clock.now() + 7200)


async def _retire_shown(d: Any) -> None:
    [(contract, revision)] = _rows(d, "SELECT contract_id, revision FROM contracts WHERE task='shown'")
    await d.do("alice", "retire", contract, revision, "over")


@pytest.mark.parametrize("strict", [True, False])
@pytest.mark.parametrize("then", [_revalidate, _register_again, _renew_restored, _retire_shown])
def test_a_change_in_the_text_is_held_only_against_contracts_as_they_were(deployment, monkeypatch, then, strict) -> None:
    """The contract moves on after the check has read the changed text, and before it is recorded."""
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            await d.do("alice", "register", "shown", [Assumption("t", "topic")], d.clock.now() + 3600)
            [(first,)] = _rows(d, "SELECT contract_id FROM contracts WHERE task='shown'")
            emission = _emission(d, strict=strict)
            emission._task_id = "shown"
            await _rewrite(d)
            changed = (await d.do("alice", "source", "topic")).revision
            waiting = _once_seen(monkeypatch, d, "topic", changed, partial(then, d))
            with pytest.raises(ReadInterrupted):
                await anyio.to_thread.run_sync(emission.check)
            assert not waiting
            held = _rows(d, "SELECT contract_id, required_revision FROM holds")
            assert held == ([(first, changed)] if then is _register_again else [])
            if then in (_revalidate, _renew_restored):
                assert not _visibility(d).guard(d.scope()).validate("shown").requires_revalidation

    anyio.run(main)


@pytest.mark.parametrize("strict", [True, False])
def test_run_does_not_start_over_after_a_change_of_its_task(deployment, strict) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            await d.do("alice", "register", "shown", [Assumption("t", "topic")], d.clock.now() + 3600)

            async def undone() -> None:
                await _rewrite(d)
                changed = (await d.do("alice", "source", "topic")).revision
                _once_seen(patch, d, "topic", changed, partial(d.write, "topic", f"kafka partitions are {MARKER}"))

            provider = Provider(undone)
            with pytest.MonkeyPatch.context() as patch, pytest.raises(RevalidationRequired):
                await _read(d, api.run, guard=_visibility(d, strict=strict).guard(d.scope()), agent=_agent(), turn=QUERY,
                            adapter=provider, config=_config(d), k=2, task_id="shown")
            assert len(provider.contexts) == 1 and len(_rows(d, HOLDS)) == 1

    anyio.run(main)


@pytest.mark.parametrize("strict", [True, False])
def test_a_check_notices_a_sidecar_older_than_the_last_one_it_read(deployment, strict) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            older = d.state.path.read_bytes()
            emission = _emission(d, with_task=False, strict=strict)
            await _unrelated(d)
            emission.check()
            d.state.path.write_bytes(older)
            with pytest.raises(VisibilityUnavailable):
                emission.check()

    anyio.run(main)


@pytest.mark.parametrize("strict", [True, False])
def test_every_contract_of_a_task_keeps_what_was_seen(deployment, monkeypatch, strict) -> None:
    """The first contract fails already. That must not hide what the second one was checked against."""
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            await d.write("second", "a note for the second contract")
            await d.do("alice", "register", TASK, [Assumption("s", "second")], d.clock.now() + 3600)
            emission = _emission(d, strict=strict)
            await _task_only(d)
            await d.write("second", "a note for the second contract, corrected")
            changed = (await d.do("alice", "source", "second")).revision

            async def back() -> None:
                await d.write("second", "a note for the second contract")

            waiting = _once_seen(monkeypatch, d, "second", changed, back)
            with pytest.raises(ReadInterrupted):
                await anyio.to_thread.run_sync(emission.check)
            assert not waiting
            assert [row[0] for row in _rows(d, HOLDS)] == ["elsewhere", "second"]
            assert _rows(d, HOLDS)[1][1] == changed

    anyio.run(main)


def test_a_quarantine_during_the_last_check_keeps_the_answer_from_being_finished(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            armed: list[int] = []
            real = d.store.get_chunk_records_and_witness

            def slow(ids: Any, project: str) -> Any:
                if armed:
                    armed.clear()
                    anyio.from_thread.run(_hold, d)
                return real(ids, project)

            monkeypatch.setattr(d.store, "get_chunk_records_and_witness", slow)

            async def last() -> None:
                armed.append(1)

            pieces: list[str] = []
            with pytest.raises(ReadInterrupted):
                await _read(d, _drain, out=pieces, adapter=Marked(last=last), agent=_agent(), turn=QUERY,
                            config=_config(d), k=2, task_id=TASK)
            assert len(pieces) == 3 and not armed
            assert [t.turn_id for t in d.store.recent_turns(pipeline_id=PIPE, limit=9)] == ["t_old"]

    anyio.run(main)


def test_a_merge_between_the_two_store_reads_is_noticed(deployment) -> None:
    """Records are read before aliases, so a held text cannot slip into a shown chunk in between."""
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            await d.write("twin", "another text")
            await d.quarantine("twin")
            armed: list[int] = []

            class Merging(Counting):
                def __getattr__(self, method: str) -> Any:
                    found = super().__getattr__(method)

                    def call(*args: Any, **kwargs: Any) -> Any:
                        result = found(*args, **kwargs)
                        if armed:
                            armed.clear()
                            anyio.from_thread.run(_merge, d, "twin", "topic")
                        return result

                    return call

            emission = _emission(d, Merging(d.store))
            armed.append(1)
            with pytest.raises(ReadInterrupted):
                await anyio.to_thread.run_sync(emission.check)

    anyio.run(main)


@pytest.mark.parametrize("strict", [True, False])
def test_the_age_of_a_source_includes_the_time_the_check_takes(deployment, monkeypatch, strict) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            await d.do("alice", "register", TASK, [Assumption("f", "elsewhere", max_age_seconds=100)], d.clock.now() + 3600)
            emission = _emission(d, strict=strict)
            wall, late = time.time, [0.0]
            monkeypatch.setattr(time, "time", lambda: wall() + late[0])
            real = type(emission._store).basis_of

            def slowly(*args: Any, **kwargs: Any) -> Any:
                late[0] += 101
                d.clock.advance(101)
                return real(*args, **kwargs)

            monkeypatch.setattr(type(emission._store), "basis_of", slowly)
            with pytest.raises(ReadInterrupted):
                emission.check()

    anyio.run(main)


def test_a_slow_answer_from_the_store_makes_a_source_older_not_younger(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            await d.do("alice", "register", TASK, [Assumption("f", "elsewhere", max_age_seconds=100)], d.clock.now() + 3600)
            emission = _emission(d)
            wall, late = time.time, [0.0]
            monkeypatch.setattr(time, "time", lambda: wall() + late[0])
            real = Sources.records

            def slowly(*args: Any, **kwargs: Any) -> Any:
                found = real(*args, **kwargs)
                if "elsewhere" in found:
                    late[0] += 101
                    d.clock.advance(101)
                return found

            monkeypatch.setattr(Sources, "records", slowly)
            with pytest.raises(ReadInterrupted):
                emission.check()

    anyio.run(main)


def test_a_check_that_cannot_be_made_stops_the_answer(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            aside = d.state.path.with_suffix(".aside")

            async def lose() -> None:
                d.state.path.rename(aside)

            pieces: list[str] = []
            with pytest.raises(VisibilityUnavailable):
                await _read(d, _drain, out=pieces, adapter=Marked(lose), agent=_agent(), turn=QUERY, config=_config(d),
                            task_id=TASK)
            assert pieces == ["first "] and not d.state.path.exists(), "no empty sidecar takes its place"
            aside.rename(d.state.path)
            emission = _emission(d)
            d.state.path.rename(aside)
            d.directory.revoke("team", "alice")
            with pytest.raises(AccessDenied):  # who asks is settled before anything is opened
                emission.check()
            d.grant("alice")
            aside.rename(d.state.path)

            class Failing(Counting):
                broken = False

                def __getattr__(self, name: str) -> Any:
                    if self.broken:
                        raise RuntimeError("store is gone")
                    return super().__getattr__(name)

            store = Failing(d.store)
            emission = _emission(d, store)
            Failing.broken = True
            with pytest.raises(RuntimeError, match="store is gone"):
                emission.check()

    anyio.run(main)


# -- the same rules over any graph -----------------------------------------


@pytest.mark.parametrize("seed", range(12))
def test_any_mix_of_merges_copies_and_holds_is_judged_the_same(deployment, seed) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            rng = random.Random(seed)
            names = [f"n{i}" for i in range(24)]
            for i, name in enumerate(names):
                original = rng.choice(names[:i]) if i and rng.random() < 0.4 else None
                await d.write(name, f"fact {name}", raw_ref=original, base_trust=rng.choice([0.3, 0.9]),
                              expiry=d.clock.now() + 50 if rng.random() < 0.1 else None)
            for name in rng.sample(names, 3):
                await d.quarantine(name)
            merged = rng.sample(names[:12], 4)
            for loser, keeper in zip(merged, rng.sample(names[12:], 4)):
                await _merge(d, loser, keeper)
            await d.write("task_source", "a note for the task")
            await d.do("alice", "register", TASK, [Assumption("s", "task_source")], d.clock.now() + 3600)

            made = {}
            for strict in (True, False):
                guard = _visibility(d, strict=strict).guard(d.scope(), access_filter=AccessFilter(min_trust=0.5))
                protected = guard.store()
                readable = protected.readable_ids(names)
                emissions = {}
                for name in sorted(readable):
                    chunks = protected.get_chunks_by_ids([name])
                    if chunks:
                        emissions[name] = Emission(
                            protected, ShownParts(chunks, [], {name: "retrieval"}), task_id=TASK)
                made[strict] = (readable, emissions)
            assert made[True][0] == made[False][0] and made[True][1].keys() == made[False][1].keys()
            assert made[False][1], "a mix that hides everything would prove nothing"

            def verdicts(strict: bool) -> dict[str, bool]:
                out = {}
                for name, emission in made[strict][1].items():
                    try:
                        emission.check()
                        out[name] = True
                    except ReadInterrupted:
                        out[name] = False
                return out

            assert verdicts(True) == verdicts(False) == dict.fromkeys(made[True][1], True)
            for number in range(9):
                name = rng.choice(names)
                step = rng.choice(["hold", "merge_a_held_one", "rewrite", "clock"])
                if number == 8:  # one that certainly matters, whatever the others did
                    name, step = rng.choice(sorted(made[False][1])), "rewrite"
                if step == "hold":
                    with suppress(ConsistencyError):  # merged away or held already
                        await d.quarantine(name)
                elif step == "merge_a_held_one":
                    await d.write(f"extra{number}", f"extra {number}")
                    await d.quarantine(f"extra{number}")
                    await _merge(d, f"extra{number}", name)
                elif step == "rewrite" and name not in merged:  # the store refuses to bring one back
                    await d.write(name, f"fact {name}, corrected {number}")
                elif step == "clock":
                    d.clock.advance(10)
                now = verdicts(False)
                assert now == verdicts(True), step
            assert not now[name]

    anyio.run(main)
