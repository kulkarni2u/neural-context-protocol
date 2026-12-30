"""Phase 6A: the change feed of a project, over every store, by every interface that serves it."""

from __future__ import annotations

import json
import logging
import re
import sys
from functools import partial
from pathlib import Path
from typing import Any

import anyio
import anyio.to_thread
import pytest

import ncp.mcp.server as server
from ncp.consistency import Assumption, AsyncConsistency, Comparison, MaintenanceLimits, Sidecar, WalkLimits
from ncp.consistency.changes import parse_page
from ncp.consistency.errors import (
    AccessDenied, ConsistencyError, CursorRejected, FeedOff, InvalidInput, NotFound, TransitionRefused,
)
from ncp.consistency.sources import AsyncStoreBridge
from ncp.consistency.witness import configured_witness
from ncp.context_policy import AccessFilter
from ncp.integration import VisibilityUnavailable, enrol, reopen
from ncp.integration.changes import explain, poll, risk_policy, switch
from ncp.principals import PIPELINE_SCOPED_TOOLS
from ncp.stores.factory import create_store
from ncp.types import DecisionRecord, TurnRecord

from test_interfaces import Server, _cli, _configure, mcp_principal
from test_visibility import PIPE, _bind, _visibility

sys.path.append(str(Path(__file__).parents[1] / "consistency"))  # appended: there is a conftest there as well
from feed_client import FeedClient  # noqa: E402

DAY = 86400.0
CHANGES = "[knowledge.changes]\nenabled = true\n"
EMPTY = {"events": [], "has_more": False, "resync_required": False}


async def _start(d: Any, *, extra: str = "", feed: bool = True) -> Any:
    """A bound and enrolled project with one source, one task of alice on it, and the feed on."""
    config = _configure(d, extra=CHANGES + extra)
    d.config = config
    _bind(d)
    await _admin(d, enrol)
    await d.write("kafka", {"partition_count": 250})
    await d.write("disk", {"partition_count": 250})
    d.contract = await _register(d, "size", "kafka")
    if feed:
        await _admin(d, switch, "on")
    return config


async def _admin(d: Any, function: Any, *args: Any, principal: str = "rita", **kwargs: Any) -> Any:
    return await anyio.to_thread.run_sync(partial(
        function, d.config, d.store, *args, pipeline_id=PIPE, principal=principal, directory=d.directory,
        clock=d.clock, **kwargs))


async def _act(d: Any, who: str, method: str, *args: Any, risks: Any = None, **kwargs: Any) -> Any:
    store = AsyncStoreBridge(d.store) if d.is_async else d.store
    guarded: Any = await AsyncConsistency.open(
        d.state.path, store=d.store, directory=d.directory, clock=d.clock, scope=d.scope(who),
        witness=configured_witness(d.config, store), risks=risks)
    return await getattr(guarded, method)(*args, **kwargs)


async def _register(d: Any, task: str, source: str, who: str = "alice", lasts: float = DAY) -> Any:
    return await _act(d, who, "register", task, [
        Assumption("partitions", source, Comparison.equals("partition_count", 250))], d.clock.now() + lasts)


async def _work(d: Any, **options: Any) -> Any:
    """One pass of the maintenance worker, set up as its command sets it up."""
    store = create_store(d.config)  # the command has the sync one on every backend
    risks = risk_policy(d.config, store, d.state.path, directory=d.directory, clock=d.clock,
                        witness=configured_witness(d.config, store))
    report = await _act(d, "rita", "run_once", dry_run=False, risks=risks, **options)
    assert not report.errors, report
    return report


async def _guarded(d: Any, function: Any, *args: Any, who: str = "alice", narrow: AccessFilter | None = None) -> Any:
    guard = _visibility(d, config=d.config).guard(d.scope(who), access_filter=narrow)
    if d.is_async:
        return await guard.call(lambda guard: function(guard, *args))
    return await anyio.to_thread.run_sync(partial(function, guard, *args))


async def _page(d: Any, cursor: str | None = None, who: str = "alice", limit: int = 50) -> dict[str, Any]:
    return await _guarded(d, poll, cursor, limit, who=who)


def _said(value: Any) -> str:
    """Without the random ids, in which any number may occur."""
    return re.sub(r"(ev_|c1\.)[0-9a-z_.]+|(?<=ctr_)[0-9a-f]+", "", json.dumps(value))


# -- what is behind an event ----------------------------------------------------


def test_an_explanation_follows_stored_links_and_nothing_else(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            for name in ("plan", "secret-plan"):
                await d.write(name, {"partition_count": 250})
                await d.edge(name, "kafka")
            await d.write("remark", {"partition_count": 250})
            await d.edge("remark", "kafka", "supports")
            await _register(d, "size", "plan")
            await _register(d, "theirs", "plan", "bob")
            for name, chunks in (("d1", ["plan"]), ("d2", ["secret-plan", "plan"]), ("d3", ["disk"]), ("d4", [])):
                await d.raw("record_decision_record", DecisionRecord(
                    decision_id=name, schema_id="open", slot="s", pipeline_id=PIPE, choice="yes", confidence=0.9,
                    chunk_ids=chunks, rationale="because of 250"))
            assert (await d.raw("get_decision", "d2")).chunk_ids == ["secret-plan", "plan"]
            start = (await _page(d))["next_cursor"]
            await d.write("kafka", {"partition_count": 500})
            await _work(d)
            [event] = (await _page(d, start))["events"]
            await d.quarantine("secret-plan")

            found = await _guarded(d, explain, event["event_id"])
            links = {(link["from"], link["to"].split("_")[0], link["relation"]) for link in found["links"]}
            assert found["complete"] and found["task_id"] == "size" and links == {
                ("chunk:kafka", "contract:ctr", "assumes"), ("chunk:kafka", "chunk:plan", "derived_from"),
                ("chunk:plan", "contract:ctr", "assumes"), ("chunk:plan", "decision:d1", "considered")}
            assert "250" not in _said(found) and "secret" not in _said(found)
            # An event is known to its owner only, and a filter of the request counts.
            with pytest.raises(NotFound):
                await _guarded(d, explain, event["event_id"], who="bob")
            narrowed = await _guarded(d, explain, event["event_id"], narrow=AccessFilter(allowed_src=frozenset()))
            assert narrowed["links"] == [] and narrowed["complete"]

    anyio.run(main)


def test_an_explanation_of_a_walk_that_was_cut_short_says_so(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            for n in range(4):
                await d.write(f"dep{n}", "x")
                await d.edge(f"dep{n}", f"dep{n - 1}" if n else "kafka")
            old = (await _act(d, "alice", "source", "kafka")).revision
            await d.write("kafka", {"partition_count": 500})
            new = (await _act(d, "alice", "source", "kafka")).revision
            await _act(d, "rita", "ingest", "c1", "kafka", old, new, limits=WalkLimits(max_nodes=1))
            [event] = d.state_rows("SELECT event_id FROM change_events WHERE kind='source_changed'")
            assert not (await _guarded(d, explain, event[0]))["complete"]
            await _act(d, "rita", "resume", "c1")
            found = await _guarded(d, explain, event[0])
            assert found["complete"] and {"from": "chunk:dep2", "to": "chunk:dep3", "relation": "derived_from"} in found["links"]

    anyio.run(main)


@pytest.mark.parametrize("change", ["hold", "validate", "renew", "expiry"])
def test_every_kind_of_event_can_be_explained(deployment, kind, change) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            contract = d.contract.contract_id
            if change == "hold":
                await _act(d, "rita", "transition", "kafka", 0, "wrong", to="quarantined")
            elif change == "validate":
                await d.write("kafka", {"partition_count": 500})
                await _act(d, "alice", "validate", contract, 1)
            elif change == "renew":
                await _act(d, "alice", "renew", contract, 1, d.clock.now() + 2 * DAY)
            else:
                d.clock.advance(DAY - 60)
                await _work(d)
            [event] = d.state_rows("SELECT event_id FROM change_events")
            links = (await _guarded(d, explain, event[0]))["links"]
            # The held chunk itself is not named to its reader, not even here.
            assert links == ([] if change == "hold" else [
                {"from": "chunk:kafka", "to": f"contract:{contract}", "relation": "assumes"}])

    anyio.run(main)


async def _behind(d: Any, event_id: str, **options: Any) -> tuple[set[tuple[str, str]], bool]:
    """The links from chunks to contracts that explain an event, and whether that is all."""
    found = await _guarded(d, explain, event_id, **options)
    return {(link["from"].partition(":")[2], link["to"].partition(":")[2]) for link in found["links"]
            if link["to"].startswith("contract:")}, found["complete"]


def _latest(d: Any) -> str:
    return str(d.state_rows("SELECT event_id FROM change_events ORDER BY rowid DESC LIMIT 1")[0][0])


async def _event(d: Any, how: str, contract: str) -> str:
    """An event of alice's contract on ``kafka``, made in one of the ways there are."""
    if how == "contract":
        await _act(d, "alice", "renew", contract, 1, d.clock.now() + 2 * DAY)
    elif how == "hold":
        await _act(d, "rita", "transition", "kafka", 0, "wrong", to="quarantined")
        await d.release("kafka", 1)
    elif how == "hold-all":
        reviewer = await AsyncConsistency.open(
            d.state.path, store=d.store, directory=d.directory, clock=d.clock, scope=d.scope("rita"),
            witness=configured_witness(d.config, AsyncStoreBridge(d.store) if d.is_async else d.store))
        await anyio.to_thread.run_sync(partial(reviewer._guarded.contracts.hold_active, "incident", d.scope("rita")))
    elif how == "due":
        d.clock.advance(DAY - 60)
        await _work(d)
    else:
        await d.write("kafka", {"partition_count": 250, "changed": True})
        await (_work(d) if how == "source" else _act(d, "alice", "validate", contract, 1))
    return _latest(d)


@pytest.mark.parametrize("how", ["contract", "hold", "hold-all", "due", "source", "validate"])
def test_a_contract_that_replaces_another_does_not_change_what_was_behind_an_event(deployment, kind, how) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            old = d.contract.contract_id
            event = await _event(d, how, old)
            before = await _guarded(d, explain, event)
            assert await _behind(d, event) == ({("kafka", old)}, True)

            [[revision]] = d.state_rows("SELECT revision FROM contracts WHERE contract_id=?", old)
            await _act(d, "alice", "retire", old, revision, "replaced")
            retired = _latest(d)
            new = (await _act(d, "alice", "register", "size", [
                Assumption("partitions", "disk", Comparison.equals("partition_count", 250)),
                Assumption("same", "kafka", Comparison.equals("partition_count", 250)),
            ], d.clock.now() + DAY)).contract_id
            assert await _guarded(d, explain, event) == before
            assert await _behind(d, retired) == ({("kafka", old)}, True)
            assert await _behind(d, _latest(d)) == ({("disk", new), ("kafka", new)}, True)

    anyio.run(main)


@pytest.mark.parametrize("how", ["contract", "source"])
def test_new_evidence_for_a_contract_does_not_change_what_was_behind_an_event(deployment, kind, how) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            contract = d.contract.contract_id
            if how == "source":
                await _replace_kafka(d)
                await _work(d)
            else:
                await _act(d, "alice", "renew", contract, 1, d.clock.now() + 2 * DAY)
            event = _latest(d)
            before = await _guarded(d, explain, event)
            assert await _behind(d, event) == ({("kafka", contract)}, True)
            if how == "contract":
                await _replace_kafka(d)
                await _work(d)

            token = (await _act(d, "alice", "source", "kafka")).revision
            assert token.startswith("kafka-2@")
            await d.write("proof", "measured again", source_refs=[token])
            [[revision]] = d.state_rows("SELECT revision FROM contracts WHERE contract_id=?", contract)
            assert (await _act(d, "alice", "revalidate", contract, revision, ["proof"])).valid
            assert await _guarded(d, explain, event) == before
            assert await _behind(d, _latest(d)) == ({("kafka", contract), ("kafka-2", contract)}, True)

    anyio.run(main)


async def _replace_kafka(d: Any) -> None:
    await d.write("kafka-2", {"partition_count": 250, "changed": True})
    await d.raw("supersede", "kafka", "kafka-2")


@pytest.mark.parametrize("how", ["contract", "hold", "source"])
def test_an_event_without_its_history_is_not_explained_by_what_is_there_now(deployment, kind, how) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            event = await _event(d, how, d.contract.contract_id)
            with d.state.transaction() as connection:  # as the first candidate of this version recorded them
                connection.execute("UPDATE change_events SET change=substr(change, 1, instr(change || char(10), char(10))-1)")
            assert await _behind(d, event) == (set(), False)

    anyio.run(main)


def test_what_was_behind_an_event_is_shown_only_as_far_as_it_may_be_read_now(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            contract = (await _act(d, "alice", "register", "size", [
                Assumption("a", "kafka", Comparison.equals("partition_count", 250)),
                Assumption("b", "disk", Comparison.equals("partition_count", 250))], d.clock.now() + DAY)).contract_id
            event = _latest(d)
            assert await _behind(d, event) == ({("kafka", contract), ("disk", contract)}, True)
            await _act(d, "alice", "retire", contract, 1, "over")
            await d.quarantine("disk")
            found = await _guarded(d, explain, event)
            assert "disk" not in str(found) and await _behind(d, event) == ({("kafka", contract)}, True)
            assert await _behind(d, event, narrow=AccessFilter(allowed_src=frozenset())) == (set(), True)
            with pytest.raises(NotFound):
                await _guarded(d, explain, event, who="bob")
            d.grant("alice", pipelines=("another",))
            with pytest.raises(AccessDenied):
                await _guarded(d, explain, event)

    anyio.run(main)


# -- measured drift -----------------------------------------------------------------


async def _turn(d: Any, number: int, task: str, result: str, source: str = "disk", slot: str = "s1") -> None:
    from ncp.consistency.sources import revision_token

    record = (await d.raw("get_chunk_records_by_ids", [source]))[source]["chunk"]
    await d.raw("log_turn_record", TurnRecord(
        turn_id=f"t{number}", agent_id="alice", pipeline_id=PIPE, conscious_hash="h", slot=slot, intent="i", task=task,
        result=result, result_summary=result, result_full=result, created_at=1_700_000_000 + number))
    await d.raw("link_turn_chunks", f"t{number}", [source], relation="retrieved")
    await d.raw("link_turn_sources", f"t{number}", {source: revision_token(record).rpartition("@")[2]})


OFF = "[drift]\ndrift_computed_enabled = false\n"
ON = "[drift]\ndrift_computed_enabled = true\ndrift_window_turns = 2\n"


@pytest.mark.parametrize("case", ["drifting", "on topic", "off", "too few", "hidden", "reported only"])
def test_only_measured_and_repeated_drift_is_a_warning(deployment, kind, case) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            config = await _start(d, extra=OFF if case == "off" else ON)
            assert config.knowledge.changes.drift_readings == 3
            await d.write("private", "x")
            start = (await _page(d))["next_cursor"]
            rounds = 1 if case == "too few" else 3
            for n in range(rounds):
                other = "size s1 again" if case in ("on topic", "reported only") else "lunch menu"
                for step in range(2):
                    await _turn(d, 10 * n + step, "elsewhere", other, "private" if case == "hidden" else "disk",
                                "s1" if case in ("on topic", "reported only") else "s2")
                await _turn(d, 10 * n + 5, "size", "unrelated words")
            if case == "hidden":
                await d.quarantine("private")
            if case == "reported only":
                from ncp.types import ConsciousBlock

                block = ConsciousBlock(agent_id="alice", role="r", task="size", slot="s1", intent="i",
                                       pipeline_id=PIPE, owns=[], must_not=[], drift_score=1.0)
                await d.raw("log_conscious", block, snapshot_hash="h")
            for _ in range(2):
                await _work(d)
            page = await _page(d, start)
            kinds = [e["kind"] for e in page["events"]]
            assert kinds == (["drift_risk"] if case == "drifting" else [])
            assert (await _act(d, "alice", "validate", d.contract.contract_id, 1)).valid

    anyio.run(main)


# -- one feed, every interface -----------------------------------------------------


async def _tool(d: Any, who: str, cursor: str | None, mcp: Server | None = None, **args: Any) -> Any:
    mcp = mcp or Server(d)
    token = server._CURRENT_PRINCIPAL.set(mcp_principal(mcp, who))
    try:
        found = await mcp("ncp_knowledge_changes", **{"pipeline_id": PIPE, "cursor": cursor, **args})
    finally:
        server._CURRENT_PRINCIPAL.reset(token)
    return json.loads(json.dumps(found))


async def _tool_status(d: Any, who: str, task: str) -> Any:
    mcp = Server(d)
    token = server._CURRENT_PRINCIPAL.set(mcp_principal(mcp, who))
    try:
        return await mcp("ncp_knowledge_status", pipeline_id=PIPE, task_id=task)
    finally:
        server._CURRENT_PRINCIPAL.reset(token)


async def _command(d: Any, *args: str) -> tuple[int, Any]:
    return await anyio.to_thread.run_sync(partial(_cli, d, *args))


def test_python_cli_and_mcp_serve_the_same_page(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            for who in ("alice", "bob"):
                start = await _page(d, who=who)
                assert start["resync_required"] and start["events"] == [] and not start["has_more"]
            await _register(d, "theirs", "kafka", "bob")
            start = (await _page(d))["next_cursor"]
            await d.write("kafka", {"partition_count": 500})
            await _work(d)
            page = await _page(d, start)
            assert set(page) == {"version", "pipeline_id", "events", "next_cursor", "has_more", "resync_required"}
            [event] = page["events"]
            assert (event["task_id"], event["kind"], event["signal"], event["reason"], event["revision"]) == (
                "size", "source_changed", "recheck", "revision_changed", 2)
            assert await _tool(d, "alice", start) == page
            code, printed = await _command(d, "changes", "--pipeline", PIPE, "--cursor", start)
            assert (code, printed) == (0, page)
            code, printed = await _command(d, "explain", "--pipeline", PIPE, "--event", event["event_id"])
            assert code == 0 and printed == await _guarded(d, explain, event["event_id"])
            code, printed = await _command(d, "explain", "--pipeline", PIPE, "--event", "ev_nothing")
            assert (code, printed) == (1, {"available": False, "error": "not_found"})
            # A cursor belongs to whom it was given.
            assert await _tool(d, "bob", start) == {"available": False, "error": "cursor_rejected"}
            code, printed = await _command(d, "changes", "--pipeline", PIPE, "--principal", "bob", "--cursor", start)
            assert (code, printed) == (1, {"available": False, "error": "cursor_rejected"})

    anyio.run(main)


def test_the_tool_is_there_only_with_its_own_switch(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            for extra, profile, there in (("", "full", False), (CHANGES, "full", True), (CHANGES, "standard", True),
                                          (CHANGES, "core", False), ("[knowledge.changes]\n", "full", False)):
                config = _configure(d, profile=profile, extra=extra)
                mcp = Server(d)
                assert ("ncp_knowledge_changes" in mcp.tools) is there
                narrowed = server.narrow_tools(server.tools_for_config(config), profile="standard")
                assert ("ncp_knowledge_changes" in {t["name"] for t in narrowed}) is there
                assert ("ncp_knowledge_changes" in server.make_handlers(mcp.store, config=config)) is (extra == CHANGES)
            code, out = await _command(d, "changes", "--pipeline", PIPE)
            assert code == 2 and "[knowledge.changes]" in out

    anyio.run(main)


def test_what_cannot_be_served_is_refused_by_code(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d, feed=False)
            assert await _tool(d, "alice", None) == {"available": False, "error": "changes_off"}
            await _admin(d, switch, "on")
            assert await _tool(d, "alice", "c10") == {"available": False, "error": "cursor_rejected"}
            assert await _tool(d, "alice", None, pipeline_id="elsewhere") == {
                "available": False, "error": "access_denied"}
            for bad in (0, 101, -1, "5", True, 1.5, None):
                with pytest.raises(ValueError):
                    await _tool(d, "alice", None, limit=bad)
            for pipeline in (None, "", "with space", 7):
                with pytest.raises(ValueError):
                    await _tool(d, "alice", None, pipeline_id=pipeline)
            d.state.path.rename(d.state.path.with_suffix(".away"))
            refused = await _tool(d, "alice", None)
            assert refused == {"available": False, "error": "visibility_unavailable"}

    anyio.run(main)


def test_reading_writes_nothing(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            cursor = (await _page(d))["next_cursor"]
            await d.write("kafka", {"partition_count": 500})
            d.clock.advance(2 * DAY)  # and the contract has run out, which nobody has noticed
            before = d.state.path.read_bytes()
            for _ in range(3):
                page = await _page(d, cursor)
                assert {key: page[key] for key in EMPTY} == EMPTY
            assert d.state.path.read_bytes() == before
            # Only a check of the task tells, with or without a feed.
            assert not (await _act(d, "alice", "validate", d.contract.contract_id, 1)).valid

    anyio.run(main)


# -- who may see what, at the moment of delivery --------------------------------------


def test_access_that_ended_after_the_event_ends_the_delivery(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            cursor = (await _page(d))["next_cursor"]
            await d.write("kafka", {"partition_count": 500})
            await _work(d)
            d.grant("alice", pipelines=("another",))
            with pytest.raises(AccessDenied):
                await _page(d, cursor)
            [event] = d.state_rows("SELECT event_id FROM change_events")
            with pytest.raises(AccessDenied):
                await _guarded(d, explain, event[0])
            d.grant("alice")
            assert len((await _page(d, cursor))["events"]) == 1

    anyio.run(main)


def test_access_that_ends_while_the_page_is_read_gives_no_page(deployment, kind, monkeypatch) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            from ncp.integration import changes
            real = changes.changes_page

            def revoked(*args: Any, **kwargs: Any) -> Any:
                raise AssertionError("read after the access had ended")

            opened = Sidecar.read

            def read(self: Sidecar) -> Any:
                d.grant("alice", pipelines=("another",))
                return opened(self)

            monkeypatch.setattr(changes, "changes_page", revoked)
            monkeypatch.setattr(Sidecar, "read", read)
            with pytest.raises(ConsistencyError) as refused:
                await _page(d)
            assert refused.value.code == "access_denied"
            monkeypatch.setattr(changes, "changes_page", real)

    anyio.run(main)


def test_a_hold_after_the_event_hides_the_source_and_not_the_need_for_a_check(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            await _register(d, "elsewhere", "disk", "bob")
            starts = {who: (await _page(d, who=who))["next_cursor"] for who in ("alice", "bob")}
            await d.write("kafka", {"partition_count": 500})
            await _work(d)
            await _act(d, "rita", "transition", "kafka", 0, "SECRET reason", to="quarantined")
            page = await _page(d, starts["alice"])
            assert [e["kind"] for e in page["events"]] == ["source_changed", "hold_changed"]
            assert not any(word in _said(page) for word in ("kafka", "SECRET", "500", "ctr_", "rita", "bob"))
            for event in page["events"]:
                found = await _guarded(d, explain, event["event_id"])
                assert "SECRET" not in str(found) and all("kafka" not in link["from"] for link in found["links"])
            # Nobody else's page tells that anything happened.
            assert {k: v for k, v in (await _page(d, starts["bob"], who="bob")).items() if k in EMPTY} == EMPTY

    anyio.run(main)


def test_a_walk_that_is_not_finished_asks_for_a_check_of_everything(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            for n in range(3):
                await d.write(f"dep{n}", {"partition_count": 250})
                await d.edge(f"dep{n}", f"dep{n - 1}" if n else "kafka")
            await _register(d, "last", "dep2")
            cursor = (await _page(d))["next_cursor"]
            old = (await _act(d, "alice", "source", "kafka")).revision
            await d.write("kafka", {"partition_count": 500})
            new = (await _act(d, "alice", "source", "kafka")).revision
            await _act(d, "rita", "ingest", "c1", "kafka", old, new, limits=WalkLimits(max_nodes=1))
            page = await _page(d, cursor)
            assert page["resync_required"] and page["events"] == []
            await _act(d, "rita", "resume", "c1")
            page = await _page(d, page["next_cursor"])
            assert "last" in {e["task_id"] for e in page["events"]} and not page["resync_required"]

    anyio.run(main)


# -- restores -------------------------------------------------------------------------


def test_after_a_restore_nothing_is_served_until_it_is_closed_and_then_everything_is_checked(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            client_cursor = (await _page(d))["next_cursor"]
            backup = d.state.backup(d.project / "backup.db")
            await d.write("kafka", {"partition_count": 500})
            await _work(d)
            page = await _page(d, client_cursor)
            assert len(page["events"]) == 1
            # The file as it was before the event: its cursors look right, so the witness has to tell.
            d.state.path.write_bytes(backup.read_bytes())
            for cursor in (None, client_cursor, page["next_cursor"]):
                with pytest.raises(VisibilityUnavailable):
                    await _page(d, cursor)
            assert await _tool(d, "alice", client_cursor) == {"available": False, "error": "visibility_unavailable"}
            with pytest.raises(TransitionRefused):
                await _admin(d, switch, "on")

            incident = (await _admin(d, reopen, reason="", evidence_ids=(), dry_run=True))["incident"]
            await d.write("proof", "looked into it", written_by="rita", source_refs=[incident])
            report = await _admin(d, reopen, reason="restored", evidence_ids=["proof"], no_missing_holds=True)
            assert report["closed"]
            for cursor in (client_cursor, page["next_cursor"]):
                found = await _page(d, cursor)
                assert found["resync_required"] and found["events"] == [] and not found["has_more"]
            # Closing the recovery has found the change again, so the check that is asked for sees it.
            status = await _tool_status(d, "alice", "size")
            assert status["requires_revalidation"]
            await d.write("kafka", {"partition_count": 750})
            await _work(d)
            [later] = (await _page(d, found["next_cursor"]))["events"]
            assert later["task_id"] == "size"
            assert len({row[0] for row in d.state_rows("SELECT event_id FROM change_events")}) == 2

    anyio.run(main)


# -- the switch -------------------------------------------------------------------------


def test_only_a_reviewer_of_an_enrolled_project_can_turn_it_on(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            d.config = _configure(d, extra=CHANGES)
            _bind(d)
            with pytest.raises(TransitionRefused, match="witness"):
                await _admin(d, switch, "on")
            await _admin(d, enrol)
            for to in ("on", "off", "remove"):
                with pytest.raises(AccessDenied):
                    await _admin(d, switch, to, principal="alice")
            assert await _admin(d, switch, "off") == {"recording": False, "changed": False, "schema_version": 1}
            assert await _admin(d, switch, "on") == {"recording": True, "changed": True, "schema_version": 2}
            cursor = (await _page(d))["next_cursor"]
            assert (await _admin(d, switch, "off"))["changed"]
            with pytest.raises(FeedOff):
                await _page(d, cursor)
            assert (await _admin(d, switch, "remove"))["schema_version"] == 1
            assert (await _admin(d, switch, "on"))["schema_version"] == 2
            assert (await _page(d, cursor))["resync_required"]
            with pytest.raises(CursorRejected):
                await _page(d, cursor[:-1] + ("0" if cursor[-1] != "0" else "1"))
            with pytest.raises(InvalidInput):
                await _page(d, cursor, limit=0)

    anyio.run(main)


def test_the_commands_of_an_operator(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d, feed=False)
            as_rita = ("--pipeline", PIPE, "--principal", "rita")
            code, out = await _command(d, "feed", "on", "--pipeline", PIPE, "--principal", "alice")
            assert code == 2 and out["error"] == "access_denied"
            code, out = await _command(d, "feed", "on", *as_rita)
            assert (code, out) == (0, {"recording": True, "changed": True, "schema_version": 2})
            code, out = await _command(d, "changes", "--pipeline", PIPE)
            assert code == 0 and out["resync_required"]
            assert (await _command(d, "changes", "--pipeline", PIPE, "--limit", "0"))[0] == 2
            code, out = await _command(d, "feed", "remove", *as_rita)
            assert (code, out["schema_version"]) == (0, 1)
            assert await _command(d, "changes", "--pipeline", PIPE) == (
                1, {"available": False, "error": "changes_off"})

    anyio.run(main)


# -- at the same time -------------------------------------------------------------------


def test_readers_and_writers_at_the_same_time_lose_nothing(deployment, kind) -> None:
    """Contracts are renewed by several writers while a client follows with small pages and crashes in between."""
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            contracts = [await _register(d, f"task{n}", "disk") for n in range(4)]
            answers: list[Any] = []

            async def renew(contract: Any) -> None:
                for revision in range(1, 6):
                    await _act(d, "alice", "renew", contract.contract_id, revision, d.clock.now() + DAY + revision)

            async def follow(client: FeedClient, done: anyio.Event) -> None:
                async def fetch_once(crash: bool) -> bool:
                    try:
                        page = await _page(d, client.cursor, limit=client.limit)
                    except VisibilityUnavailable as exc:  # may refuse while many write, never answer wrongly
                        page = {"available": False, "error": exc.code}
                    answers.append(page)
                    client.fetch = lambda request: page
                    return client.step(crash=crash)

                for n in range(10_000):
                    last = done.is_set()
                    more = await fetch_once(n % 3 == 0)
                    if last and not more and n % 3 and not client.rejected_last:
                        return
                    await anyio.sleep(0)

            client = _Counting(fetch=lambda request: None, pipeline_id=PIPE, limit=3)
            await _until_started(d, client)
            done = anyio.Event()
            async with anyio.create_task_group() as group:
                group.start_soon(follow, client, done)
                async with anyio.create_task_group() as writers:
                    for contract in contracts:
                        writers.start_soon(renew, contract)
                done.set()
            stored = d.state_rows("SELECT event_id FROM change_events WHERE seq>? ORDER BY seq", client.since)
            assert [e.event_id for e in client.events] == [row[0] for row in stored] and len(stored) == 20
            for contract in contracts:
                revisions = [e.revision for e in client.events if e.task_id == contract.task]
                assert revisions == [2, 3, 4, 5, 6]

    anyio.run(main)


class _Counting(FeedClient):
    since = 0
    rejected_last = False

    def step(self, *, crash: bool = False) -> bool:
        before = self.rejected
        more = super().step(crash=crash)
        self.rejected_last = self.rejected > before
        return more


async def _until_started(d: Any, client: Any) -> None:
    page = await _page(d, limit=client.limit)
    client.fetch = lambda request: page
    client.step()
    [[client.since]] = d.state_rows("SELECT COALESCE(MAX(seq),0) FROM change_events")


def test_a_client_never_logs_what_an_event_is_about(deployment, kind, caplog) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _start(d)
            await d.write("kafka", "SECRET partitions")
            with caplog.at_level(logging.DEBUG, logger="ncp"):
                cursor = (await _page(d))["next_cursor"]
                await _work(d, limits=MaintenanceLimits(500, 50, 30.0))
                await _act(d, "rita", "transition", "kafka", 0, "SECRET reason", to="quarantined")
                await _page(d, cursor)
            assert "SECRET" not in caplog.text

    anyio.run(main)


# -- the published contract ------------------------------------------------------------


def test_the_published_schema_is_what_is_served() -> None:
    from ncp.consistency.changes import ChangePage

    published = json.loads((Path(__file__).parents[2] / "docs" / "integration" / "changes.schema.json").read_text())
    assert published == ChangePage.model_json_schema()
    page = parse_page({"version": 1, "pipeline_id": PIPE, "events": [], "next_cursor": "c1", "has_more": False,
                       "resync_required": True}, PIPE)
    assert set(published["properties"]) == set(page.model_dump())
    tool = server.CHANGES_MCP_TOOL["inputSchema"]
    assert "ncp_knowledge_changes" in PIPELINE_SCOPED_TOOLS
    assert tool["required"] == ["pipeline_id"] and set(tool["properties"]) == {"pipeline_id", "cursor", "limit"}  # type: ignore[index]


def test_the_example_pages_match_the_published_schema() -> None:
    schema = json.loads((Path(__file__).parents[2] / "docs" / "integration" / "changes.schema.json").read_text())
    guide = (Path(__file__).parents[2] / "docs" / "integration" / "changes.md").read_text()
    [example] = re.findall(r'^\{"version".*?\n```', guide, re.S | re.M)
    assert set(json.loads(example.removesuffix("```"))) == set(schema["properties"])
    parse_page(json.loads(example.removesuffix("```")), "demo-kafka")
