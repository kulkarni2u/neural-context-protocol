"""Phase 6A: the change feed of a project, over every store, by every interface that serves it."""

from __future__ import annotations

import sys
from functools import partial
from pathlib import Path
from typing import Any

import anyio
import anyio.to_thread
import pytest

from ncp.consistency import (
    Assumption, AsyncConsistency, Comparison, WalkLimits,
)
from ncp.consistency.errors import (
    NotFound,
)
from ncp.consistency.sources import AsyncStoreBridge
from ncp.consistency.witness import configured_witness
from ncp.context_policy import AccessFilter
from ncp.integration import enrol
from ncp.integration.changes import explain, poll, risk_policy, switch
from ncp.stores.factory import create_store
from ncp.types import DecisionRecord, TurnRecord

from test_interfaces import _configure
from test_visibility import PIPE, _bind, _visibility

sys.path.append(str(Path(__file__).parents[1] / "consistency"))  # appended: there is a conftest there as well

DAY = 86400.0
CHANGES = "[knowledge.changes]\nenabled = true\n"
SCENARIO = "demo-kafka"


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
            assert "250" not in str(found) and "secret" not in str(found)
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
