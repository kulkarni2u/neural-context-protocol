"""Phase 6A: how far a change reaches, and what the clock and drift are warned about."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import json
import pytest

from ncp.consistency import Assumption, Comparison, MaintenanceLimits, Scope, WalkLimits
from ncp.consistency.changes import Retention, changes_page
from ncp.consistency.maintenance import _Pass
from ncp.consistency.errors import InvalidInput
from ncp.consistency.risks import RiskPolicy

from feed_client import FeedClient

HOUR = 3600.0
TOPIC = {"partition_count": 250}


@pytest.fixture
def feed(world: Any) -> Any:
    world.write("kafka", TOPIC)
    world.write("disk", TOPIC)
    world.as_("rita").enable_changes()
    return world


def _register(world: Any, task: str = "size", source: str = "kafka", who: str = "alice", lasts: float = 24 * HOUR,
              **options: Any) -> Any:
    return world.as_(who).register(
        task, [Assumption("a", source, Comparison.equals("partition_count", 250), **options)],
        world.clock.now() + lasts)


def _client(world: Any, who: str = "alice") -> FeedClient:
    def fetch(request: dict[str, Any]) -> dict[str, Any]:
        scope = Scope("team", "pipe", who)
        complete = not world.as_("rita").impacts.incomplete(world.as_("rita").scope)
        with world.state.read() as connection:
            return changes_page(connection, scope, "project", request["cursor"], request["limit"], complete=complete)

    client = FeedClient(fetch, "pipe")
    client.step()
    return client


def _pass(world: Any, risks: RiskPolicy | None = None, **limits: Any) -> Any:
    options = {} if risks is None else {"risks": risks}
    return world.as_("rita", **options).run_once(dry_run=False, limits=MaintenanceLimits(**limits) if limits else None)


def _kinds(client: FeedClient) -> list[tuple[str, str]]:
    client.drain()
    found, client.events = [(e.task_id, e.kind) for e in client.events], []
    return found


# -- how far a change reaches -------------------------------------------------


def test_a_task_behind_several_links_is_told_once(feed: Any) -> None:
    """kafka -> plan -> (left, right) -> sum, and back to plan."""
    for name in ("plan", "left", "right", "sum"):
        feed.write(name, TOPIC)
    for child, parent in (("plan", "kafka"), ("left", "plan"), ("right", "plan"), ("sum", "left"), ("sum", "right"),
                          ("plan", "sum")):
        feed.edge(child, parent)
    _register(feed, "size", "sum")
    _register(feed, "other", "disk")
    client = _client(feed)
    feed.write("kafka", {"partition_count": 500})
    _pass(feed)
    assert _kinds(client) == [("size", "source_changed")]


def test_a_link_that_is_only_a_candidate_is_not_followed(feed: Any) -> None:
    feed.write("remark", TOPIC)
    feed.edge("remark", "kafka", "supports")
    _register(feed, "size", "remark")
    client = _client(feed)
    before = feed.revision("kafka")
    feed.write("kafka", {"partition_count": 500})
    feed.as_("rita").ingest("c1", "kafka", before, feed.revision("kafka"))
    assert _kinds(client) == []


def test_until_a_walk_is_finished_every_page_asks_for_a_check(feed: Any) -> None:
    for index in range(6):
        feed.write(f"step{index}", TOPIC)
        feed.edge(f"step{index}", f"step{index - 1}" if index else "kafka")
    _register(feed, "near", "step0")
    _register(feed, "far", "step5")
    ahead, client = _client(feed), _client(feed)
    before = feed.revision("kafka")
    feed.write("kafka", {"partition_count": 500})
    rita = feed.as_("rita", limits=WalkLimits(max_depth=2))
    assert rita.ingest("c1", "kafka", before, feed.revision("kafka")).incomplete

    for _ in range(2):
        client.step()
    assert client.full_checks == 3 and client.events == [], "what is not known yet is not taken for healthy"
    while rita.impacts.incomplete(rita.scope):
        rita.resume("c1")
    # One followed the pages of the walk, the other had nothing but its old cursor.
    assert ("far", "source_changed") in _kinds(client)
    assert _kinds(ahead) == [("near", "source_changed"), ("far", "source_changed")]


def test_the_worker_finishes_a_walk_within_its_limits(feed: Any) -> None:
    for index in range(30):
        feed.write(f"copy{index}", TOPIC)
        feed.edge(f"copy{index}", "kafka")
        _register(feed, f"task{index}", f"copy{index}")
    client = _client(feed)
    feed.write("kafka", {"partition_count": 500})
    guarded = feed.as_("rita", limits=WalkLimits(max_nodes=4))
    for _ in range(40):
        if guarded.run_once(dry_run=False, limits=MaintenanceLimits(max_rows=8)).status == "completed":
            break
    client.drain()
    assert sorted(client.recheck) == sorted(f"task{index}" for index in range(30))


# -- deadlines --------------------------------------------------------------------


@pytest.mark.parametrize("deadline", ["contract", "age", "valid_to", "expiry"])
def test_a_deadline_is_announced_once_and_its_end_as_well(feed: Any, deadline: str) -> None:
    now = feed.clock.now()
    if deadline in ("valid_to", "expiry"):
        feed.write("lease", TOPIC, **{deadline: now + HOUR})
        _register(feed, source="lease")
    else:
        _register(feed, **({"lasts": HOUR} if deadline == "contract" else {"max_age_seconds": HOUR}))
    client = _client(feed)

    feed.clock.advance(HOUR - 1000)
    _pass(feed)
    assert _kinds(client) == [], "the horizon is 15 minutes"
    feed.clock.advance(200)
    for _ in range(3):
        _pass(feed)
        feed.clock.advance(10)
    assert _kinds(client) == [("size", "expiry_risk")]
    assert client.advisory == ["size"] and client.recheck == [], "a warning is no reason to pause"
    feed.clock.advance(900)
    for _ in range(3):
        _pass(feed)
        feed.clock.advance(10)
    # The end of a chunk is a change of the source, which polling finds.
    assert _kinds(client) == [("size", "contract_changed" if deadline in ("contract", "age") else "source_changed")]
    assert client.recheck == ["size"]


def test_an_expired_contract_fails_its_check_with_no_worker_and_no_client(feed: Any) -> None:
    contract = _register(feed, lasts=HOUR)
    feed.clock.advance(HOUR)
    assert feed.as_("alice").validate(contract.contract_id, 1).status.value == "EXPIRED"
    assert feed.rows("change_events", "kind='expiry_risk'") == []


def test_a_new_revision_or_deadline_is_a_new_window(feed: Any) -> None:
    contract = _register(feed, lasts=HOUR)
    client = _client(feed)
    feed.clock.advance(HOUR - 600)
    _pass(feed)
    feed.as_("alice").renew(contract.contract_id, 1, feed.clock.now() + HOUR)
    _pass(feed)
    assert _kinds(client) == [("size", "expiry_risk"), ("size", "contract_changed")]
    feed.clock.advance(HOUR - 600)
    _pass(feed)
    assert _kinds(client) == [("size", "expiry_risk")]


def test_an_optional_assumption_has_no_deadline(feed: Any) -> None:
    feed.as_("alice").register("size", [
        Assumption("a", "kafka"), Assumption("b", "disk", required=False, max_age_seconds=HOUR)],
        feed.clock.now() + 24 * HOUR)
    client = _client(feed)
    feed.clock.advance(2 * HOUR)
    _pass(feed)
    assert _kinds(client) == []


def test_a_warning_is_repeated_after_the_feed_started_again(feed: Any) -> None:
    """Whoever starts again from its own check may not have had the first one."""
    _register(feed, lasts=600)
    _pass(feed)
    feed.as_("rita").enable_changes()
    client = _client(feed)
    _pass(feed)
    assert _kinds(client) == [("size", "expiry_risk")]


def test_a_contract_that_changes_during_the_look_is_left_for_the_next(feed: Any) -> None:
    contract = _register(feed, lasts=600)
    rita = feed.as_("rita")
    sweep = rita.maintenance.risks
    findings = sweep.look(rita.scope, sweep.contracts(rita.scope, "", 50))
    feed.as_("alice").renew(contract.contract_id, 1, feed.clock.now() + 24 * HOUR)
    with feed.state.transaction() as connection:
        assert sweep.record(connection, rita.scope, findings) == {}


def test_many_contracts_are_looked_at_page_by_page(feed: Any) -> None:
    for index in range(120):
        _register(feed, f"task{index}", lasts=600)
    client = _client(feed)
    passes = 1
    while _pass(feed, max_rows=70).status != "completed":
        passes += 1
    client.drain()
    assert passes > 1 and len(client.advisory) == 120 and client.full_checks == 1


def test_the_worker_drops_old_events_and_forgets_ended_contracts(feed: Any) -> None:
    contract = _register(feed, lasts=600)
    feed.as_("rita").enable_changes(Retention(max_age_seconds=HOUR))
    _pass(feed)
    assert len(feed.rows("change_marks")) == 1
    feed.as_("alice").retire(contract.contract_id, 1, "done")
    feed.clock.advance(2 * HOUR)
    report = _pass(feed)
    assert report.actions["changes_dropped"] == 2, "all but the newest"
    assert feed.rows("change_marks") == [] and len(feed.rows("change_events")) == 1


def test_with_the_feed_off_the_worker_does_not_look(world: Any) -> None:
    world.write("kafka", TOPIC)
    _register(world, lasts=600)
    probe = lambda *_: pytest.fail("not asked")  # noqa: E731
    assert _pass(world, RiskPolicy(drift=probe)).status == "completed"


# What a package without the feed goes on from.
EARLIER_STAGES = ("sources", "subscriptions", "warnings", "revalidation", "consolidation")


def test_the_position_is_one_that_an_older_worker_knows(feed: Any) -> None:
    for index in range(60):
        _register(feed, f"task{index}", lasts=600)
    client = _client(feed)
    assert _pass(feed, max_rows=52).status == "budget_exhausted"
    position = json.loads(feed.rows("jobs")[0]["cursor_json"])
    assert position["stage"] in EARLIER_STAGES and position["after"], "in the middle of the contracts"
    assert _pass(feed).status == "completed"
    assert len(_kinds(client)) == 60


def test_with_the_feed_off_no_stop_leaves_a_position_an_older_worker_does_not_know(
    world: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    world.write("kafka", TOPIC)
    _register(world)
    save, seen = _Pass._save, []
    monkeypatch.setattr(_Pass, "_save", lambda self, cursor, also=None: (
        save(self, cursor, also), seen.append(cursor["stage"]))[0])
    world.as_("rita").run_once(dry_run=False)
    assert set(seen) == set(EARLIER_STAGES) and world.state.schema_version() == 1


@pytest.mark.parametrize("horizon", [-1, float("nan"), float("inf")])
def test_the_horizon_is_checked(horizon: float) -> None:
    with pytest.raises(InvalidInput):
        RiskPolicy(horizon)


# -- drift ------------------------------------------------------------------------


def test_drift_warns_once_per_revision_and_holds_nothing(feed: Any) -> None:
    asked: list[tuple[str, tuple[str, ...]]] = []

    def probe(owner: Scope, tasks: Sequence[str]) -> set[str]:
        asked.append((owner.principal, tuple(tasks)))
        return {"size", "somebody-elses"}

    contract = _register(feed)
    second = _register(feed)
    _register(feed, "other", "disk", "bob")
    client, bob = _client(feed), _client(feed, "bob")
    for _ in range(3):
        _pass(feed, RiskPolicy(drift=probe))
    assert asked[:2] == [("alice", ("size",)), ("bob", ("other",))]
    assert _kinds(client) == [("size", "drift_risk")] and _kinds(bob) == []
    assert client.recheck == [] and feed.rows("holds") == []
    for item in (contract, second):
        assert feed.as_("alice").validate(item.contract_id, 1).valid
    feed.as_("alice").renew(second.contract_id, 1, feed.clock.now() + 25 * HOUR)
    _pass(feed, RiskPolicy(drift=probe))
    assert _kinds(client) == [("size", "contract_changed"), ("size", "drift_risk")]


def test_drift_that_cannot_be_measured_is_unknown_and_stops_nothing_else(feed: Any) -> None:
    _register(feed, lasts=600)
    _register(feed, "other", "disk", "bob")

    def broken_for_alice(owner: Scope, tasks: Sequence[str]) -> set[str]:
        if owner.principal == "alice":
            raise RuntimeError("no model")
        return set(tasks)

    client, bob = _client(feed), _client(feed, "bob")
    assert _pass(feed, RiskPolicy(drift=broken_for_alice)).status == "completed"
    assert _kinds(client) == [("size", "expiry_risk")] and _kinds(bob) == [("other", "drift_risk")]
