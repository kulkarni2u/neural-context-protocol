"""Phase 6A: change records are written with the change, once, and read with an opaque cursor."""

from __future__ import annotations

import random
import shutil
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from ncp.consistency import Assumption, Comparison, Consistency, Scope, Sidecar
from ncp.consistency.changes import Retention, changes_page, parse_page, prune_changes
from ncp.consistency.errors import (
    AccessDenied, ConsistencyError, CursorRejected, FeedOff, InvalidInput, PageRejected, StateError,
)
from ncp.consistency.schema import MIGRATIONS, OPTIONAL
from ncp.consistency.state import digest

from feed_client import FIXTURES, FeedClient, fixture, refusing

DAY = 86400.0
TOPIC = {"partition_count": 250}


def _contract(world: Any, task: str = "size", source: str = "kafka", who: str = "alice", **options: Any) -> Any:
    return world.as_(who, **options).register(
        task, [Assumption("partitions", source, Comparison.equals("partition_count", 250))], world.clock.now() + DAY)


def _page(world: Any, cursor: str | None = None, who: str = "alice", *, limit: int = 50, project: str = "project",
          pipeline: str = "pipe") -> dict[str, Any]:
    with world.state.read() as connection:
        return changes_page(connection, Scope("team", pipeline, who), project, cursor, limit)


def _client(world: Any, who: str = "alice", **options: Any) -> FeedClient:
    return FeedClient(lambda r: refusing(lambda: _page(world, r["cursor"], who, limit=r["limit"])), "pipe", **options)


def _change(world: Any, source: str = "kafka", value: int = 500) -> None:
    world.write(source, {"partition_count": value})
    world.as_("rita").poll()
    world.clock.advance(1)


@pytest.fixture
def feed(world: Any) -> Any:
    """A source with a task on it, the feed on, and no event yet."""
    world.write("kafka", TOPIC)
    world.write("disk", TOPIC)
    world.contract = _contract(world)
    world.as_("rita").enable_changes()
    return world


def _events(world: Any, who: str = "alice") -> list[tuple[str, str, int]]:
    return [(e["task"], e["kind"], e["revision"]) for e in world.rows("change_events", "principal=? ORDER BY seq", who)]


# -- what is recorded -------------------------------------------------------


def test_a_changed_source_records_the_affected_task_only(feed: Any) -> None:
    _contract(feed, "cleanup", "disk", "bob")
    before = feed.revision("kafka")
    feed.replace("kafka", "kafka2", {"partition_count": 500})
    feed.as_("rita").ingest("change-1", "kafka", before, feed.revision("kafka2"))
    assert _events(feed) == [("size", "source_changed", feed.contract.revision + 1)]
    assert _events(feed, "bob") == [("cleanup", "contract_changed", 1)], "only what bob did"


def test_an_event_names_no_source_and_no_value(feed: Any) -> None:
    client = _client(feed)
    client.step()
    _change(feed)
    page = _page(feed, client.cursor)
    assert page["events"][0].keys() == {
        "event_id", "task_id", "kind", "signal", "revision", "reason", "observed_at"}
    assert not {"kafka", "500", feed.contract.contract_id} & set(str(page).replace("'", " ").split())


def test_drift_found_by_validate_is_recorded_once(feed: Any) -> None:
    feed.write("kafka", {"partition_count": 500})
    alice = feed.as_("alice")
    for _ in range(2):
        assert not alice.validate(feed.contract.contract_id, 1).valid
    feed.as_("rita").poll()  # the same change, found again
    assert _events(feed) == [("size", "source_changed", 2)]


def test_a_dry_check_records_nothing(feed: Any) -> None:
    feed.write("kafka", {"partition_count": 500})
    guarded = feed.as_("alice")
    guarded.contracts.validate(feed.contract.contract_id, 1, scope=guarded.scope, record=False)
    assert _events(feed) == []


def test_every_way_a_contract_changes_is_recorded(feed: Any) -> None:
    alice, contract = feed.as_("alice"), feed.contract.contract_id
    assert alice.renew(contract, 1, feed.clock.now() + 2 * DAY).valid
    _change(feed, value=300)
    feed.write("kafka", TOPIC)
    feed.as_("rita").poll()  # back to what was assumed: the hold stays, and the contract as it is
    evidence = feed.evidence("seen", feed.revision("kafka"))
    assert alice.revalidate(contract, 3, [evidence]).valid
    alice.retire(contract, 4, "done")
    assert _events(feed) == [
        ("size", "contract_changed", 2), ("size", "source_changed", 3),
        ("size", "contract_changed", 4), ("size", "contract_changed", 5)]


@pytest.mark.parametrize("held", ["kafka", "copy", "kafka2"])
def test_a_hold_and_its_release_ask_for_a_check(feed: Any, held: str) -> None:
    """Whether it is placed on the source, on a copy of it, or on a version that nobody followed up yet."""
    if held == "copy":
        feed.write("copy", TOPIC, raw_ref="kafka")
    if held == "kafka2":
        feed.replace("kafka", "kafka2", TOPIC)
    _contract(feed, "cleanup", "disk", "bob")
    rita = feed.as_("rita")
    rita.transition(held, 0, "measured wrong", to="quarantined")
    feed.clock.advance(1)
    evidence = feed.evidence("measured", feed.revision(held) if held != "copy" else
                             feed.as_("rita").source("copy").revision, written_by="rita")
    rita.transition(held, 1, "measured again", evidence, to="restored")
    assert [kind for _, kind, _ in _events(feed)] == ["hold_changed", "hold_changed"]
    assert [kind for _, kind, _ in _events(feed, "bob")] == ["contract_changed"], "about bob's own contract"


def test_a_repeated_hold_on_a_newer_contract_is_an_event_too(feed: Any) -> None:
    contracts, scope = feed.as_("rita").contracts, feed.as_("rita").scope
    contracts.hold_active("incident", scope)
    contracts.hold_active("incident", scope)
    assert [kind for _, kind, _ in _events(feed)] == ["hold_changed"], "nothing new the second time"
    alice = feed.as_("alice")
    alice.retire(feed.contract.contract_id, feed.contract.revision + 1, "replaced")
    _contract(feed, "size", "kafka")
    contracts.hold_active("incident", scope)
    assert [kind for _, kind, _ in _events(feed)] == [
        "hold_changed", "contract_changed", "contract_changed", "hold_changed"]


def test_an_event_id_does_not_confirm_a_guess(feed: Any) -> None:
    """The generation is in every cursor, so it must not be all that makes the id hard to guess."""
    feed.as_("rita").transition("kafka", 0, "wrong", to="quarantined")
    [event] = feed.rows("change_events")
    stream = (event["principal_scope"], event["pipeline_id"], event["principal"])
    generation = _page(feed, None)["next_cursor"].split(".")[2]
    guess = digest(generation, *stream, event["task"], event["kind"], event["change"].partition("\n")[0])[:32]
    assert event["event_id"] != f"ev_{guess}"


def test_an_objection_alone_is_not_a_hold(feed: Any) -> None:
    feed.as_("alice").transition("kafka", 0, "looks odd", to="contested")
    assert _events(feed) == []


def test_a_task_with_several_contracts_gets_one_event_per_change(feed: Any) -> None:
    second = _contract(feed)
    _change(feed)
    changed = [e for e in _events(feed) if e[1] == "source_changed"]
    assert changed == [("size", "source_changed", second.revision + 1)], "the revision of the newest contract"


def test_no_revision_moves_without_an_event(feed: Any) -> None:
    """Whatever is done, the last event of a task carries the revision its contract has now."""
    rng = random.Random(7)
    alice, rita = feed.as_("alice"), feed.as_("rita")
    contract = _contract(feed).contract_id

    def revision() -> int:
        return feed.rows("contracts", "contract_id=?", contract)[0]["revision"]

    def attempt(action: Any) -> None:
        try:
            action()
        except ConsistencyError:
            pass

    actions = [
        lambda: feed.write("kafka", {"partition_count": rng.choice([250, 300, 500])}),
        lambda: rita.poll(),
        lambda: alice.validate(contract, revision()),
        lambda: alice.renew(contract, revision(), feed.clock.now() + DAY),
        lambda: alice.revalidate(contract, revision(), [
            feed.evidence(f"e{rng.random()}", feed.revision("kafka"))]),
        lambda: rita.contracts.hold_active(f"incident-{rng.random()}", rita.scope),
    ]
    seen = set()
    for _ in range(200):
        action = rng.choice(actions)
        attempt(action)
        feed.clock.advance(1)
        assert _events(feed)[-1][2] == revision()
        seen.add(revision())
    assert len(seen) > 20, "the walk through these actions has to change something"
    assert {r for _, _, r in _events(feed)} >= seen - {1}


# -- with the change, or not at all -----------------------------------------


def test_a_rollback_leaves_no_event(feed: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    feed.write("kafka", {"partition_count": 500})
    rita = feed.as_("rita")
    # The last statement of the transaction that opens the hold.
    monkeypatch.setattr(rita.state, "audit", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("killed")))
    with pytest.raises(RuntimeError):
        rita.poll()
    monkeypatch.undo()
    assert _events(feed) == [] and feed.rows("holds") == []
    rita.poll()
    assert _events(feed) == [("size", "source_changed", 2)] and len(feed.rows("holds")) == 1


def test_a_retry_is_the_same_event(feed: Any) -> None:
    before = feed.revision("kafka")
    feed.write("kafka", {"partition_count": 500})
    arguments = ("change-1", "kafka", before, feed.revision("kafka"))
    feed.as_("rita").ingest(*arguments)
    first = feed.rows("change_events")
    feed.clock.advance(5)
    assert feed.as_("rita").ingest(*arguments).replayed
    assert feed.rows("change_events") == first


def test_the_same_change_has_the_same_id_whoever_records_it_again(feed: Any) -> None:
    from ncp.consistency.changes import record_changes

    scope = feed.as_("rita").scope
    for _ in range(2):
        with feed.state.transaction() as connection:
            record_changes(feed.state, connection, scope, [feed.contract.contract_id], "source_changed", "c1")
    with pytest.raises(RuntimeError):
        with feed.state.transaction() as connection:
            record_changes(feed.state, connection, scope, [feed.contract.contract_id], "source_changed", "c2")
            lost = connection.execute("SELECT event_id FROM change_events WHERE change LIKE 'c2%'").fetchone()[0]
            raise RuntimeError
    with feed.state.transaction() as connection:
        record_changes(feed.state, connection, scope, [feed.contract.contract_id], "source_changed", "c2")
    found = feed.rows("change_events", "1=1 ORDER BY seq")
    assert [e["change"].partition("\n")[0] for e in found] == ["c1", "c2"] and found[1]["event_id"] == lost


# -- the cursor -------------------------------------------------------------


def test_a_client_starts_with_a_check_of_its_own_and_then_follows(feed: Any) -> None:
    _change(feed)
    checks = []
    client = _client(feed, check_all=lambda: checks.append(1) or len(checks) > 1)
    client.step()
    assert client.cursor is None, "the check did not succeed, so nothing is saved"
    client.step()
    assert client.cursor is not None and client.full_checks == 1 and client.events == []
    _change(feed, value=600)
    client.drain()
    assert client.recheck == ["size"] and len(client.events) == 1
    saved = client.cursor
    client.drain()
    assert client.cursor == saved, "nothing new, nothing to save"


def test_pages_are_oldest_first_and_lose_nothing(feed: Any) -> None:
    client = _client(feed, limit=2)
    client.step()
    for value in range(1, 8):
        _change(feed, value=value)
    pages = [_page(feed, client.cursor, limit=2)]
    while pages[-1]["has_more"]:
        pages.append(_page(feed, pages[-1]["next_cursor"], limit=2))
    assert [len(p["events"]) for p in pages] == [2, 2, 2, 1]
    assert [e["revision"] for p in pages for e in p["events"]] == [2, 3, 4, 5, 6, 7, 8]
    client.drain()
    assert client.cursor == pages[-1]["next_cursor"]


def test_a_crash_before_the_checkpoint_repeats_the_page_and_not_the_alert(feed: Any) -> None:
    client = _client(feed)
    client.step()
    _change(feed)
    client.step(crash=True)
    client.step()
    assert client.recheck == ["size"] and len(client.events) == 1


@pytest.mark.parametrize("change", ["principal", "pipeline", "project", "letter", "generation", "version"])
def test_only_the_cursor_that_was_given_out_is_taken(feed: Any, change: str) -> None:
    feed.grant("alice", pipelines=("pipe", "other"))
    cursor = _page(feed)["next_cursor"]
    options: dict[str, Any] = {}
    if change == "principal":
        options["who"] = "bob"
    elif change in ("pipeline", "project"):
        options[change] = "other"
    else:
        parts = cursor.split(".")
        index = {"letter": 3, "generation": 2, "version": 0}[change]
        parts[index] = parts[index][:-1] + ("0" if parts[index][-1] != "0" else "1")
        cursor = ".".join(parts)
    with pytest.raises(CursorRejected):
        _page(feed, cursor, **options)


@pytest.mark.parametrize("cursor", ["", "c10", "x" * 5000, 7, True, ["c1"], "c1.a.b.start.c\n"])
def test_what_is_no_cursor_is_refused(feed: Any, cursor: Any) -> None:
    with pytest.raises(CursorRejected):
        _page(feed, cursor)


@pytest.mark.parametrize("limit", [0, 101, -1, True, 2.0, "5", None])
def test_the_limit_is_1_to_100(feed: Any, limit: Any) -> None:
    with pytest.raises(InvalidInput):
        _page(feed, limit=limit)


def test_a_cursor_tells_nothing_about_other_streams(feed: Any) -> None:
    cursor = _page(feed)["next_cursor"]
    _contract(feed, "secret-task", who="bob")
    _change(feed)
    page = _page(feed, cursor)
    assert [e["task_id"] for e in page["events"]] == ["size"]
    assert [r["seq"] for r in feed.rows("change_events", "principal='alice'")] == [1], "numbered per stream"
    head = _page(feed, page["next_cursor"])
    for _ in range(3):
        _contract(feed, "secret-task", "disk", who="bob")
    assert _page(feed, page["next_cursor"]) == head


# -- retention --------------------------------------------------------------


def test_the_size_of_a_stream_is_bounded_and_whoever_fell_behind_starts_again(feed: Any) -> None:
    feed.as_("rita").enable_changes(Retention(max_events=100))
    behind, close, idle = _client(feed), _client(feed), _client(feed, "bob")
    for client in (behind, close, idle):
        client.step()
    for value in range(1, 151):
        _change(feed, value=value)
        if value == 60:
            close.drain()
    assert len(feed.rows("change_events")) == 100
    for client, full in ((behind, 2), (close, 1), (idle, 1)):
        client.drain()
        assert client.full_checks == full
    assert len(close.events) == 150 and behind.events == []
    _change(feed, value=999)
    behind.drain()
    assert len(behind.events) == 1


def test_old_events_go_but_a_client_that_is_up_to_date_never_notices(feed: Any) -> None:
    client, behind = _client(feed), _client(feed)
    client.step()
    behind.step()
    _change(feed)
    _change(feed, value=600)
    client.drain()
    feed.clock.advance(30 * DAY)
    scope = feed.as_("rita").scope
    with feed.state.transaction() as connection:
        assert prune_changes(connection, scope, feed.clock.now()) == 1
    with feed.state.transaction() as connection:
        assert prune_changes(connection, scope, feed.clock.now()) == 0, "the newest stays"
    client.drain()
    behind.drain()
    assert (client.full_checks, behind.full_checks) == (1, 2)


def test_a_clock_that_was_set_back_makes_no_hole(feed: Any) -> None:
    client = _client(feed)
    client.step()
    for value, step in enumerate((0.0, 20 * DAY, -20 * DAY, 0.0), start=1000):
        feed.clock.advance(step)
        _change(feed, value=value)
    assert len(_events(feed)) == 4
    with feed.state.transaction() as connection:
        prune_changes(connection, feed.as_("rita").scope, feed.clock.now() + 8 * DAY)
    seqs = [r["seq"] for r in feed.rows("change_events", "1=1 ORDER BY seq")]
    assert seqs == list(range(seqs[0], 5))


@pytest.mark.parametrize("bad", [
    {"max_events": 99}, {"max_events": 10**7}, {"max_events": True}, {"max_events": 200.0},
    {"max_age_seconds": 0}, {"max_age_seconds": float("nan")}, {"max_age_seconds": float("inf")}])
def test_retention_is_checked(bad: dict[str, Any]) -> None:
    with pytest.raises(InvalidInput):
        Retention(**bad)


# -- the switch, upgrade and downgrade ----------------------------------------


def test_off_by_default_and_then_nothing_is_written(world: Any) -> None:
    world.write("kafka", TOPIC)
    _contract(world)
    _change(world)
    assert world.state.schema_version() == MIGRATIONS[-1][0]
    with world.state.read() as connection:
        assert not connection.execute("SELECT 1 FROM sqlite_master WHERE name LIKE 'change_%'").fetchall()
    with pytest.raises(FeedOff):
        _page(world)


@pytest.mark.parametrize("method", ["enable_changes", "disable_changes", "remove_changes"])
def test_only_a_reviewer_switches_it(feed: Any, method: str) -> None:
    before = feed.state.path.read_bytes()
    with pytest.raises(AccessDenied):
        getattr(feed.as_("alice"), method)()
    assert feed.state.path.read_bytes() == before


def test_turned_off_it_keeps_its_history_and_all_holds(feed: Any) -> None:
    client = _client(feed)
    client.step()
    _change(feed)
    rita = feed.as_("rita")
    assert rita.disable_changes() and not rita.disable_changes()
    events, holds = feed.rows("change_events"), feed.rows("holds")
    client.drain()
    assert client.rejected == 1 and client.events == [], "no page, so nothing is taken for healthy"
    _change(feed, value=600)
    assert feed.rows("change_events") == events and len(feed.rows("holds")) == len(holds) + 1
    rita.enable_changes()
    client.drain()
    assert client.full_checks == 2, "a change went unrecorded"


def _v1_only(path: Path) -> Sidecar:
    """The file as a package without the feed opens it."""
    import ncp.consistency.state as state

    original, state.OPTIONAL = state.OPTIONAL, ()
    try:
        return Sidecar(path)
    finally:
        state.OPTIONAL = original


def test_a_file_of_the_release_before_is_upgraded_in_place(world: Any, tmp_path: Path) -> None:
    world.write("kafka", TOPIC)
    contract = _contract(world)
    old = _v1_only(world.state.path)
    before = {t: world.rows(t) for t in ("contracts", "assumptions", "sources", "audit")}
    world.as_("rita").enable_changes()
    assert world.state.schema_version() == OPTIONAL[-1][0]
    assert {t: world.rows(t) for t in before} == before | {"audit": world.rows("audit")}
    assert world.rows("audit")[:-1] == before["audit"]
    with pytest.raises(StateError, match="newer than this package"):
        _v1_only(world.state.path)
    assert old.path == world.state.path
    assert world.as_("alice").validate(contract.contract_id, 1).valid


def test_a_downgrade_lets_the_release_before_open_the_file(feed: Any) -> None:
    client = _client(feed)
    client.step()
    _change(feed)
    holds, events = feed.rows("holds"), feed.rows("change_events")
    rita = feed.as_("rita")
    assert rita.remove_changes() and not rita.remove_changes()

    old = _v1_only(feed.state.path)
    guarded = Consistency(old, store=feed.store, directory=feed.directory, clock=feed.clock,
                          scope=Scope("team", "pipe", "rita"))
    feed.write("kafka", {"partition_count": 700})
    guarded.poll()  # a change that the feed cannot know of
    assert feed.rows("holds")[0]["hold_id"] == holds[0]["hold_id"] and len(feed.rows("holds")) == 2
    assert old.schema_version() == 1 and feed.rows("change_events") == events

    with pytest.raises(FeedOff):
        _page(feed, client.cursor)
    rita.enable_changes()
    client.drain()
    assert client.full_checks == 2


def test_an_edited_feed_schema_is_refused(feed: Any) -> None:
    connection = sqlite3.connect(feed.state.path)
    connection.execute("UPDATE schema_migrations SET checksum='x' WHERE version=2")
    connection.commit()
    connection.close()
    with pytest.raises(StateError, match="does not match"):
        Sidecar(feed.state.path)


def test_a_process_that_was_running_before_it_was_turned_on_records_too(world: Any) -> None:
    world.write("kafka", TOPIC)
    _contract(world)
    running = Consistency(Sidecar(world.state.path, clock=world.clock, create=False), store=world.store,
                          directory=world.directory, clock=world.clock, scope=Scope("team", "pipe", "rita"))
    world.as_("rita").enable_changes()
    world.write("kafka", {"partition_count": 500})
    running.poll()
    assert [kind for _, kind, _ in _events(world)] == ["source_changed"]


# -- after a restore ----------------------------------------------------------


def test_a_restored_file_never_continues_a_cursor(feed: Any, tmp_path: Path) -> None:
    client = _client(feed)
    client.step()
    _change(feed)
    backup = feed.state.backup(tmp_path / "backup.db")
    client.drain()
    at_backup = client.cursor
    _change(feed, value=600)
    client.drain()
    lost = client.events[-1]

    feed.state = Sidecar.restore(backup, tmp_path / "restored.db", clock=feed.clock)
    for cursor in (client.cursor, at_backup):
        page = _page(feed, cursor)
        assert page["resync_required"] and page["events"] == [] and not page["has_more"]
        assert page["next_cursor"] != cursor
    client.drain()
    # The same change is found again, at the same contract revision. It has to be told again too.
    feed.as_("rita").poll()
    client.drain()
    assert client.events[-1].revision == lost.revision and client.events[-1].event_id != lost.event_id


def test_a_copy_of_the_file_reads_the_same(feed: Any, tmp_path: Path) -> None:
    _change(feed)
    page = _page(feed)
    shutil.copy(feed.state.path, tmp_path / "copy.db")
    feed.state = Sidecar(tmp_path / "copy.db", read_only=True)
    before = feed.state.path.read_bytes()
    assert _page(feed) == page and feed.state.path.read_bytes() == before


# -- the contract, version 1 ----------------------------------------------------


def test_the_eight_fixtures_are_there() -> None:
    assert {p.stem for p in FIXTURES.glob("*.json")} == {
        "bootstrap", "sample_page", "duplicate_delivery", "advisory_only", "two_pages", "restore_reset",
        "denied_scope", "unknown_version"}


@pytest.mark.parametrize("name", sorted(p.stem for p in FIXTURES.glob("*.json")))
def test_a_client_that_knows_only_the_contract_reads_the_fixtures(name: str) -> None:
    case = fixture(name)
    exchanges = iter(case["exchanges"])
    crashes = len(case["exchanges"]) - 1 if name == "duplicate_delivery" else 0

    def fetch(request: dict[str, Any]) -> Any:
        exchange = next(exchanges)
        assert request == exchange["request"]
        return exchange["response"]

    client = FeedClient(fetch, "demo-kafka", cursor=case["saved_cursor"],
                        limit=case["exchanges"][0]["request"]["limit"])
    for index in range(len(case["exchanges"])):
        client.step(crash=index < crashes)
    assert next(exchanges, None) is None
    assert {key: getattr(client, key) for key in case["expect"]} == case["expect"]


SAMPLE = fixture("sample_page")["exchanges"][0]["response"]
EVENT = SAMPLE["events"][0]


@pytest.mark.parametrize("payload", [
    None, [], "page", {}, {**SAMPLE, "version": "1"}, {**SAMPLE, "version": True}, {**SAMPLE, "extra": 1},
    {**SAMPLE, "pipeline_id": "other"}, {**SAMPLE, "next_cursor": None}, {**SAMPLE, "next_cursor": ""},
    {**SAMPLE, "has_more": 0}, {**SAMPLE, "resync_required": True}, {**SAMPLE, "events": [], "has_more": True},
    {**SAMPLE, "events": [EVENT] * 101}, {**SAMPLE, "events": [{**EVENT, "kind": "source_deleted"}]},
    {**SAMPLE, "events": [{**EVENT, "signal": "advisory"}]}, {**SAMPLE, "events": [{**EVENT, "revision": 0}]},
    {**SAMPLE, "events": [{**EVENT, "revision": "8"}]}, {**SAMPLE, "events": [{**EVENT, "source_id": "kafka"}]},
    {**SAMPLE, "events": [{**EVENT, "observed_at": "2026-12-29T18:00:00+01:00"}]},
    {**SAMPLE, "events": [{**EVENT, "observed_at": "2026-13-29T18:00:00Z"}]},
    {k: v for k, v in SAMPLE.items() if k != "resync_required"},
])
def test_a_malformed_page_is_refused_as_a_whole(payload: Any) -> None:
    with pytest.raises(PageRejected):
        parse_page(payload, "demo-kafka")
    client = FeedClient(lambda _: payload, "demo-kafka", cursor="c10")
    client.step()
    assert client.cursor == "c10" and client.rejected == 1 and client.recheck == []


def test_what_is_served_is_what_a_client_accepts(feed: Any) -> None:
    pages = [_page(feed)]
    _change(feed)
    pages.append(_page(feed, pages[0]["next_cursor"]))
    for page in pages:
        assert parse_page(page, "pipe").model_dump() == page
