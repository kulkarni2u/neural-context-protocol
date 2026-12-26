"""Feature 12: background maintenance."""

from __future__ import annotations

import sqlite3
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from ncp.consistency import (
    Assumption, BranchEntry, Consistency, ContractStatus, DeliveryPolicy, Lease, MaintenanceLimits,
    Sidecar, WalkLimits, maintenance,
)
from ncp.consistency.errors import AccessDenied
from ncp.consistency.notify import WhisperTransport
from ncp.context_policy import AccessFilter
from ncp.stores.sqlite import SQLiteStore

TEAM = "team"
PIPE = "pipe"
WEEK = 7 * 86400.0
OWNERS = ("o1", "o2", "o3", "o4", "o5", "o6")


class Crash(BaseException):
    """The process dying: not something ``except Exception`` can handle."""


class Hook:
    """Delivers for real and runs ``after(number_of_sends)`` after each send."""

    def __init__(self, world: Any, after: Callable[[int], None] = lambda _: None) -> None:
        self.inner = WhisperTransport(world.as_("rita").sources)
        self.after = after
        self.sent: list[Any] = []

    def send(self, whisper: Any) -> None:
        self.inner.send(whisper)
        self.sent.append(whisper)
        self.after(len(self.sent))


def _contract(world: Any, owner: str, *sources: str, task: str = "task") -> str:
    items = [Assumption(f"k_{s}", s) for s in sources]
    return world.as_(owner).register(task, items, world.clock.now() + WEEK).contract_id


def _pass(api: Any, **options: Any) -> Any:
    return api.run_once(dry_run=False, **options)


def _in_thread(action: Callable[[], Any]) -> Any:
    """Run like another process would: outside the caller's lease fence."""
    outcome: list[Any] = []

    def run() -> None:
        try:
            outcome.append((True, action()))
        except BaseException as exc:  # hand it back to the test
            outcome.append((False, exc))

    thread = threading.Thread(target=run)
    thread.start()
    thread.join(timeout=30)
    ok, value = outcome[0]
    if not ok:
        raise value
    return value


def _silent_changes(world: Any, *sources: str) -> None:
    for source in sources:
        world.write(source, f"{source} changed without an event")


def _watched(world: Any, *sources: str) -> None:
    for source in sources:
        world.write(source, f"content of {source}")
        _contract(world, "alice", source, task=source)


def _queued_warnings(world: Any, owners: tuple[str, ...] = OWNERS) -> None:
    """One change, one pending warning per owner."""
    world.write("s", "content of s")
    for name in owners:
        world.grant(name)
        _contract(world, name, "s", task=name)
    old = world.revision("s")
    world.write("s", "s changed")
    world.as_("rita").ingest("c1", "s", old, world.revision("s"))
    assert _outbox(world) == ["pending"] * len(owners)


def _outbox(world: Any) -> list[str]:
    return [r["status"] for r in world.rows("outbox", "1=1 ORDER BY seq")]


def _job(world: Any) -> dict[str, Any]:
    return world.rows("jobs")[0]


def _lease_free(world: Any) -> bool:
    return world.as_("rita").maintenance_status()["leased_to"] is None


def _dump(path: Path, tables: tuple[str, ...] | None = None) -> dict[str, list[str]]:
    connection = sqlite3.connect(path)
    try:
        names = tables or tuple(
            r[0] for r in connection.execute("SELECT name FROM sqlite_master WHERE type='table'"))
        return {n: sorted(repr(r) for r in connection.execute(f'SELECT * FROM "{n}"')) for n in names}
    finally:
        connection.close()


def _until_completed(api: Any, **options: Any) -> list[Any]:
    reports = []
    for _ in range(200):
        reports.append(_pass(api, **options))
        if reports[-1].status == "completed":
            return reports
        assert reports[-1].status == "budget_exhausted", reports[-1]
    pytest.fail(f"never completed: {reports[-1]}")


def _busy_world(world: Any) -> None:
    """Something to do in every stage."""
    for chunk_id in ("s", "c1", "c2"):
        world.write(chunk_id, f"content of {chunk_id}")
    world.edge("c1", "s")
    world.edge("c2", "c1")
    _contract(world, "alice", "c2", task="chain")
    _contract(world, "bob", "s", task="root")
    _watched(world, "t1", "t2")
    for chunk_id, text in (("d1", "twin"), ("d2", "twin"), ("d3", "pair"), ("d4", "pair")):
        world.write(chunk_id, text)
        _contract(world, "alice", chunk_id, task=chunk_id)
    for role in ("first", "second"):
        world.as_("bob").subscribe(role=role, expires_at=world.clock.now() + 60, source_id="d1")
    old = world.revision("s")
    world.write("s", "s changed")
    result = world.as_("rita").ingest("c1", "s", old, world.revision("s"), limits=WalkLimits(max_nodes=1))
    assert result.incomplete
    _silent_changes(world, "t1", "t2")
    world.clock.advance(120)


def _outcome(world: Any) -> dict[str, Any]:
    tasks = {r["contract_id"]: r["task"] for r in world.rows("contracts")}
    return {
        "impacts": sorted((r["source_id"], r["status"]) for r in world.rows("impacts")),
        "holds": sorted((tasks[r["contract_id"]], r["source_id"], r["status"]) for r in world.rows("holds")),
        "outbox": sorted((r["recipient"], r["source_id"], r["status"]) for r in world.rows("outbox")),
        "subscriptions": sorted((r["role"], r["status"]) for r in world.rows("subscriptions")),
        "recommendations": sorted(
            (r["kind"], tasks.get(r["subject_id"], r["subject_id"])) for r in world.rows("recommendations")),
        "whispers": {
            name: len(world.store.peek_whispers(
                agent_id=name, pipeline_id=PIPE, max_items=100, min_confidence=0.0))
            for name in ("alice", "bob")
        },
    }


# -- the lease -------------------------------------------------------------


def test_only_one_of_two_live_workers_runs(world: Any) -> None:
    _queued_warnings(world, OWNERS[:1])
    sending, release = threading.Event(), threading.Event()

    def stall(_: int) -> None:
        sending.set()
        assert release.wait(30)

    reports: list[Any] = []
    first = threading.Thread(target=lambda: reports.append(_pass(world.as_("rita", transport=Hook(world, stall)))))
    first.start()
    try:
        assert sending.wait(30)
        other = Hook(world)
        second = _pass(world.as_("rita", transport=other), lease=Lease("b"))
        assert second.status == "lease_unavailable"
        assert other.sent == []
    finally:
        release.set()
        first.join(30)
    assert reports[0].status == "completed"
    assert _lease_free(world)


def test_expired_lease_is_taken_over_and_the_old_worker_commits_nothing(world: Any) -> None:
    _queued_warnings(world, OWNERS[:2])
    _watched(world, "t1")
    _silent_changes(world, "t1")
    seen: dict[str, Any] = {}

    def take_over(number: int) -> None:
        if number != 1:
            return
        world.clock.advance(61)
        seen["b"] = _in_thread(lambda: _pass(world.as_("rita"), lease=Lease("b", 60)))
        seen["sidecar"] = _dump(world.state.path)

    hook = Hook(world, take_over)
    report = _pass(world.as_("rita", transport=hook), lease=Lease("a", 60))
    assert seen["b"].status == "completed"
    assert report.status == "lease_lost"
    assert len(hook.sent) == 1
    assert _dump(world.state.path) == seen["sidecar"]


# The stage is the unit that takes time; every step is 0.4 of the TTL.


def test_lease_is_renewed_while_sources_are_walked(world: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    sources = tuple(f"t{i}" for i in range(8))
    _watched(world, *sources)
    _silent_changes(world, *sources)
    api = world.as_("rita")
    real = api.impacts.ingest_observed

    def slow(*args: Any, **kwargs: Any) -> Any:
        result = real(*args, **kwargs)
        world.clock.advance(0.4 * 100)
        return result

    monkeypatch.setattr(api.impacts, "ingest_observed", slow)
    report = _pass(api, lease=Lease("a", 100))
    assert report.status == "completed", report
    assert report.actions["sources_changed"] == 8


def test_lease_is_renewed_while_warnings_are_delivered(world: Any) -> None:
    _queued_warnings(world)
    hook = Hook(world, lambda _: world.clock.advance(0.4 * 100))
    report = _pass(world.as_("rita", transport=hook), lease=Lease("a", 100))
    assert report.status == "completed", report
    assert _outbox(world) == ["sent"] * len(OWNERS)


# -- killed passes ---------------------------------------------------------


def _die_after(state: Sidecar, commits: int) -> list[bool]:
    """The process dies right after its ``commits``-th sidecar commit; nothing after it happens."""
    real = state.transaction
    count, dead = [0], [False]

    @contextmanager
    def transaction() -> Iterator[sqlite3.Connection]:
        if dead[0]:
            raise Crash
        with real() as connection:
            yield connection
        count[0] += 1
        if count[0] == commits:
            dead[0] = True
            raise Crash

    state.transaction = transaction  # type: ignore[method-assign]
    return dead


def test_kill_after_any_commit_leaves_no_duplicates(
    make_world: Callable[..., Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(maintenance, "_PAGE", 1)  # a checkpoint after every item

    def build(number: int) -> Any:
        world = make_world(store=SQLiteStore(tmp_path / f"ncp{number}.db"), name=f"state{number}.db")
        _busy_world(world)
        return world

    reference = build(0)
    assert _pass(reference.as_("rita")).status == "completed"
    expected = _outcome(reference)
    assert expected["holds"] and expected["outbox"] and expected["recommendations"]
    stages: set[str] = set()
    for commits in range(1, 200):
        world = build(commits)
        _die_after(world.state, commits)
        try:
            report = _pass(world.as_("rita"))
        except Crash:
            report = None
        del world.state.transaction
        if report is not None:
            break
        stages.add(_cursor_stage(world))
        world.clock.advance(61)  # the dead worker's lease and claims lapse
        _until_completed(world.as_("rita"))
        assert _outcome(world) == expected, f"killed after commit {commits}"
    else:
        pytest.fail("the pass never ran out of commits")
    assert stages >= set(maintenance.STAGES)


def _cursor_stage(world: Any) -> str:
    return str(world.rows("jobs")[0]["cursor_json"]).split('"stage":"')[1].split('"')[0]


# -- dry run ---------------------------------------------------------------


def test_dry_run_is_the_default_and_changes_nothing(world: Any, tmp_path: Path) -> None:
    _busy_world(world)
    sidecar, store = world.state.path.read_bytes(), _dump(tmp_path / "ncp.db")
    files = sorted(p.name for p in tmp_path.iterdir())
    api = world.as_("rita")
    planned = api.run_once()
    assert (planned.status, planned.dry_run) == ("planned", True)
    assert planned.actions["sources_changed"] == 2
    assert api.plan().dry_run
    worker = api.worker(0.01, Lease(), threading.Event(), max_passes=2)
    assert [r.dry_run for r in worker.audit] == [True, True]
    read_only = Consistency(
        Sidecar(world.state.path, clock=world.clock, read_only=True), store=world.store,
        directory=world.directory, scope=api.scope, clock=world.clock,
    )
    assert read_only.plan().backlog == planned.backlog
    assert read_only.run_once().status == "planned"
    assert read_only.worker(0.01, Lease(), threading.Event(), max_passes=1).passes == 1
    assert world.state.path.read_bytes() == sidecar
    assert _dump(tmp_path / "ncp.db") == store
    assert sorted(p.name for p in tmp_path.iterdir()) == files


# -- access ----------------------------------------------------------------


def test_revoked_principal_processes_nothing(world: Any) -> None:
    _queued_warnings(world, OWNERS[:2])
    world.directory.revoke(TEAM, "rita")
    api = world.as_("rita")
    before = world.state.path.read_bytes()
    with pytest.raises(AccessDenied):
        _pass(api)
    with pytest.raises(AccessDenied):
        api.run_once()
    assert api.worker(0.01, Lease(), threading.Event(), dry_run=False).ended == "access_denied"
    assert world.state.path.read_bytes() == before


def test_revocation_during_the_source_stage_stops_the_pass(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _watched(world, "t1", "t2", "t3")
    _silent_changes(world, "t1", "t2", "t3")
    api = world.as_("rita")
    real = api.impacts.ingest_observed

    def revoke(*args: Any, **kwargs: Any) -> Any:
        result = real(*args, **kwargs)
        world.directory.revoke(TEAM, "rita")
        return result

    monkeypatch.setattr(api.impacts, "ingest_observed", revoke)
    worker = api.worker(0.01, Lease(), threading.Event(), dry_run=False)
    assert worker.ended == "access_denied"
    assert len(world.rows("impacts")) == 1


def test_revocation_during_delivery_leaves_the_rest_queued(world: Any) -> None:
    _queued_warnings(world)
    hook = Hook(world, lambda _: world.directory.revoke(TEAM, "rita"))
    with pytest.raises(AccessDenied):
        _pass(world.as_("rita", transport=hook))
    assert len(hook.sent) == 1
    assert _outbox(world)[1:] == ["pending"] * (len(OWNERS) - 1)


# -- budgets ---------------------------------------------------------------


def test_one_row_passes_finish_everything_once(world: Any, make_world: Callable[..., Any],
                                               tmp_path: Path) -> None:
    _busy_world(world)
    reference = make_world(store=SQLiteStore(tmp_path / "ref.db"), name="ref-state.db")
    _busy_world(reference)
    assert _pass(reference.as_("rita")).status == "completed"
    reports = _until_completed(world.as_("rita"), limits=MaintenanceLimits(max_rows=1))
    assert len(reports) > 5
    assert _outcome(world) == _outcome(reference)
    totals: dict[str, int] = {}
    for report in reports:
        for name, amount in report.actions.items():
            totals[name] = totals.get(name, 0) + amount
    assert totals["sources_changed"] == 2
    assert totals["subscriptions_expired"] == 2
    assert totals["warnings_sent"] == len(world.rows("outbox"))
    checked = len(world.rows("sources"))
    assert totals["sources_checked"] == checked


def test_row_budget_bounds_deliveries(world: Any) -> None:
    _queued_warnings(world)
    hook = Hook(world)
    # One row goes to the only watched source, which leaves two for deliveries.
    report = _pass(world.as_("rita", transport=hook), limits=MaintenanceLimits(max_rows=3))
    assert report.status == "budget_exhausted"
    assert len(hook.sent) <= 2


def test_notification_budget_keeps_the_rest_queued(world: Any) -> None:
    _queued_warnings(world)
    hook = Hook(world)
    api = world.as_("rita", transport=hook)
    limits = MaintenanceLimits(max_notifications=4)
    assert _pass(api, limits=limits).status == "budget_exhausted"
    assert len(hook.sent) == 4
    assert _outbox(world).count("pending") == 2
    assert _pass(api, limits=limits).status == "completed"
    assert len({w.whisper_id for w in hook.sent}) == len(hook.sent) == 6


def test_time_budget_keeps_the_position(world: Any) -> None:
    sources = tuple(f"t{i}" for i in range(6))
    _watched(world, *sources)
    _silent_changes(world, *sources)
    api = world.as_("rita")
    ticks = [0.0]

    def timer() -> float:
        ticks[0] += 1.0
        return ticks[0]

    api.maintenance.timer = timer
    reports = _until_completed(api, limits=MaintenanceLimits(max_seconds=3.5))
    assert len(reports) > 1
    assert sum(r.actions.get("sources_changed", 0) for r in reports) == 6
    assert sum(r.actions.get("sources_checked", 0) for r in reports) == 6
    assert len(world.rows("impacts")) == 6


# -- what a pass does ------------------------------------------------------


def test_missed_events_are_found_by_polling(world: Any) -> None:
    _watched(world, "t1")
    _silent_changes(world, "t1")
    report = _pass(world.as_("rita"))
    assert report.actions["sources_changed"] == 1
    assert [h["status"] for h in world.rows("holds")] == ["open"]
    assert _outbox(world) == ["sent"]
    assert "sources_changed" not in _pass(world.as_("rita")).actions


def test_expired_subscriptions_are_marked(world: Any) -> None:
    world.write("s", "content")
    api = world.as_("bob")
    api.subscribe(role="short", expires_at=world.clock.now() + 60, source_id="s")
    api.subscribe(role="long", expires_at=world.clock.now() + WEEK, source_id="s")
    world.clock.advance(61)
    _pass(world.as_("rita"))
    assert {r["role"]: r["status"] for r in world.rows("subscriptions")} == {
        "short": "expired", "long": "active"}


def test_failed_delivery_is_retried_when_due(world: Any) -> None:
    _queued_warnings(world, OWNERS[:1])

    def fail(number: int) -> None:
        if number == 1:
            raise OSError("down")

    hook = Hook(world, fail)
    api = world.as_("rita", transport=hook)
    _pass(api)
    assert (len(hook.sent), _outbox(world)) == (1, ["pending"])
    _pass(api)
    assert len(hook.sent) == 1  # not due yet
    world.clock.advance(DeliveryPolicy().backoff_seconds + 1)
    _pass(api)
    assert (len(hook.sent), _outbox(world)) == (2, ["sent"])


def test_revalidation_is_recommended_once_per_state(world: Any) -> None:
    _watched(world, "t1")
    _silent_changes(world, "t1")
    _pass(world.as_("rita"))
    _pass(world.as_("rita"))
    first = [(r["kind"], r["subject_revision"]) for r in world.rows("recommendations")]
    assert [kind for kind, _ in first] == ["revalidate"]
    world.write("t1", "t1 changed a second time")
    _pass(world.as_("rita"))
    _pass(world.as_("rita"))
    rows = world.rows("recommendations")
    assert len(rows) == 2
    assert len({r["subject_revision"] for r in rows}) == 2
    assert len(world.as_("alice").recommendations()) == 1


def test_identical_sources_are_recommended_and_nothing_is_changed(world: Any, tmp_path: Path) -> None:
    for chunk_id, text in (("d1", "twin"), ("d2", "twin"), ("d3", "other")):
        world.write(chunk_id, text)
        _contract(world, "alice", chunk_id)
    store = _dump(tmp_path / "ncp.db", ("chunks", "chunk_edges"))
    contracts = [world.rows(t) for t in ("contracts", "assumptions", "dependencies", "holds")]
    _pass(world.as_("rita"))
    _pass(world.as_("rita"))
    found = world.as_("alice").recommendations()
    assert [(r["kind"], {r["subject_id"], r["same_as"]}) for r in found] == [("consolidate", {"d1", "d2"})]
    assert _dump(tmp_path / "ncp.db", ("chunks", "chunk_edges")) == store
    assert [world.rows(t) for t in ("contracts", "assumptions", "dependencies", "holds")] == contracts


def test_a_truncated_walk_is_finished(world: Any) -> None:
    for chunk_id in ("s", "c1", "c2", "x"):
        world.write(chunk_id, f"content of {chunk_id}")
    world.edge("c1", "s")
    world.edge("c2", "c1")
    held = _contract(world, "alice", "c2")
    unrelated = _contract(world, "alice", "x")
    old = world.revision("s")
    world.write("s", "changed")
    world.as_("rita").ingest("c1", "s", old, world.revision("s"), limits=WalkLimits(max_nodes=1))
    api = world.as_("alice")
    assert api.validate(unrelated, 1).status is ContractStatus.UNKNOWN
    _pass(world.as_("rita"))
    assert [r["status"] for r in world.rows("impacts")] == ["complete"]
    assert api.validate(unrelated, 1).status is ContractStatus.VALID
    assert len(api.open_holds(held)) == 1


def test_a_pass_never_decides_for_anyone(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for chunk_id in ("s", "ev", "bad", "t1"):
        world.write(chunk_id, f"content of {chunk_id}")
    base = {"s": world.revision("s")}
    alice, rita = world.as_("alice"), world.as_("rita")

    def approved(content: str) -> Any:
        branch = alice.fork(base, name="b")
        alice.put_entry(branch.branch_id, 1, BranchEntry("k", content, evidence_ids=("ev",)))
        proposal = alice.propose_merge(branch.branch_id, base)
        return rita.approve(proposal.proposal_id, proposal.digest, "ok")

    waiting, interrupted = approved("finding waiting to be applied"), approved("finding half applied")
    assert waiting.approval_id != interrupted.approval_id
    real = world.store.write

    def write(chunk: Any, **kwargs: Any) -> bool:
        real(chunk, **kwargs)
        raise Crash

    monkeypatch.setattr(world.store, "write", write)
    with pytest.raises(Crash):
        alice.apply(interrupted.approval_id, "r1")
    monkeypatch.undo()
    rita.transition("bad", 0, "suspicious", to="contested")
    rita.transition("bad", 1, "wrong", to="quarantined")
    _contract(world, "alice", "t1")
    _silent_changes(world, "t1")
    alice.poll()
    tables = ("proposals", "branches", "branch_items", "quarantines", "holds")
    decided = [world.rows(t) for t in tables]
    store = _dump(tmp_path / "ncp.db", ("chunks", "chunk_edges"))

    report = _pass(rita)
    assert report.status == "completed"
    assert report.backlog["unfinished_merges"] == 1
    assert report.backlog["open_holds"] == 1
    assert [world.rows(t) for t in tables] == decided
    assert _dump(tmp_path / "ncp.db", ("chunks", "chunk_edges")) == store


# -- pause and stop --------------------------------------------------------


def _three_changes(world: Any) -> None:
    _watched(world, "t1", "t2", "t3")
    _silent_changes(world, "t1", "t2", "t3")


def _after_first_source(api: Any, monkeypatch: pytest.MonkeyPatch, action: Callable[[], Any]) -> None:
    real = api.impacts.ingest_observed
    calls = [0]

    def run(*args: Any, **kwargs: Any) -> Any:
        result = real(*args, **kwargs)
        calls[0] += 1
        if calls[0] == 1:
            _in_thread(action)
        return result

    monkeypatch.setattr(api.impacts, "ingest_observed", run)


def test_only_reviewers_pause(world: Any) -> None:
    for action in (world.as_("alice").pause_maintenance, world.as_("alice").unpause_maintenance):
        with pytest.raises(AccessDenied):
            action("why")


def test_pause_stops_at_the_next_unit_and_unpause_continues(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _three_changes(world)
    api = world.as_("rita")
    _after_first_source(api, monkeypatch, lambda: world.as_("rita").pause_maintenance("deploy"))
    report = _pass(api)
    assert report.status == "paused"
    assert len(world.rows("impacts")) == 1
    assert _lease_free(world)
    checkpoint = _job(world)["checkpoint"]
    assert checkpoint == report.checkpoint >= 1
    assert _pass(api).status == "paused"
    assert (len(world.rows("impacts")), _job(world)["checkpoint"]) == (1, checkpoint)
    api.unpause_maintenance("done")
    resumed = _pass(api)
    assert resumed.status == "completed"
    assert resumed.actions["sources_changed"] == 2
    assert len(world.rows("impacts")) == 3


def test_stop_token_ends_the_pass_and_releases_the_lease(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _three_changes(world)
    api = world.as_("rita")
    stop = threading.Event()
    _after_first_source(api, monkeypatch, stop.set)
    started = time.monotonic()
    worker = api.worker(3600, Lease(), stop, dry_run=False)
    assert time.monotonic() - started < 10
    assert (worker.ended, worker.passes, worker.audit[-1].status) == ("stopped", 1, "stopped")
    assert len(world.rows("impacts")) == 1
    assert _lease_free(world)


def test_stop_wakes_a_sleeping_worker(world: Any) -> None:
    stop = threading.Event()
    done: list[Any] = []
    api = world.as_("rita")
    thread = threading.Thread(target=lambda: done.append(api.worker(3600, Lease(), stop, dry_run=False)))
    thread.start()
    time.sleep(0.3)
    stop.set()
    thread.join(10)
    assert not thread.is_alive()
    assert done[0].ended == "stopped"
    assert _lease_free(world)


# -- who sees recommendations ----------------------------------------------


def test_recommendations_are_limited_to_what_the_caller_may_see(world: Any) -> None:
    mine = _contract_on(world, "alice", "a1")
    theirs = _contract_on(world, "bob", "b1")
    for chunk_id, trust in (("d1", 0.8), ("d2", 0.3)):
        world.write(chunk_id, "twin", base_trust=trust)
        _contract(world, "rita", chunk_id)
    _silent_changes(world, "a1", "b1")
    _pass(world.as_("rita"))
    world.grant("bob", access_filter=AccessFilter(min_trust=0.5))

    def seen(name: str, kind: str) -> list[str]:
        return [r["subject_id"] for r in world.as_(name).recommendations() if r["kind"] == kind]

    assert seen("alice", "revalidate") == [mine]
    assert seen("bob", "revalidate") == [theirs]
    assert sorted(seen("rita", "revalidate")) == sorted([mine, theirs])
    assert len(seen("alice", "consolidate")) == 1
    assert seen("bob", "consolidate") == []


def _contract_on(world: Any, owner: str, source: str) -> str:
    world.write(source, f"content of {source}")
    return _contract(world, owner, source)


# -- import ----------------------------------------------------------------


def test_import_starts_and_opens_nothing(tmp_path: Path) -> None:
    script = """
import os, sqlite3, threading
def refuse(*args, **kwargs):
    raise AssertionError("opened a database: %r" % (args,))
sqlite3.connect = sqlite3.dbapi2.connect = refuse
before = threading.enumerate()
import ncp.consistency
assert threading.enumerate() == before, threading.enumerate()
assert os.listdir(".") == [], os.listdir(".")
print("ok")
"""
    done = subprocess.run(
        [sys.executable, "-B", "-c", script], cwd=tmp_path, capture_output=True, text=True, timeout=60)
    assert (done.returncode, done.stdout.strip()) == (0, "ok"), done.stderr
    assert list(tmp_path.iterdir()) == []
