"""Feature 01: causal invalidation."""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from ncp.consistency import Assumption, ContractStatus, WalkLimits
from ncp.consistency.errors import AccessDenied, ChangeConflict, ImpactIncomplete
from ncp.context_policy import AccessFilter

WEEK = 7 * 86400.0


def _contract(world: Any, *sources: str, pipeline: str = "pipe", required: bool = True) -> str:
    items = [Assumption(f"k_{s}", s, required=required) for s in sources]
    api = world.as_("alice", pipeline)
    return api.register("task", items, world.clock.now() + WEEK).contract_id


def _revision_of(world: Any, contract_id: str, pipeline: str = "pipe") -> int:
    api = world.as_("alice", pipeline)
    return api.contracts.get(contract_id, api.scope).revision


def _status(world: Any, contract_id: str, pipeline: str = "pipe") -> ContractStatus:
    api = world.as_("alice", pipeline)
    return api.validate(contract_id, _revision_of(world, contract_id, pipeline)).status


def _held(world: Any) -> set[str]:
    return {h["contract_id"] for h in world.rows("holds", "status='open'")}


def _rewrite(world: Any, chunk_id: str, content: object, **fields: Any) -> tuple[str, str]:
    old = world.revision(chunk_id)
    world.write(chunk_id, content, **fields)
    return old, world.revision(chunk_id)


def _change(world: Any, change_id: str = "c1", source: str = "s", **kwargs: Any) -> Any:
    old, new = _rewrite(world, source, f"{source} changed by {change_id}")
    return world.as_("alice").ingest(change_id, source, old, new, **kwargs)


def _derived(world: Any, child: str, *parents: str) -> None:
    for parent in parents:
        world.edge(child, parent)


def _chunks(world: Any, *ids: str) -> None:
    for chunk_id in ids:
        world.write(chunk_id, f"content of {chunk_id}")


def _diamond(world: Any) -> None:
    """S -> A, S -> B, A -> C, B -> C, C -> A (arrows follow the flow of a change)."""
    _chunks(world, "s", "a", "b", "c", "x")
    _derived(world, "a", "s")
    _derived(world, "b", "s")
    _derived(world, "c", "a", "b")
    _derived(world, "a", "c")


def _store_dump(tmp_path: Path) -> dict[str, list[tuple[Any, ...]]]:
    connection = sqlite3.connect(tmp_path / "ncp.db")
    try:
        return {
            table: sorted(connection.execute(f"SELECT * FROM {table}").fetchall(), key=repr)
            for table in ("chunks", "chunk_edges")
        }
    finally:
        connection.close()


def _finish(world: Any, result: Any, limits: WalkLimits) -> Any:
    for _ in range(100):
        if not result.incomplete:
            return result
        result = world.as_("alice").resume(result.change_id, limits=limits)
    pytest.fail("walk did not finish in 100 resumes")


def test_direction_in_from_a_parent_finds_the_derived_child(world: Any) -> None:
    _chunks(world, "parent", "child")
    world.edge("child", "parent", "derived_from")
    found = world.store.get_chunk_edges(["parent"], direction="in")
    assert [(e.src_chunk_id, e.dst_chunk_id) for e in found] == [("child", "parent")]
    assert world.store.get_chunk_edges(["child"], direction="in") == []


def test_diamond_with_a_cycle_holds_each_contract_once(world: Any) -> None:
    _diamond(world)
    affected = [_contract(world, name) for name in ("s", "a", "b", "c")]
    affected.append(_contract(world, "a", "b", "c"))
    unrelated = _contract(world, "x")
    result = _change(world)
    assert sorted(result.affected_ids) == ["a", "b", "c", "s"]
    assert not result.incomplete
    assert sorted(result.impacted_contracts) == sorted(affected)
    holds = [h["contract_id"] for h in world.rows("holds")]
    assert sorted(holds) == sorted(affected)
    assert _revision_of(world, unrelated) == 1
    assert _status(world, unrelated) is ContractStatus.VALID
    for contract_id in affected:
        assert _status(world, contract_id) is ContractStatus.STALE


@pytest.mark.parametrize(
    ("edge_type", "weight"),
    [
        ("caused_by", 1.0),
        ("supports", 1.0),
        ("refines", 1.0),
        ("contradicts", 1.0),
        ("derived_from", 0.49),
    ],
)
def test_weak_relations_are_review_candidates_only(
    world: Any, edge_type: str, weight: float
) -> None:
    _chunks(world, "s", "a")
    world.edge("a", "s", edge_type, weight)
    dependent = _contract(world, "a")
    result = _change(world)
    assert "a" not in result.affected_ids
    assert [(p["id"], p["reason"]) for p in result.pending_checks] == [("a", "review_candidate")]
    assert _held(world) == set()
    assert _revision_of(world, dependent) == 1


def test_derived_from_at_the_minimum_weight_is_followed(world: Any) -> None:
    _chunks(world, "s", "a")
    world.edge("a", "s", "derived_from", 0.5)
    dependent = _contract(world, "a")
    _change(world)
    assert _held(world) == {dependent}


@pytest.mark.parametrize("required", [True, False])
def test_registered_dependency_is_followed_only_when_required(
    world: Any, required: bool
) -> None:
    _chunks(world, "s", "a", "b")
    world.as_("alice").add_dependency("s", "a", required=required, justification="reads it")
    _derived(world, "b", "a")
    dependent = _contract(world, "b")
    result = _change(world)
    if required:
        assert sorted(result.affected_ids) == ["a", "b", "s"]
        assert _held(world) == {dependent}
    else:
        assert list(result.affected_ids) == ["s"]
        assert "a" in {p["id"] for p in result.pending_checks}
        assert _held(world) == set()


def test_ingest_resume_and_poll_modify_nothing_in_the_store(world: Any, tmp_path: Path) -> None:
    _diamond(world)
    _contract(world, "c")
    old, new = _rewrite(world, "s", "changed")
    before = _store_dump(tmp_path)
    api = world.as_("alice")
    result = api.ingest("c1", "s", old, new, limits=WalkLimits(max_nodes=1))
    _finish(world, result, WalkLimits(max_nodes=1))
    api.poll()
    assert _store_dump(tmp_path) == before


# -- truncated walks -----------------------------------------------------


def test_truncated_walk_blocks_validity_until_resumed(
    world: Any, make_world: Callable[..., Any]
) -> None:
    _diamond(world)
    on_c = _contract(world, "c")
    unrelated = _contract(world, "x")
    # A second sidecar over the same store gives the unbounded answer.
    reference = make_world(store=world.store, name="reference.db")
    reference.clock = world.clock
    _contract(reference, "c")

    old, new = _rewrite(world, "s", "changed")
    result = world.as_("alice").ingest("c1", "s", old, new, limits=WalkLimits(max_nodes=1))
    assert result.incomplete
    assert _status(world, unrelated) is ContractStatus.UNKNOWN
    proof = world.evidence("ev", new)
    with pytest.raises(ImpactIncomplete):
        world.as_("alice").revalidate(unrelated, _revision_of(world, unrelated), [proof])

    finished = _finish(world, result, WalkLimits(max_nodes=1))
    full = reference.as_("alice").ingest("c1", "s", old, new)
    assert not full.incomplete
    assert finished.affected_ids == full.affected_ids
    assert finished.affected_revisions == full.affected_revisions
    assert _held(world) == {on_c}
    assert _status(world, unrelated) is ContractStatus.VALID
    assert _status(world, on_c) is ContractStatus.STALE


@pytest.mark.parametrize(
    "limits",
    [
        WalkLimits(max_edges=2),
        WalkLimits(max_edges=2, max_nodes=4),
        WalkLimits(max_edges=1, max_nodes=1),
        WalkLimits(max_depth=1),
    ],
    ids=["edges", "edges_and_nodes", "one_at_a_time", "depth"],
)
def test_high_fan_out_completes_via_resume(world: Any, limits: WalkLimits) -> None:
    _chunks(world, "s")
    children = [f"child{i:02d}" for i in range(13)]
    for child in children:
        _chunks(world, child)
        _derived(world, child, "s")
    contracts = {_contract(world, child) for child in children}
    result = _finish(world, _change(world, limits=limits), limits)
    assert sorted(result.affected_ids) == [*children, "s"]
    assert _held(world) == contracts
    assert len(world.rows("holds")) == len(contracts)


# -- replay and ordering -------------------------------------------------


def test_replay_is_idempotent_and_a_reused_id_conflicts(world: Any) -> None:
    _chunks(world, "s")
    dependent = _contract(world, "s")
    old, new = _rewrite(world, "s", "changed")
    api = world.as_("alice")
    first = api.ingest("c1", "s", old, new)
    holds = world.rows("holds")
    audit = world.rows("audit", "action='hold_opened'")
    revision = _revision_of(world, dependent)
    second = api.ingest("c1", "s", old, new)
    assert second.replayed and not first.replayed
    assert second.impacted_contracts == first.impacted_contracts
    assert second.affected_revisions == first.affected_revisions
    assert world.rows("holds") == holds
    assert world.rows("audit", "action='hold_opened'") == audit
    assert _revision_of(world, dependent) == revision
    for payload in (("s", new, old), ("s", old, old), ("other", old, new)):
        with pytest.raises(ChangeConflict):
            api.ingest("c1", *payload)
    assert world.rows("holds") == holds


def test_concurrent_replays_yield_one_impact(world: Any) -> None:
    _chunks(world, "s")
    _contract(world, "s")
    old, new = _rewrite(world, "s", "changed")
    barrier = threading.Barrier(6)

    def run() -> Any:
        api = world.as_("alice")
        barrier.wait()
        return api.ingest("c1", "s", old, new)

    with ThreadPoolExecutor(6) as pool:
        results = [f.result(timeout=60) for f in [pool.submit(run) for _ in range(6)]]
    assert len(world.rows("impacts")) == 1
    assert len(world.rows("holds")) == 1
    assert len(world.rows("audit", "action='hold_opened'")) == 1
    assert sum(not r.replayed for r in results) == 1


def _three_versions(world: Any, how: str) -> tuple[list[tuple[str, str, str]], str]:
    """A contract on v42, then the events (source, old, new) for v43 and v44."""
    world.write("s42", {"version": 42})
    dependent = _contract(world, "s42")
    events, head = [], "s42"
    for number in (43, 44):
        old = world.revision(head)
        new_head = head
        if how == "in_place":
            world.write(head, {"version": number})
        else:
            new_head = world.replace(head, f"s{number}", {"version": number})
        events.append((head, old, world.revision(new_head)))
        head = new_head
    return events, dependent


@pytest.mark.parametrize("how", ["in_place", "supersede"])
def test_out_of_order_events_bind_holds_to_the_latest_revision(world: Any, how: str) -> None:
    events, dependent = _three_versions(world, how)
    latest = world.revision("s42")
    api = world.as_("alice")
    api.ingest("second", *events[1])
    late = api.ingest("first", *events[0])
    assert late.out_of_order
    assert late.current_revision == latest
    open_holds = world.rows("holds", "status='open'")
    assert [(h["contract_id"], h["required_revision"]) for h in open_holds] == [
        (dependent, latest)
    ]
    assert len(world.rows("holds")) == 1


@pytest.mark.parametrize("how", ["in_place", "supersede"])
def test_late_event_leaves_a_contract_on_the_latest_revision_alone(
    world: Any, how: str
) -> None:
    events, _ = _three_versions(world, how)
    current = _contract(world, "s42")
    api = world.as_("alice")
    api.ingest("second", *events[1])
    api.ingest("first", *events[0])
    assert current not in _held(world)
    assert _revision_of(world, current) == 1
    assert _status(world, current) is ContractStatus.VALID


@pytest.mark.parametrize("how", ["in_place", "supersede"])
def test_late_event_does_not_reopen_a_cleared_hold(world: Any, how: str) -> None:
    events, dependent = _three_versions(world, how)
    api = world.as_("alice")
    api.ingest("second", *events[1])
    proof = world.evidence("ev", world.revision("s42"))
    cleared = api.revalidate(dependent, _revision_of(world, dependent), [proof])
    assert cleared.status is ContractStatus.VALID
    api.ingest("first", *events[0])
    assert _held(world) == set()
    assert _revision_of(world, dependent) == cleared.contract_revision
    assert _status(world, dependent) is ContractStatus.VALID


def test_hold_on_a_derived_contract_clears_and_stays_cleared(world: Any) -> None:
    _chunks(world, "s", "a")
    _derived(world, "a", "s")
    dependent = _contract(world, "a")
    old, new = _rewrite(world, "s", "changed")
    api = world.as_("alice")
    api.ingest("c1", "s", old, new)
    proof = world.evidence("ev", new)
    cleared = api.revalidate(dependent, _revision_of(world, dependent), [proof])
    assert cleared.status is ContractStatus.VALID
    api.ingest("c1-again-from-another-feed", "s", old, new)
    assert _held(world) == set()
    assert _status(world, dependent) is ContractStatus.VALID


# -- poll ----------------------------------------------------------------


@pytest.mark.parametrize("how", ["in_place", "supersede"])
@pytest.mark.parametrize("assumed", ["s", "a"], ids=["direct", "two_derivations_up"])
def test_poll_finds_changes_made_behind_the_wrapper(
    world: Any, how: str, assumed: str
) -> None:
    _chunks(world, "s", "m", "a")
    _derived(world, "m", "s")
    _derived(world, "a", "m")
    dependent = _contract(world, assumed)
    api = world.as_("alice")
    assert api.poll() == ([], None)
    if how == "in_place":
        world.write("s", "changed directly on the store")
    else:
        world.replace("s", "s2", "changed directly on the store")
    results, cursor = api.poll()
    assert cursor is None
    assert [r.source_id for r in results] == ["s"]
    assert _held(world) == {dependent}
    assert _status(world, dependent) is ContractStatus.STALE
    assert api.poll() == ([], None)
    assert len(world.rows("holds")) == 1


def test_poll_detects_a_source_that_returns_to_an_earlier_revision(world: Any) -> None:
    _chunks(world, "s")
    dependent = _contract(world, "s")
    api = world.as_("alice")
    for content in ("second version", "content of s", "second version"):
        world.write("s", content)
        results, _ = api.poll()
        assert len(results) == 1
        assert _held(world) == {dependent}


def test_poll_pages_cover_every_source(world: Any) -> None:
    names = [f"s{i}" for i in range(7)]
    _chunks(world, *names)
    contracts = {_contract(world, name) for name in names}
    for name in names:
        world.write(name, f"new {name}")
    api = world.as_("alice")
    seen: list[str] = []
    after = ""
    for _ in range(10):
        results, cursor = api.poll(limit=3, after=after)
        assert len(results) <= 3
        seen.extend(r.source_id for r in results)
        if cursor is None:
            break
        after = cursor
    else:
        pytest.fail("poll cursor never ended")
    assert sorted(seen) == names
    assert _held(world) == contracts


# -- isolation and visibility --------------------------------------------


def test_change_in_another_pipeline_does_not_touch_this_one(world: Any) -> None:
    world.grant("alice", pipelines=("pipe", "other"))
    _chunks(world, "s")
    world.write("o", "other pipeline source", pipeline_id="other")
    here = _contract(world, "s")
    there = _contract(world, "o", pipeline="other")
    other = world.as_("alice", "other")
    old = world.revision("s")
    world.write("o", "changed", pipeline_id="other")
    other.poll()
    # Naming this pipeline's source from the other one must not reach it either.
    other.ingest("foreign", "s", old, f"s@{'1' * 16}")
    assert _held(world) == {there}
    assert _revision_of(world, here) == 1
    assert _status(world, here) is ContractStatus.VALID
    assert world.rows("impacts", "pipeline_id='pipe'") == []
    assert world.as_("alice").poll() == ([], None)


def test_change_ids_are_per_pipeline(world: Any) -> None:
    world.grant("alice", pipelines=("pipe", "other"))
    _chunks(world, "s")
    world.write("o", "other pipeline source", pipeline_id="other")
    old, new = _rewrite(world, "s", "changed")
    world.as_("alice").ingest("c1", "s", old, new)
    result = world.as_("alice", "other").ingest("c1", "o", f"o@{'1' * 16}", f"o@{'2' * 16}")
    assert not result.replayed


def test_hidden_chunks_are_left_out_of_affected_ids(world: Any) -> None:
    _chunks(world, "s", "open")
    world.write("secret", "restricted derivation", base_trust=0.2)
    world.write("hint", "restricted hint", base_trust=0.2)
    _derived(world, "open", "s")
    _derived(world, "secret", "s")
    world.edge("hint", "s", "supports")
    world.grant("bob", access_filter=AccessFilter(min_trust=0.5))
    old, new = _rewrite(world, "s", "changed")
    theirs = world.as_("bob").ingest("c1", "s", old, new)
    assert sorted(theirs.affected_ids) == ["open", "s"]
    assert sorted(theirs.affected_revisions) == ["open", "s"]
    assert "secret" not in repr(theirs) and "hint" not in repr(theirs)
    # The stored impact is complete; only the view is filtered.
    mine = world.as_("alice").ingest("c1", "s", old, new)
    assert sorted(mine.affected_ids) == ["open", "s", "secret"]


# -- announcements that do not match the store -------------------------------


def test_an_announcement_that_is_not_followed_up_leaves_the_change_to_polling(world: Any) -> None:
    """Early, swapped or reordered: old_rev is already the current revision."""
    world.write("p", "one")
    world.write("c", "derived")
    world.edge("c", "p")
    contract = _contract(world, "c")
    before = world.revision("p")
    world.replace("p", "p2", "two")
    now = world.revision("p")
    result = world.as_("bob").ingest("swapped", "p", now, before)
    assert result.impacted_contracts == ()
    assert ("announced_revision_not_observed" in {p["reason"] for p in result.pending_checks})
    world.as_("bob").poll()
    assert _status(world, contract) is ContractStatus.STALE


def test_a_made_up_old_revision_holds_nobody(world: Any) -> None:
    world.write("p", "one")
    world.write("c", "derived")
    world.edge("c", "p")
    contract = _contract(world, "c")
    world.as_("alice").subscribe(role="r", expires_at=world.clock.now() + WEEK, source_id="p")
    for number, forged in enumerate(("p@" + "0" * 16, "gone@" + "1" * 16)):
        world.as_("bob").ingest(f"forged{number}", "p", forged, world.revision("p"))
    assert _status(world, contract) is ContractStatus.VALID
    assert world.rows("holds") == [] and world.rows("outbox") == []


def test_a_wrong_old_revision_does_not_hide_an_in_place_rewrite(world: Any) -> None:
    """The head was rewritten in place, but the event names the version before it."""
    world.write("p", "one")
    first = world.revision("p")
    world.replace("p", "p2", "two")
    world.write("c", "derived from two")
    world.edge("c", "p2")
    contract = _contract(world, "c")
    world.write("p2", "three", supersedes="p")
    world.as_("rita").ingest("late", "p2", first, world.revision("p2"))
    world.as_("rita").poll()
    assert _status(world, contract) is ContractStatus.STALE


def test_a_late_event_about_a_real_earlier_version_still_counts(world: Any) -> None:
    world.write("p", "one")
    first = world.revision("p")
    world.write("c", "derived from one")
    world.edge("c", "p")
    world.replace("p", "p2", "two")
    contract = _contract(world, "c")  # registers with a warning: its parent was replaced
    world.as_("rita").ingest("late", "p", first, world.revision("p"))
    assert _held(world) == {contract}


def test_a_subscribed_source_is_polled_without_any_contract(world: Any) -> None:
    world.write("p", "one")
    world.as_("alice").subscribe(role="owner", expires_at=world.clock.now() + WEEK, source_id="p")
    world.replace("p", "p2", "two")
    world.as_("rita").poll()
    assert [o["recipient"] for o in world.rows("outbox")] == ["alice"]


def test_missing_and_hidden_sources_give_the_same_answer(world: Any) -> None:
    world.write("secret", "restricted", base_trust=0.3)
    world.grant("bob", access_filter=AccessFilter(min_trust=0.5))
    answers = []
    for source in ("secret", "missing"):
        result = world.as_("bob").ingest(f"c-{source}", source, f"{source}@" + "0" * 15 + "1", f"{source}@" + "f" * 16)
        shown = result.to_dict()
        answers.append([shown["current_revision"], shown["affected_ids"], shown["out_of_order"],
                        [p["reason"] for p in shown["pending_checks"]]])
    assert answers[0] == answers[1]


def test_listing_unfinished_walks_needs_access(world: Any) -> None:
    api = world.as_("bob")
    world.directory.revoke("team", "bob")
    with pytest.raises(AccessDenied):
        api.impacts.incomplete(api.scope)
