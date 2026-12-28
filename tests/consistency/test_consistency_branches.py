"""Feature 08: knowledge branches."""

from __future__ import annotations

import json
import random
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from ncp.consistency import Assumption, BranchEntry, ContractStatus
from ncp.consistency.branches import withdraw_approvals
from ncp.consistency.errors import (
    AccessDenied, ChangeConflict, ConsistencyError, EvidenceRejected, InvalidInput, NotFound, RevisionConflict,
    StateError, TransitionRefused,
)
from ncp.consistency.witness import RECOVERY, sidecar_scope
from ncp.context_policy import AccessFilter

TEAM = "team"
PIPE = "pipe"
WEEK = 7 * 86400.0
DATABASE = "slow database writes cause the consumer lag"
SKEW = "skewed partition keys overload a few consumers"


class Crash(BaseException):
    """The process dying: not something ``except Exception`` can handle."""


def _setup(world: Any) -> dict[str, str]:
    """A source to replace, and evidence for two findings. Returns the pinned base."""
    world.write("s", "consumer lag has an unknown cause")
    world.write("ev", "profiler shows hot partitions")
    world.write("ev2", "key histogram is lopsided")
    return {"s": world.revision("s")}


def _entry(key: str = "cause", content: str = SKEW, **fields: Any) -> BranchEntry:
    return BranchEntry(key, content, **{"evidence_ids": ("ev",), **fields})


def _branch(world: Any, base: dict[str, str], *entries: BranchEntry, owner: str = "alice") -> str:
    api = world.as_(owner)
    branch = api.fork(base, name="hypothesis")
    for revision, entry in enumerate(entries, start=1):
        api.put_entry(branch.branch_id, revision, entry)
    return branch.branch_id


def _approved(world: Any, base: dict[str, str], *entries: BranchEntry) -> tuple[Any, Any]:
    branch_id = _branch(world, base, *entries)
    proposal = world.as_("alice").propose_merge(branch_id, base)
    assert proposal.status == "pending", proposal.conflicts
    return proposal, world.as_("rita").approve(proposal.proposal_id, proposal.digest, "checked")


def _replacing(world: Any) -> tuple[Any, Any]:
    base = _setup(world)
    return _approved(world, base, _entry(base_source_id="s"))


def _two(world: Any) -> tuple[Any, Any]:
    base = _setup(world)
    return _approved(
        world, base, _entry("a", DATABASE, evidence_ids=("ev",)), _entry("b", SKEW, evidence_ids=("ev2",)))


def _sql(tmp_path: Path, sql: str, *params: Any) -> list[tuple[Any, ...]]:
    connection = sqlite3.connect(tmp_path / "ncp.db")
    try:
        rows = connection.execute(sql, params).fetchall()
        connection.commit()
        return rows
    finally:
        connection.close()


def _copies(tmp_path: Path, content: str) -> list[str]:
    return [r[0] for r in _sql(tmp_path, "SELECT chunk_id FROM chunks WHERE content = ?", content)]


def _proposal_status(world: Any) -> str:
    return world.rows("proposals")[0]["status"]


def _main_sees(world: Any, content: str) -> bool:
    api = world.as_("alice")
    found = [g.chunk.content for g in api.search(content, k=20)]
    found += [g.chunk.content for g in api.read(["s"])]
    found += [c.content for c in world.store.query(content, k=20, pipeline_id=PIPE)]
    return content in found


# -- isolation and comparison ---------------------------------------------


def test_hypotheses_are_invisible_to_main_until_promoted(world: Any) -> None:
    base = _setup(world)
    _branch(world, base, _entry(content=DATABASE, base_source_id="s"))
    skew = _branch(world, base, _entry(content=SKEW, base_source_id="s"))
    for content in (DATABASE, SKEW):
        assert not _main_sees(world, content)
    proposal = world.as_("alice").propose_merge(skew, base)
    approval = world.as_("rita").approve(proposal.proposal_id, proposal.digest, "checked")
    assert not _main_sees(world, SKEW)
    assert world.as_("alice").apply(approval.approval_id, "r1").status == "applied"
    assert _main_sees(world, SKEW)
    assert not _main_sees(world, DATABASE)


def test_only_owner_and_reviewers_can_see_a_branch(world: Any) -> None:
    base = _setup(world)
    branch_id = _branch(world, base, _entry())
    other = _branch(world, base, _entry(), owner="bob")
    assert world.as_("alice").branch(branch_id).owner == "alice"
    assert world.as_("rita").branch(branch_id).entries[0].content == SKEW
    bob = world.as_("bob")
    for action in (
        lambda: bob.branch(branch_id),
        lambda: bob.compare(branch_id),
        lambda: bob.compare(other, branch_id),
        lambda: bob.put_entry(branch_id, 2, _entry("x")),
        lambda: bob.reject_entry(branch_id, 2, "cause", "no"),
        lambda: bob.rebase(branch_id, 2, base),
        lambda: bob.abandon(branch_id, 2, "no"),
        lambda: bob.propose_merge(branch_id, base),
    ):
        with pytest.raises(NotFound):
            action()
    with pytest.raises(AccessDenied):
        world.as_("rita").put_entry(branch_id, 2, _entry("x"))


def test_compare_with_main_and_between_branches(world: Any) -> None:
    for name in ("kept", "moved", "edited", "clash"):
        world.write(name, f"source {name}")
    base = {name: world.revision(name) for name in ("kept", "moved", "edited", "clash")}
    left = _branch(
        world, base,
        _entry("e", "edited by left", base_source_id="edited"),
        _entry("c", "left view", base_source_id="clash"),
        _entry("same_new", "agreed finding"),
        _entry("only_left", "left finding"),
    )
    right = _branch(
        world, base,
        _entry("c", "right view", base_source_id="clash"),
        _entry("same_new", "agreed finding"),
        _entry("only_right", "right finding"),
    )
    api = world.as_("alice")

    def statuses(a: str, b: str = "main") -> dict[str, str]:
        return {d.target: d.status for d in api.compare(a, b)}

    assert statuses(left) == {
        "kept": "unchanged", "moved": "unchanged", "edited": "left_only", "clash": "left_only",
        "same_new": "left_only", "only_left": "left_only",
    }
    assert statuses(left, right) == {
        "kept": "unchanged", "moved": "unchanged", "edited": "left_only", "clash": "conflict",
        "same_new": "same", "only_left": "left_only", "only_right": "right_only",
    }
    world.write("moved", "source moved, again")
    world.write("edited", "source edited in main")
    after = statuses(left)
    assert after["moved"] == "main_changed"
    assert after["edited"] == "conflict"
    assert after["kept"] == "unchanged"
    assert statuses(left, right)["moved"] == "main_changed"


# -- a moved base ----------------------------------------------------------


def test_changed_base_blocks_the_proposal(world: Any) -> None:
    base = _setup(world)
    branch_id = _branch(world, base, _entry(base_source_id="s"))
    world.write("s", "main learned something else")
    proposal = world.as_("alice").propose_merge(branch_id, base)
    assert proposal.status == "blocked"
    assert {"target": "s", "reason": "base_changed"} in proposal.conflicts
    with pytest.raises(TransitionRefused):
        world.as_("rita").approve(proposal.proposal_id, proposal.digest, "checked")


def test_base_changed_after_approval_is_stale_and_writes_nothing(world: Any, tmp_path: Path) -> None:
    _, approval = _replacing(world)
    world.write("s", "main learned something else")
    result = world.as_("alice").apply(approval.approval_id, "r1")
    assert result.status == "stale"
    assert _copies(tmp_path, SKEW) == []
    assert world.as_("alice").apply(approval.approval_id, "r1").status == "stale"


def test_fork_from_an_outdated_revision_is_refused(world: Any) -> None:
    base = _setup(world)
    world.write("s", "main learned something else")
    with pytest.raises(RevisionConflict):
        world.as_("alice").fork(base, name="late")
    assert world.rows("branches") == []


def test_rebase_and_rewrite_allows_the_merge(world: Any, tmp_path: Path) -> None:
    base = _setup(world)
    branch_id = _branch(world, base, _entry(base_source_id="s"))
    world.write("s", "main learned something else")
    api = world.as_("alice")
    fresh = {"s": world.revision("s")}
    revision = api.rebase(branch_id, 2, fresh)
    stale = api.propose_merge(branch_id, fresh)
    assert stale.status == "blocked"  # not rewritten yet
    api.put_entry(branch_id, revision, _entry(base_source_id="s"))
    proposal = api.propose_merge(branch_id, fresh)
    assert proposal.status == "pending", proposal.conflicts
    approval = world.as_("rita").approve(proposal.proposal_id, proposal.digest, "checked")
    assert api.apply(approval.approval_id, "r1").status == "applied"
    assert len(_copies(tmp_path, SKEW)) == 1


# -- exactly once ----------------------------------------------------------


def test_repeated_apply_publishes_once(world: Any, tmp_path: Path) -> None:
    _, approval = _replacing(world)
    api = world.as_("alice")
    first = api.apply(approval.approval_id, "r1")
    second = api.apply(approval.approval_id, "r1")
    assert (first.status, second.status, second.replayed) == ("applied", "applied", True)
    assert _copies(tmp_path, SKEW) == [first.items["cause"]["chunk_id"]]
    with pytest.raises(ChangeConflict):
        api.apply(approval.approval_id, "r2")
    assert len(_copies(tmp_path, SKEW)) == 1


@pytest.mark.parametrize("attempt", range(3))
def test_concurrent_apply_publishes_once(world: Any, tmp_path: Path, attempt: int) -> None:
    _, approval = _replacing(world)
    barrier = threading.Barrier(8)

    def run(_: int) -> Any:
        api = world.as_("alice")
        barrier.wait(timeout=30)
        return api.apply(approval.approval_id, "r1")

    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(run, range(8)))
    assert {r.status for r in results} == {"applied"}, [(r.status, r.reason, r.items) for r in results]
    assert len(_copies(tmp_path, SKEW)) == 1
    assert _proposal_status(world) == "applied"
    assert len(world.rows("impacts")) == 1


# -- who may approve -------------------------------------------------------


def test_proposer_and_non_reviewers_cannot_approve(world: Any) -> None:
    base = _setup(world)
    branch_id = _branch(world, base, _entry(), owner="rita")
    proposal = world.as_("rita").propose_merge(branch_id, base)
    with pytest.raises(AccessDenied):
        world.as_("rita").approve(proposal.proposal_id, proposal.digest, "mine")
    with pytest.raises(AccessDenied):
        world.as_("bob").approve(proposal.proposal_id, proposal.digest, "fine")
    world.grant("rob", reviewer=True)
    with pytest.raises(RevisionConflict):
        world.as_("rob").approve(proposal.proposal_id, "0" * 64, "fine")
    assert _proposal_status(world) == "pending"


@pytest.mark.parametrize("how", ["revoked", "demoted"])
def test_approver_who_lost_rights_blocks_publication(world: Any, tmp_path: Path, how: str) -> None:
    _, approval = _replacing(world)
    if how == "revoked":
        world.directory.revoke(TEAM, "rita")
    else:
        world.grant("rita")
    result = world.as_("alice").apply(approval.approval_id, "r1")
    assert result.status == "pending"
    assert result.reason == "approver_not_authorized"
    assert _copies(tmp_path, SKEW) == []


def test_expired_approval_is_stale(world: Any, tmp_path: Path) -> None:
    _, approval = _replacing(world)
    world.clock.advance(approval.expires_at - world.clock.now() + 1)
    assert world.as_("alice").apply(approval.approval_id, "r1").status == "stale"
    assert _copies(tmp_path, SKEW) == []


# -- interrupted -----------------------------------------------------------


def _fail_after(monkeypatch: pytest.MonkeyPatch, store: Any, method: str, error: BaseException) -> None:
    """The call takes effect, then its reply is lost."""
    real = getattr(store, method)

    def call(*args: Any, **kwargs: Any) -> Any:
        real(*args, **kwargs)
        raise error

    monkeypatch.setattr(store, method, call)


@pytest.mark.parametrize("method", ["write", "supersede"])
def test_kill_after_a_store_change_is_reconciled(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, method: str
) -> None:
    _, approval = _replacing(world)
    _fail_after(monkeypatch, world.store, method, Crash())
    with pytest.raises(Crash):
        world.as_("alice").apply(approval.approval_id, "r1")
    monkeypatch.undo()
    assert len(world.as_("alice").branches.unfinished(world.as_("alice").scope)) == 1
    result = world.as_("alice").apply(approval.approval_id, "r1")
    assert result.status == "applied"
    assert result.items["cause"]["state"] == "reconciled"
    assert _copies(tmp_path, SKEW) == [result.items["cause"]["chunk_id"]]
    assert _proposal_status(world) == "applied"
    assert [g.chunk.content for g in world.as_("alice").read(["s"])] == [SKEW]


@pytest.mark.parametrize("method", ["write", "supersede"])
def test_lost_reply_is_reconciled(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, method: str
) -> None:
    _, approval = _replacing(world)
    _fail_after(monkeypatch, world.store, method, OSError("reply lost"))
    first = world.as_("alice").apply(approval.approval_id, "r1")
    assert first.status == "partial"
    monkeypatch.undo()
    result = world.as_("alice").apply(approval.approval_id, "r1")
    assert result.status == "applied"
    assert result.items["cause"]["state"] == "reconciled"
    assert len(_copies(tmp_path, SKEW)) == 1
    assert [g.chunk.content for g in world.as_("alice").read(["s"])] == [SKEW]


def _refuse_second(monkeypatch: pytest.MonkeyPatch, store: Any) -> None:
    real = store.write

    def write(chunk: Any, **kwargs: Any) -> bool:
        return False if chunk.content == SKEW else real(chunk, **kwargs)

    monkeypatch.setattr(store, "write", write)


def _assert_partial(world: Any, result: Any) -> None:
    assert result.status == "partial"
    assert result.items["a"]["state"] == "published"
    assert result.items["b"]["state"] not in ("published", "reconciled")
    api = world.as_("alice")
    assert [u["request_id"] for u in api.branches.unfinished(api.scope)] == ["r1"]


def _assert_completed(world: Any, tmp_path: Path) -> None:
    api = world.as_("alice")
    result = api.apply(result_id := world.rows("proposals")[0]["approval_id"], "r1")
    assert result.status == "applied", (result_id, result)
    assert len(_copies(tmp_path, DATABASE)) == 1
    assert len(_copies(tmp_path, SKEW)) == 1
    assert api.branches.unfinished(api.scope) == []


def test_partial_merge_after_a_refused_write_completes_on_retry(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, approval = _two(world)
    _refuse_second(monkeypatch, world.store)
    _assert_partial(world, world.as_("alice").apply(approval.approval_id, "r1"))
    assert _copies(tmp_path, SKEW) == []
    monkeypatch.undo()
    _assert_completed(world, tmp_path)


@pytest.mark.parametrize("how", ["unavailable", "held"])
def test_evidence_lost_between_entries_leaves_a_partial_merge(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    _, approval = _two(world)
    real = world.store.write

    def move(to: str, *evidence: str) -> None:
        api = world.as_("rita")
        api.transition("ev2", api.item_status("ev2").revision, to, *evidence, to=to)

    def write(chunk: Any, **kwargs: Any) -> bool:
        written = real(chunk, **kwargs)
        if chunk.content == DATABASE:
            if how == "held":
                move("contested")
                move("quarantined")
            else:
                _sql(tmp_path, "UPDATE chunks SET valid_to = 1 WHERE chunk_id = 'ev2'")
        return written

    monkeypatch.setattr(world.store, "write", write)
    _assert_partial(world, world.as_("alice").apply(approval.approval_id, "r1"))
    assert _copies(tmp_path, SKEW) == []
    monkeypatch.undo()
    if how == "held":
        revision = world.revision("ev2")
        time.sleep(0.05)
        world.clock.advance(time.time() - world.clock.now())
        time.sleep(0.05)
        world.evidence("release", revision, written_by="someone-else")
        move("restored", "release")
    else:
        _sql(tmp_path, "UPDATE chunks SET valid_to = NULL WHERE chunk_id = 'ev2'")
    _assert_completed(world, tmp_path)


def test_publishing_disabled_is_pending_and_can_be_applied_later(world: Any, tmp_path: Path) -> None:
    _, approval = _replacing(world)
    result = world.as_("alice", publishing=False).apply(approval.approval_id, "r1")
    assert result.status == "pending"
    assert _copies(tmp_path, SKEW) == []
    assert world.as_("alice").apply(approval.approval_id, "r1").status == "applied"
    assert len(_copies(tmp_path, SKEW)) == 1


# -- entries ---------------------------------------------------------------


@pytest.mark.parametrize(
    "fields",
    [
        {"src": "tool_result"},
        {"src": "user_verified"},
        {"src": "agent_inferred", "base_trust": 0.61},
        {"src": "synthesis", "base_trust": 0.71},
    ],
)
def test_entries_cannot_claim_more_than_a_hypothesis(world: Any, fields: dict[str, Any]) -> None:
    branch_id = _branch(world, _setup(world))
    with pytest.raises(InvalidInput):
        world.as_("alice").put_entry(branch_id, 1, _entry(**fields))
    assert world.rows("branch_items") == []


@pytest.mark.parametrize("evidence", [(), ("guess",)])
def test_missing_or_inferred_evidence_blocks_the_proposal(world: Any, evidence: tuple[str, ...]) -> None:
    base = _setup(world)
    world.write("guess", "i think it is skew", src="agent_inferred", base_trust=0.5)
    branch_id = _branch(world, base, _entry(evidence_ids=evidence))
    proposal = world.as_("alice").propose_merge(branch_id, base)
    assert proposal.status == "blocked"
    assert [c["target"] for c in proposal.conflicts] == ["cause"]


def test_user_verified_source_is_not_replaced(world: Any) -> None:
    world.write("s", "a person confirmed this", src="user_verified")
    world.write("ev", "profiler shows hot partitions")
    base = {"s": world.revision("s")}
    branch_id = _branch(world, base, _entry(base_source_id="s"))
    proposal = world.as_("alice").propose_merge(branch_id, base)
    assert proposal.status == "blocked"
    assert {"target": "s", "reason": "would_replace_verified_source"} in proposal.conflicts


def test_entry_on_a_quarantined_base_is_blocked(world: Any) -> None:
    base = _setup(world)
    branch_id = _branch(world, base, _entry(base_source_id="s"))
    rita = world.as_("rita")
    rita.transition("s", 0, "suspicious", to="contested")
    rita.transition("s", 1, "wrong", to="quarantined")
    proposal = world.as_("alice").propose_merge(branch_id, base)
    assert proposal.status == "blocked"
    assert {"target": "s", "reason": "base_held"} in proposal.conflicts


# -- a restored sidecar -----------------------------------------------------


def _recovery(world: Any, state: str) -> None:
    """What a restore, or the review of one, leaves in the file."""
    with world.state.transaction() as connection:
        if state == "closed":
            withdraw_approvals(world.state, connection, sidecar_scope("rita"))
        world.state.audit(connection, sidecar_scope("rita"), f"recovery_{state}", *RECOVERY, to_state=state)


def test_nothing_is_merged_from_a_restored_sidecar_until_it_was_reviewed(world: Any, tmp_path: Path) -> None:
    """The hold on the base came after the backup, so the restored sidecar would let the merge through."""
    base = _setup(world)
    alice, rita = world.as_("alice"), world.as_("rita")
    unproposed = _branch(world, base, _entry("other", DATABASE))
    waiting = alice.propose_merge(_branch(world, base, _entry("waiting", DATABASE)), base)
    proposal, approval = _approved(world, base, _entry(base_source_id="s"))
    backup = world.state.backup(tmp_path / "backup.db")
    rita.transition("s", 0, "measured wrong", to="quarantined")
    world.state = world.state.restore(backup, tmp_path / "restored.db", clock=world.clock)
    alice, rita = world.as_("alice"), world.as_("rita")
    before = world.rows("proposals"), world.rows("audit")
    for ask in (lambda: alice.propose_merge(unproposed, base), lambda: rita.approve(waiting.proposal_id, waiting.digest, "ok"),
                lambda: alice.apply(approval.approval_id, "req")):
        with pytest.raises(StateError, match="not been reviewed"):
            ask()
    assert (world.rows("proposals"), world.rows("audit")) == before
    assert _copies(tmp_path, SKEW) == _copies(tmp_path, DATABASE) == []

    rita.transition("s", 0, "measured wrong", to="quarantined")  # the reviewer places it again
    _recovery(world, "closed")
    with pytest.raises(TransitionRefused, match="withdrawn"):
        alice.apply(approval.approval_id, "req")
    fresh = rita.approve(proposal.proposal_id, proposal.digest, "checked again")
    result = alice.apply(fresh.approval_id, "req")
    assert result.items["cause"]["state"] == "base_held" and _copies(tmp_path, SKEW) == []


@pytest.mark.parametrize("when", ["between_entries", "before_the_write", "with_a_refusal"])
def test_a_merge_stops_if_the_sidecar_is_a_restored_one_by_then(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, when: str,
) -> None:
    proposal, approval = _two(world)
    alice = world.as_("alice")
    evidence, asked = alice.branches._evidence, []

    def meanwhile(*args: Any) -> Any:
        found = evidence(*args)
        asked.append(1)
        if len(asked) == 2 and when != "between_entries":
            _recovery(world, "pending")
            if when == "with_a_refusal":
                raise EvidenceRejected("it is held, or was")
        return found

    monkeypatch.setattr(alice.branches, "_evidence", meanwhile)
    if when == "between_entries":
        _after_first_write(monkeypatch, world.store, lambda: _recovery(world, "pending"))
    with pytest.raises(StateError, match="not been reviewed"):
        alice.apply(approval.approval_id, "req")
    assert len(_copies(tmp_path, DATABASE)) == 1 and _copies(tmp_path, SKEW) == []
    assert _proposal_status(world) == "applying"  # as after any interruption
    assert len(asked) == (1 if when == "between_entries" else 2)

    _recovery(world, "closed")
    with pytest.raises(TransitionRefused, match="withdrawn"):
        alice.apply(approval.approval_id, "req")
    fresh = world.as_("rita").approve(proposal.proposal_id, proposal.digest, "checked again")
    assert alice.apply(fresh.approval_id, "req").status == "applied"
    assert len(_copies(tmp_path, DATABASE)) == len(_copies(tmp_path, SKEW)) == 1


def test_maintenance_goes_on_while_a_recovery_is_pending(world: Any) -> None:
    """It records what changed since the backup, which the reviewer needs."""
    base = _setup(world)
    alice = world.as_("alice")
    alice.register("task", [Assumption("cause", "s")], world.clock.now() + WEEK)
    _recovery(world, "pending")
    world.write("s", "consumer lag has a known cause")
    assert world.revision("s") != base["s"]
    alice.run_once(dry_run=False)
    assert [row["source_id"] for row in world.rows("holds", "status='open'")] == ["s"]


def test_rejected_hypothesis_is_kept_and_not_promoted(world: Any, tmp_path: Path) -> None:
    base = _setup(world)
    branch_id = _branch(world, base, _entry("db", DATABASE), _entry("skew", SKEW))
    api = world.as_("alice")
    api.reject_entry(branch_id, 3, "db", "write latency unchanged", conditions=["500-partitions"])
    proposal = api.propose_merge(branch_id, base)
    assert proposal.item_keys == ("skew",)
    approval = world.as_("rita").approve(proposal.proposal_id, proposal.digest, "checked")
    assert api.apply(approval.approval_id, "r1").status == "applied"
    assert _copies(tmp_path, DATABASE) == []
    kept = {e.item_key: e for e in api.branch(branch_id).entries}["db"]
    assert (kept.status, kept.rejected_reason, kept.conditions, kept.content) == (
        "rejected", "write latency unchanged", ("500-partitions",), DATABASE)


@pytest.mark.parametrize("removal", ["tombstoned", "tombstone_lapsed", "expired"])
def test_a_removed_publication_is_not_resurrected(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, removal: str
) -> None:
    _, approval = _two(world)
    _refuse_second(monkeypatch, world.store)
    first = world.as_("alice").apply(approval.approval_id, "r1")
    _assert_partial(world, first)
    monkeypatch.undo()
    published = first.items["a"]["chunk_id"]
    if removal == "tombstoned":
        world.store.tombstone(published)
    elif removal == "tombstone_lapsed":
        world.store.tombstone(published, ttl_seconds=-1)
    else:
        _sql(tmp_path, "UPDATE chunks SET expiry = 1 WHERE chunk_id = ?", published)
    world.write("later", "unrelated later write")  # the store collects what has lapsed
    world.as_("alice").apply(approval.approval_id, "r1")
    assert _copies(tmp_path, DATABASE) == []


def test_promoting_a_replacement_holds_dependent_contracts(world: Any) -> None:
    base = _setup(world)
    bob = world.as_("bob")
    contract = bob.register("task", [Assumption("k", "s")], world.clock.now() + WEEK)
    _, approval = _approved(world, base, _entry(base_source_id="s"))
    assert bob.open_holds(contract.contract_id) == []
    assert world.as_("alice").apply(approval.approval_id, "r1").status == "applied"
    holds = bob.open_holds(contract.contract_id)
    assert len(holds) == 1
    revision = bob.contracts.get(contract.contract_id, bob.scope).revision
    assert bob.validate(contract.contract_id, revision).status is ContractStatus.STALE


# -- optimistic concurrency ------------------------------------------------


def test_stale_expected_revision_is_refused(world: Any) -> None:
    base = _setup(world)
    branch_id = _branch(world, base, _entry())
    api = world.as_("alice")
    for action in (
        lambda: api.put_entry(branch_id, 1, _entry("other")),
        lambda: api.reject_entry(branch_id, 1, "cause", "no"),
        lambda: api.rebase(branch_id, 1, base),
        lambda: api.abandon(branch_id, 1, "no"),
    ):
        with pytest.raises(RevisionConflict):
            action()
    branch = api.branch(branch_id)
    assert (branch.revision, branch.status, [e.status for e in branch.entries]) == (2, "open", ["hypothesis"])


def test_concurrent_puts_on_one_revision_have_one_winner(world: Any) -> None:
    branch_id = _branch(world, _setup(world))
    barrier = threading.Barrier(6)

    def put(number: int) -> str:
        api = world.as_("alice")
        barrier.wait(timeout=30)
        try:
            api.put_entry(branch_id, 1, _entry(f"k{number}", f"finding {number}"))
        except ConsistencyError as exc:
            return exc.code
        return "ok"

    with ThreadPoolExecutor(6) as pool:
        outcomes = sorted(pool.map(put, range(6)))
    assert outcomes == ["ok"] + ["revision_conflict"] * 5
    assert len(world.rows("branch_items")) == 1


def test_unfinished_merges_are_listed_for_their_owner_and_reviewers_only(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, approval = _replacing(world)
    _fail_after(monkeypatch, world.store, "write", Crash())
    with pytest.raises(Crash):
        world.as_("alice").apply(approval.approval_id, "r1")
    monkeypatch.undo()
    assert [m["request_id"] for m in world.as_("alice").unfinished_merges()] == ["r1"]
    assert len(world.as_("rita").unfinished_merges()) == 1
    assert world.as_("bob").unfinished_merges() == []
    world.directory.revoke(TEAM, "alice")
    with pytest.raises(AccessDenied):
        world.as_("alice").unfinished_merges()


def test_compare_does_not_name_a_version_the_caller_may_not_read(world: Any) -> None:
    base = _setup(world)
    branch = world.as_("alice").fork(base, name="n")
    world.replace("s", "s-hidden", "a restricted finding", base_trust=0.3)
    world.grant("alice", access_filter=AccessFilter(min_trust=0.7))
    (difference,) = world.as_("alice").compare(branch.branch_id)
    assert (difference.status, difference.current_revision) == ("main_changed", None)


# -- two proposals, access and authorship -------------------------------------


def _two_approved(world: Any) -> list[Any]:
    base = _setup(world)
    branch_id = _branch(world, base, _entry())
    approvals = []
    for _ in range(2):
        proposal = world.as_("alice").propose_merge(branch_id, base)
        approvals.append(world.as_("rita").approve(proposal.proposal_id, proposal.digest, "checked"))
    return approvals


def test_two_proposals_of_one_branch_promote_once(world: Any, tmp_path: Path) -> None:
    first, second = _two_approved(world)
    assert world.as_("alice").apply(first.approval_id, "r1").status == "applied"
    late = world.as_("alice").apply(second.approval_id, "r2")
    assert (late.status, late.reason) == ("stale", "branch_merged")
    assert len(_copies(tmp_path, SKEW)) == 1


def test_an_unfinished_merge_blocks_the_other_proposal_and_edits(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first, second = _two_approved(world)
    _fail_after(monkeypatch, world.store, "write", Crash())
    with pytest.raises(Crash):
        world.as_("alice").apply(first.approval_id, "r1")
    monkeypatch.undo()
    alice = world.as_("alice")
    branch_id = world.rows("branches")[0]["branch_id"]
    with pytest.raises(TransitionRefused):
        alice.apply(second.approval_id, "r2")
    with pytest.raises(TransitionRefused):
        alice.put_entry(branch_id, 2, _entry("other"))
    with pytest.raises(TransitionRefused):
        alice.abandon(branch_id, 2, "give up")
    assert alice.apply(first.approval_id, "r1").status == "applied"
    assert len(_copies(tmp_path, SKEW)) == 1


@pytest.mark.parametrize("hidden", ["s", "ev"])
def test_a_reviewer_cannot_review_what_builds_on_hidden_sources(world: Any, hidden: str) -> None:
    base = _setup(world)
    if hidden == "ev":
        world.write("ev", "profiler shows hot partitions", base_trust=0.3)
    else:
        world.write("s", "consumer lag has an unknown cause", base_trust=0.3)
    branch_id = _branch(world, base, _entry(base_source_id="s"))
    proposal = world.as_("alice").propose_merge(branch_id, base)
    world.grant("rita", reviewer=True, access_filter=AccessFilter(min_trust=0.5))
    with pytest.raises(NotFound):
        world.as_("rita").branch(branch_id)
    with pytest.raises(NotFound):
        world.as_("rita").approve(proposal.proposal_id, proposal.digest, "looks fine")


@pytest.mark.parametrize(("who", "reviewer"), [("rita", True), ("alice", False)])
def test_access_lost_after_approval_stops_the_promotion(
    world: Any, tmp_path: Path, who: str, reviewer: bool
) -> None:
    _, approval = _replacing(world)
    world.grant("sam", reviewer=True)
    world.grant(who, reviewer=reviewer, access_filter=AccessFilter(min_trust=0.99))
    result = world.as_("sam").apply(approval.approval_id, "r1")
    assert (result.status, result.reason) == (
        "pending", "approver_not_authorized" if reviewer else "proposer_not_authorized")
    assert _copies(tmp_path, SKEW) == []


def test_a_proposer_cannot_supply_the_evidence_that_releases_their_promotion(world: Any) -> None:
    _, approval = _replacing(world)
    chunk_id = world.as_("alice").apply(approval.approval_id, "r1").items["cause"]["chunk_id"]
    assert world.store.get_chunk_records_by_ids([chunk_id])[chunk_id]["chunk"].written_by == "alice"
    rita = world.as_("rita")
    rita.transition(chunk_id, 0, "doubtful", to="quarantined")
    world.evidence("own", world.revision(chunk_id), written_by="alice")
    with pytest.raises(EvidenceRejected):
        rita.transition(chunk_id, 1, "fine", "own", to="restored")


# -- every new write needs a valid approval and unmoved pins -------------------


def _interrupted(
    world: Any, monkeypatch: pytest.MonkeyPatch, first: BranchEntry, second: BranchEntry
) -> tuple[Any, Any]:
    """An approved two-entry merge on ``s`` and ``dep``, killed right after its first write."""
    base = _setup(world)
    world.write("dep", "the topic has 100 partitions")
    base["dep"] = world.revision("dep")
    proposal, approval = _approved(world, base, first, second)
    _fail_after(monkeypatch, world.store, "write", Crash())
    with pytest.raises(Crash):
        world.as_("alice").apply(approval.approval_id, "r1")
    monkeypatch.undo()
    return proposal, approval


ADDED = _entry("a", DATABASE)
REPLACING = _entry("a", DATABASE, base_source_id="s")
SECOND = _entry("b", SKEW, evidence_ids=("ev2",))


@pytest.mark.parametrize("first", [ADDED, REPLACING], ids=["added", "replacing"])
def test_retry_after_expiry_writes_nothing_new_until_reapproved(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, first: BranchEntry
) -> None:
    proposal, approval = _interrupted(world, monkeypatch, first, SECOND)
    world.clock.advance(approval.expires_at - world.clock.now())
    alice = world.as_("alice")
    for _ in range(2):
        result = alice.apply(approval.approval_id, "r1")
        assert (result.status, result.reason) == ("partial", "approval_expired")
        assert {k: v["state"] for k, v in result.items.items()} == {"a": "reconciled", "b": "not_attempted"}
    assert (len(_copies(tmp_path, DATABASE)), _copies(tmp_path, SKEW)) == (1, [])

    with pytest.raises(AccessDenied):
        alice.approve(proposal.proposal_id, proposal.digest, "still fine")
    renewed = world.as_("rita").approve(proposal.proposal_id, proposal.digest, "still right")
    assert (renewed.approval_id, renewed.expires_at > world.clock.now()) == (approval.approval_id, True)
    with pytest.raises(ChangeConflict):
        alice.apply(renewed.approval_id, "r2")
    assert alice.apply(renewed.approval_id, "r1").status == "applied"
    assert (len(_copies(tmp_path, DATABASE)), len(_copies(tmp_path, SKEW))) == (1, 1)


def _after_first_write(monkeypatch: pytest.MonkeyPatch, store: Any, action: Any) -> None:
    real, done = store.write, []

    def write(chunk: Any, **kwargs: Any) -> bool:
        written = real(chunk, **kwargs)
        if chunk.content == DATABASE and not done:
            done.append(True)
            action()
        return written

    monkeypatch.setattr(store, "write", write)


@pytest.mark.parametrize(("what", "reason"), [
    ("expiry", "approval_expired"), ("revoked", "approver_not_authorized"), ("moved", "base_changed")])
def test_conditions_are_checked_again_before_each_write_of_one_call(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, what: str, reason: str
) -> None:
    base = _setup(world)
    world.write("dep", "the topic has 100 partitions")
    base["dep"] = world.revision("dep")
    _, approval = _approved(world, base, ADDED, SECOND)
    _after_first_write(monkeypatch, world.store, {
        "expiry": lambda: world.clock.advance(approval.expires_at - world.clock.now()),
        "revoked": lambda: world.directory.revoke(TEAM, "rita"),
        "moved": lambda: world.write("dep", "the topic has 250 partitions"),
    }[what])
    result = world.as_("alice").apply(approval.approval_id, "r1")
    assert (result.status, result.reason, result.items["a"]["state"]) == ("partial", reason, "published")
    assert _copies(tmp_path, SKEW) == []


@pytest.mark.parametrize("how", ["rewritten", "superseded"])
def test_retry_stops_when_another_pinned_source_moved(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    _, approval = _interrupted(world, monkeypatch, REPLACING, SECOND)
    if how == "rewritten":
        world.write("dep", "the topic has 250 partitions")
    else:
        world.replace("dep", "dep2", "the topic has 250 partitions")
    result = world.as_("alice").apply(approval.approval_id, "r1")
    assert (result.status, result.reason) == ("partial", "base_changed")
    assert result.items["a"]["state"] == "reconciled"
    assert _copies(tmp_path, SKEW) == []


@pytest.mark.parametrize("how", ["rewritten", "superseded", "other_pin_joins_ours"])
def test_only_this_merges_own_change_is_exempt(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    """The entry that replaced ``s`` landed; then someone else changed what it left behind."""
    _, approval = _interrupted(world, monkeypatch, REPLACING, SECOND)
    world.clock.advance(approval.expires_at - world.clock.now())
    ours = world.as_("alice").apply(approval.approval_id, "r1").items["a"]["chunk_id"]
    proposal = world.rows("proposals")[0]
    world.as_("rita").approve(proposal["proposal_id"], proposal["digest"], "still right")
    if how == "rewritten":
        world.write(ours, "somebody else's text", src="agent_inferred", base_trust=0.6,
                    written_by="alice")
    elif how == "superseded":
        world.replace(ours, "theirs", "somebody else's text")
    else:
        assert world.store.supersede("dep", ours)
    result = world.as_("alice").apply(approval.approval_id, "r1")
    assert (result.status, result.reason) == ("partial", "base_changed")
    assert _copies(tmp_path, SKEW) == []


# -- a delayed caller cannot undo what another one completed ---------------------


def _delayed(
    monkeypatch: pytest.MonkeyPatch, store: Any, content: str, meanwhile: Any, error: BaseException | None
) -> None:
    """The first caller to write ``content`` waits until ``meanwhile`` has run, then fails or goes on."""
    real, held = store.write, []

    def write(chunk: Any, **kwargs: Any) -> bool:
        if chunk.content == content and not held:
            held.append(True)
            meanwhile()
            if error is not None:
                raise error
        return real(chunk, **kwargs)

    monkeypatch.setattr(store, "write", write)


@pytest.mark.parametrize("content", [DATABASE, SKEW], ids=["first_entry", "second_entry"])
@pytest.mark.parametrize("error", [OSError("timed out"), InvalidInput("refused"), None], ids=["store", "refused", "ok"])
def test_a_delayed_caller_keeps_another_callers_success(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, content: str, error: BaseException | None
) -> None:
    _, approval = _two(world)
    others: list[Any] = []
    _delayed(monkeypatch, world.store, content,
             lambda: others.append(world.as_("alice").apply(approval.approval_id, "r1")), error)
    late = world.as_("alice").apply(approval.approval_id, "r1")
    assert others[0].status == late.status == "applied"
    row = world.rows("proposals")[0]
    assert row["status"] == "applied"
    assert {k: v["state"] in ("published", "reconciled") for k, v in json.loads(row["results_json"]).items()} == {
        "a": True, "b": True}
    assert (len(_copies(tmp_path, DATABASE)), len(_copies(tmp_path, SKEW))) == (1, 1)


@pytest.mark.parametrize("ending", ["store", "revoked", "expired"])
def test_a_delayed_caller_keeps_another_callers_partial_progress(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ending: str
) -> None:
    """The other caller published ``a`` and stopped; the late one has nothing better to report."""
    _, approval = _two(world)

    def meanwhile() -> None:
        with monkeypatch.context() as patch:
            _refuse_second(patch, world.store)
            assert world.as_("alice").apply(approval.approval_id, "r1").status == "partial"
        if ending == "revoked":
            world.directory.revoke(TEAM, "rita")
        elif ending == "expired":
            world.clock.advance(approval.expires_at - world.clock.now())

    _delayed(monkeypatch, world.store, DATABASE, meanwhile, OSError("timed out"))
    late = world.as_("alice").apply(approval.approval_id, "r1")
    assert (late.status, late.items["a"]["state"]) == ("partial", "published")
    row = world.rows("proposals")[0]
    assert (row["status"], json.loads(row["results_json"])["a"]["state"]) == ("partial", "published")
    assert _copies(tmp_path, SKEW) == []


def test_a_late_refusal_does_not_report_nothing_visible(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One caller decides 'stale' while another one's write is landing."""
    _, approval = _two(world)
    alice = world.as_("alice")
    real, others = alice.branches._publish, []

    def publish(*args: Any, **kwargs: Any) -> str:
        if not others:
            world.clock.advance(approval.expires_at - world.clock.now())
            others.append(world.as_("alice").apply(approval.approval_id, "r1"))
        return str(real(*args, **kwargs))

    monkeypatch.setattr(alice.branches, "_publish", publish)
    late = alice.apply(approval.approval_id, "r1")
    assert others[0].status == "stale"
    assert (late.status, late.reason, late.items["a"]["state"]) == ("partial", "approval_expired", "published")
    assert _proposal_status(world) == "partial"
    assert _copies(tmp_path, SKEW) == []


def test_an_abandoned_merge_is_not_continued_or_reopened(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proposal, approval = _two(world)
    alice = world.as_("alice")

    def abandon() -> None:
        with monkeypatch.context() as patch:
            _refuse_second(patch, world.store)
            assert world.as_("alice").apply(approval.approval_id, "r1").status == "partial"
        branch = world.rows("branches")[0]
        alice.abandon(branch["branch_id"], branch["revision"], "wrong idea")

    _delayed(monkeypatch, world.store, DATABASE, abandon, None)
    assert alice.apply(approval.approval_id, "r1").status == "stale"
    assert (_proposal_status(world), world.rows("branches")[0]["status"]) == ("stale", "abandoned")
    assert _copies(tmp_path, SKEW) == []
    with pytest.raises(TransitionRefused):
        world.as_("rita").approve(proposal.proposal_id, proposal.digest, "again")


def test_another_reviewer_can_renew_a_partial_merge(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proposal, approval = _interrupted(world, monkeypatch, ADDED, SECOND)
    world.directory.revoke(TEAM, "rita")
    result = world.as_("alice").apply(approval.approval_id, "r1")
    assert (result.status, result.reason) == ("partial", "approver_not_authorized")
    world.grant("rob", reviewer=True)
    world.as_("rob").approve(proposal.proposal_id, proposal.digest, "taking over")
    assert world.as_("alice").apply(approval.approval_id, "r1").status == "applied"
    assert (len(_copies(tmp_path, DATABASE)), len(_copies(tmp_path, SKEW))) == (1, 1)


def test_a_store_that_goes_down_during_apply_leaves_a_partial_merge(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, approval = _two(world)
    with monkeypatch.context() as patch:

        def down(*args: Any, **kwargs: Any) -> Any:
            raise OSError("store is down")

        def write(*args: Any, **kwargs: Any) -> Any:
            patch.setattr(world.store, "get_chunk_records_by_ids", down)
            raise OSError("store is down")

        patch.setattr(world.store, "write", write)
        result = world.as_("alice").apply(approval.approval_id, "r1")
    assert (result.status, result.reason) == ("partial", "store_error:OSError")
    assert world.as_("alice").apply(approval.approval_id, "r1").status == "applied"


@pytest.mark.parametrize("seed", range(4))
def test_concurrent_callers_with_failures_never_lose_progress(
    world: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, seed: int
) -> None:
    _, approval = _two(world)
    real, luck, lock = world.store.write, random.Random(seed), threading.Lock()
    barrier = threading.Barrier(8)

    def write(chunk: Any, **kwargs: Any) -> bool:
        with lock:
            before, after, pause = luck.random() < 0.4, luck.random() < 0.3, luck.random() * 0.02
        time.sleep(pause)
        if before:
            raise OSError("not sent")
        written = real(chunk, **kwargs)
        if after:
            raise OSError("reply lost")
        return written

    def run(_: int) -> list[str]:
        barrier.wait(timeout=30)
        return [world.as_("alice").apply(approval.approval_id, "r1").status for _ in range(3)]

    with monkeypatch.context() as patch:
        patch.setattr(world.store, "write", write)
        with ThreadPoolExecutor(8) as pool:
            for statuses in pool.map(run, range(8)):
                # Once a caller has seen "applied", it stays that way.
                assert statuses == sorted(statuses, key=lambda s: s == "applied"), statuses
    assert world.as_("alice").apply(approval.approval_id, "r1").status == "applied"
    assert (len(_copies(tmp_path, DATABASE)), len(_copies(tmp_path, SKEW))) == (1, 1)
    applied = [r["seq"] for r in world.rows("audit", "action='merge_applied' AND to_state='applied'")]
    assert len(applied) == 1
    assert world.rows("audit", "action='merge_applied' AND seq>?", applied[0]) == []
