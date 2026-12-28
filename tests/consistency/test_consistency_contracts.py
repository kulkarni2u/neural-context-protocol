"""Feature 03: knowledge dependency contracts."""

from __future__ import annotations

import json
import math
import sqlite3
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
from typing import Any

import pytest

from ncp.consistency import Assumption, Comparison, ContractStatus, Sidecar
from ncp.consistency.contracts import ContractRegistry
from ncp.consistency.errors import (
    AccessDenied,
    AssumptionFailed,
    ConsistencyError,
    EvidenceRejected,
    EvidenceUnavailable,
    InvalidInput,
    NotFound,
    RevisionConflict,
)
from ncp.consistency.witness import RECOVERY, sidecar_scope
from ncp.context_policy import AccessFilter

WEEK = 7 * 86400.0


def _register(world: Any, *assumptions: Assumption, who: str = "alice") -> Any:
    items = assumptions or (Assumption("schema", "cust"),)
    return world.as_(who).register("task", items, world.clock.now() + WEEK)


def _current(world: Any, contract_id: str, who: str = "alice") -> int:
    api = world.as_(who)
    return api.contracts.get(contract_id, api.scope).revision


def _validate(world: Any, contract_id: str, who: str = "alice") -> Any:
    """Validate at the contract's current revision, so no reason is about the number."""
    return world.as_(who).validate(contract_id, _current(world, contract_id, who))


def _codes(result: Any) -> list[str]:
    return [r.code for r in result.reasons]


def _delete(tmp_path: Path, chunk_id: str) -> None:
    connection = sqlite3.connect(tmp_path / "ncp.db")
    with connection:
        assert connection.execute("DELETE FROM chunks WHERE chunk_id=?", (chunk_id,)).rowcount == 1
    connection.close()


def _store_dump(tmp_path: Path) -> dict[str, list[tuple[Any, ...]]]:
    connection = sqlite3.connect(tmp_path / "ncp.db")
    try:
        return {
            table: sorted(connection.execute(f"SELECT * FROM {table}").fetchall(), key=repr)
            for table in ("chunks", "chunk_edges")
        }
    finally:
        connection.close()


def _stale(world: Any) -> tuple[Any, str]:
    """A contract on ``cust`` with one open hold after v42 -> v43."""
    world.write("cust", {"version": 42})
    contract = _register(world)
    old = world.revision("cust")
    world.write("cust", {"version": 43})
    new = world.revision("cust")
    world.as_("alice").ingest("c43", "cust", old, new)
    return contract, new


def test_schema_advance_makes_the_contract_stale(world: Any) -> None:
    world.write("cust", {"version": 42})
    contract = _register(world, Assumption("schema", "cust", Comparison.equals("version", 42)))
    first = world.as_("alice").validate(contract.contract_id, contract.revision)
    assert first.status is ContractStatus.VALID
    world.replace("cust", "cust_v43", {"version": 43})
    second = world.as_("alice").validate(contract.contract_id, contract.revision)
    assert second.status is ContractStatus.STALE
    assert "revision_changed" in _codes(second)


def test_concurrent_validators_with_the_old_revision_cannot_clear_a_hold(world: Any) -> None:
    contract, _ = _stale(world)
    barrier = threading.Barrier(2)

    def run() -> Any:
        api = world.as_("alice")
        barrier.wait()
        return api.validate(contract.contract_id, contract.revision)

    with ThreadPoolExecutor(2) as pool:
        results = [f.result(timeout=30) for f in [pool.submit(run), pool.submit(run)]]
    assert [r.status for r in results] == [ContractStatus.STALE] * 2
    assert len(world.rows("holds", "status='open'")) == 1


def test_only_one_of_two_concurrent_revalidations_succeeds(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    contract, new = _stale(world)
    proof = world.evidence("ev", new)
    expected = _current(world, contract.contract_id)
    # Both callers finish the evidence check before either may commit.
    barrier = threading.Barrier(2)
    original = ContractRegistry.evidence

    def together(self: ContractRegistry, *args: Any, **kwargs: Any) -> Any:
        cited = original(self, *args, **kwargs)
        barrier.wait(timeout=10)
        return cited

    monkeypatch.setattr(ContractRegistry, "evidence", together)

    def run() -> Any:
        try:
            return world.as_("alice").revalidate(contract.contract_id, expected, [proof])
        except ConsistencyError as exc:
            return exc

    with ThreadPoolExecutor(2) as pool:
        outcomes = [f.result(timeout=30) for f in [pool.submit(run), pool.submit(run)]]
    failures = [o for o in outcomes if isinstance(o, Exception)]
    assert len(failures) == 1 and isinstance(failures[0], RevisionConflict), outcomes
    assert [o.status for o in outcomes if not isinstance(o, Exception)] == [ContractStatus.VALID]


def test_hold_opened_between_evidence_check_and_commit_is_not_cleared(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    contract, seen = _stale(world)
    proof = world.evidence("ev", seen)
    original = ContractRegistry.evidence

    def then_change(self: ContractRegistry, *args: Any, **kwargs: Any) -> Any:
        cited = original(self, *args, **kwargs)
        world.write("cust", {"version": 44})
        world.as_("alice").ingest("c44", "cust", seen, world.revision("cust"))
        return cited

    monkeypatch.setattr(ContractRegistry, "evidence", then_change)
    with pytest.raises(RevisionConflict):
        world.as_("alice").revalidate(
            contract.contract_id, _current(world, contract.contract_id), [proof]
        )
    open_holds = world.rows("holds", "status='open'")
    assert [h["required_revision"] for h in open_holds] == [world.revision("cust")]
    assert _validate(world, contract.contract_id).status is ContractStatus.STALE


# -- unavailable sources -------------------------------------------------


@pytest.mark.parametrize("how", ["missing", "hidden", "tombstoned", "expired"])
def test_unavailable_required_source_is_unknown(world: Any, tmp_path: Path, how: str) -> None:
    fields = {"expiry": world.clock.now() + 100} if how == "expired" else {}
    world.write("cust", "secret schema", **fields)
    contract = _register(world)
    assert _validate(world, contract.contract_id).status is ContractStatus.VALID
    if how == "missing":
        _delete(tmp_path, "cust")
    elif how == "hidden":
        world.grant("alice", access_filter=AccessFilter(min_trust=0.99))
    elif how == "tombstoned":
        world.store.tombstone("cust")
    else:
        world.clock.advance(101)
    result = _validate(world, contract.contract_id)
    assert result.status is ContractStatus.UNKNOWN
    assert _codes(result) == ["evidence_unavailable"]
    assert result.observed_revisions == {}


def test_hidden_source_looks_exactly_like_a_nonexistent_one(world: Any, tmp_path: Path) -> None:
    world.write("cust_hidden", "secret alpha")
    world.write("cust_gone", "secret beta", base_trust=0.99)
    hidden = _register(world, Assumption("schema", "cust_hidden"))
    gone = _register(world, Assumption("schema", "cust_gone"))
    world.grant("alice", access_filter=AccessFilter(min_trust=0.9))
    _delete(tmp_path, "cust_gone")
    shapes = []
    for contract in (hidden, gone):
        result = _validate(world, contract.contract_id)
        shape = result.to_dict()
        assert shape.pop("contract_id") == contract.contract_id
        assert "secret" not in repr(result)
        assert "cust_" not in json.dumps(shape) and "@" not in json.dumps(shape)
        shapes.append(shape)
    assert shapes[0] == shapes[1]


def test_register_error_does_not_reveal_whether_a_source_exists(world: Any) -> None:
    world.write("cust", "secret", base_trust=0.2)
    world.grant("alice", access_filter=AccessFilter(min_trust=0.9))
    errors = []
    for source_id in ("cust", "nope"):
        with pytest.raises(EvidenceUnavailable) as caught:
            _register(world, Assumption("schema", source_id))
        errors.append(str(caught.value))
    assert errors[0] == errors[1]


def test_another_principals_contract_looks_nonexistent(world: Any) -> None:
    contract, _ = _stale(world)
    bob = world.as_("bob")
    theirs = bob.validate(contract.contract_id, contract.revision).to_dict()
    nothing = bob.validate("ctr_nonexistent", contract.revision).to_dict()
    assert theirs.pop("contract_id") != nothing.pop("contract_id")
    assert theirs == nothing
    assert theirs["status"] == "UNKNOWN"
    calls: list[Callable[[str], object]] = [
        lambda cid: bob.contracts.get(cid, bob.scope),
        lambda cid: bob.open_holds(cid),
        lambda cid: bob.revalidate(cid, 2, []),
        lambda cid: bob.renew(cid, 2, world.clock.now() + WEEK),
        lambda cid: bob.retire(cid, 2, "done"),
    ]
    for call in calls:
        messages = []
        for contract_id in (contract.contract_id, "ctr_nonexistent"):
            with pytest.raises(NotFound) as caught:
                call(contract_id)
            messages.append(str(caught.value))
        assert messages[0] == messages[1]
    assert len(world.rows("holds", "status='open'")) == 1


def test_optional_failures_warn_but_stay_valid(world: Any) -> None:
    world.write("cust", {"version": 42})
    world.write("notes", "prose", base_trust=0.3)
    world.write("flags", {"on": True})
    contract = _register(
        world,
        Assumption("schema", "cust"),
        Assumption("notes", "notes", required=False),
        Assumption("flags", "flags", Comparison.equals("on", True), required=False),
    )
    world.write("flags", {"on": False})
    world.grant("alice", access_filter=AccessFilter(min_trust=0.5))
    result = world.as_("alice").validate(contract.contract_id, contract.revision)
    assert result.status is ContractStatus.VALID
    assert result.reasons == ()
    assert {w.key for w in result.warnings} == {"notes", "flags"}
    assert world.rows("holds") == []


# -- expiry, freshness, comparisons --------------------------------------


def test_expired_contract_is_revived_by_renew_only(world: Any) -> None:
    world.write("cust", {"version": 42})
    contract = _register(world)
    world.clock.advance(WEEK)
    alice = world.as_("alice")
    assert alice.validate(contract.contract_id, 1).status is ContractStatus.EXPIRED
    proof = world.evidence("ev", world.revision("cust"))
    assert alice.revalidate(contract.contract_id, 1, [proof]).status is ContractStatus.EXPIRED
    assert _validate(world, contract.contract_id).status is ContractStatus.EXPIRED
    renewed = alice.renew(contract.contract_id, 1, world.clock.now() + 60)
    assert renewed.status is ContractStatus.VALID
    assert _validate(world, contract.contract_id).status is ContractStatus.VALID


@pytest.mark.parametrize("block", ["hold", "stale_source"])
def test_renew_refuses_with_a_hold_or_a_stale_source(world: Any, block: str) -> None:
    if block == "hold":
        contract, _ = _stale(world)
        world.write("cust", {"version": 42})  # content back; only the hold blocks
    else:
        world.write("cust", {"version": 42})
        contract = _register(world)
        world.write("cust", {"version": 43})
    revision = _current(world, contract.contract_id)
    result = world.as_("alice").renew(contract.contract_id, revision, world.clock.now() + 2 * WEEK)
    assert result.status is not ContractStatus.VALID
    api = world.as_("alice")
    assert api.contracts.get(contract.contract_id, api.scope).expires_at == contract.expires_at


def test_freshness_limit_uses_the_injected_clock(world: Any) -> None:
    world.write("cust", {"version": 42})
    contract = _register(world, Assumption("schema", "cust", max_age_seconds=600))
    world.clock.advance(590)
    assert _validate(world, contract.contract_id).status is ContractStatus.VALID
    world.clock.advance(20)
    result = _validate(world, contract.contract_id)
    assert result.status is ContractStatus.STALE
    assert "freshness_exceeded" in _codes(result)


TYPED = [1, True, 1.0, "1"]


@pytest.mark.parametrize("expected", TYPED, ids=repr)
@pytest.mark.parametrize("stored", TYPED, ids=repr)
def test_equality_is_typed(world: Any, stored: object, expected: Any) -> None:
    world.write("cust", {"v": stored})
    item = Assumption("v", "cust", Comparison.equals("v", expected))
    if type(stored) is type(expected):
        contract = _register(world, item)
        assert _validate(world, contract.contract_id).status is ContractStatus.VALID
    else:
        with pytest.raises(AssumptionFailed):
            _register(world, item)


@pytest.mark.parametrize("value", [True, "1", math.nan, math.inf, -math.inf, None], ids=repr)
def test_minimum_rejects_ambiguous_values_at_construction(value: Any) -> None:
    with pytest.raises(InvalidInput):
        Comparison.minimum("v", value)


@pytest.mark.parametrize(
    "content",
    [
        "version forty-two",
        '{"other": 42}',
        '{"v": {"version": 42}}',
        '{"version": NaN}',
        '{"version": true}',
        '{"version": "42"}',
        "[42]",
    ],
)
def test_unreadable_or_mistyped_content_is_never_valid(world: Any, content: str) -> None:
    item = Assumption("v", "cust", Comparison.minimum("version", 1))
    world.write("cust", {"version": 42})
    contract = _register(world, item)
    world.write("cust", content)
    assert _validate(world, contract.contract_id).status is not ContractStatus.VALID
    with pytest.raises(AssumptionFailed):
        _register(world, item)


def test_validate_authorizes_nothing_and_leaves_the_store_alone(
    world: Any, tmp_path: Path
) -> None:
    world.write("cust", {"version": 42})
    contract = _register(world)
    before = _store_dump(tmp_path)
    fine = world.as_("alice").validate(contract.contract_id, 1)
    assert _store_dump(tmp_path) == before
    world.write("cust", {"version": 43})
    before = _store_dump(tmp_path)
    drifted = world.as_("alice").validate(contract.contract_id, 1)
    assert _store_dump(tmp_path) == before
    for result in (fine, drifted):
        assert result.authorizes_write is False
        assert result.to_dict()["authorizes_write"] is False


def test_drift_seen_by_validate_survives_a_change_back(world: Any) -> None:
    world.write("cust", {"version": 42})
    contract = _register(world)
    original = world.revision("cust")
    world.write("cust", {"version": 43})
    assert world.as_("alice").validate(contract.contract_id, 1).status is ContractStatus.STALE
    world.write("cust", {"version": 42})
    assert world.revision("cust") == original
    result = _validate(world, contract.contract_id)
    assert result.status is ContractStatus.STALE
    assert _codes(result) == ["active_hold"]


# -- revalidation evidence -----------------------------------------------


@pytest.mark.parametrize("case", ["none", "no_refs", "old_revision", "inferred", "superseded"])
def test_revalidate_rejects_evidence_that_does_not_justify_it(world: Any, case: str) -> None:
    world.write("cust", {"version": 42})
    contract = _register(world)
    old = world.revision("cust")
    world.write("cust", {"version": 43})
    new = world.revision("cust")
    world.as_("alice").ingest("c43", "cust", old, new)
    ids: list[str] = []
    if case == "no_refs":
        ids = [world.evidence("ev")]
    elif case == "old_revision":
        ids = [world.evidence("ev", old)]
    elif case == "inferred":
        ids = [world.evidence("ev", new, src="agent_inferred")]
    elif case == "superseded":
        ids = [world.evidence("ev", new)]
        world.replace("ev", "ev2", "retracted observation")
    revision = _current(world, contract.contract_id)
    with pytest.raises((EvidenceRejected, EvidenceUnavailable)):
        world.as_("alice").revalidate(contract.contract_id, revision, ids)
    assert _validate(world, contract.contract_id).status is ContractStatus.STALE
    assert len(world.rows("holds", "status='open'")) == 1


@pytest.mark.parametrize("src", ["tool_result", "user_verified"])
def test_revalidate_with_current_evidence_clears_the_hold(world: Any, src: str) -> None:
    contract, new = _stale(world)
    proof = world.evidence("ev", new, src=src)
    revision = _current(world, contract.contract_id)
    result = world.as_("alice").revalidate(contract.contract_id, revision, [proof])
    assert result.status is ContractStatus.VALID
    after = world.as_("alice").validate(contract.contract_id, result.contract_revision)
    assert after.status is ContractStatus.VALID
    assert after.observed_revisions == {"schema": new}
    assert world.rows("holds", "status='open'") == []


# -- access --------------------------------------------------------------


def test_revoked_principal_gets_unknown_and_cannot_register(world: Any) -> None:
    world.write("cust", {"version": 42})
    contract = _register(world)
    api = world.as_("alice")
    world.directory.revoke("team", "alice")
    result = api.validate(contract.contract_id, 1)
    assert result.status is ContractStatus.UNKNOWN
    assert result.observed_revisions == {}
    with pytest.raises(AccessDenied):
        api.register("t", [Assumption("schema", "cust")], world.clock.now() + 60)


def test_changed_access_filter_is_applied_at_validate_time(world: Any) -> None:
    world.write("cust", {"version": 42}, base_trust=0.8)
    world.grant("alice", access_filter=AccessFilter(min_trust=0.5))
    contract = _register(world)
    api = world.as_("alice")
    assert api.validate(contract.contract_id, 1).status is ContractStatus.VALID
    world.grant("alice", access_filter=AccessFilter(min_trust=0.9))
    assert api.validate(contract.contract_id, 1).status is ContractStatus.UNKNOWN
    world.grant("alice", access_filter=AccessFilter(min_trust=0.5))
    assert api.validate(contract.contract_id, 1).status is ContractStatus.VALID


# -- register versus update ----------------------------------------------


@pytest.mark.parametrize("how", ["in_place", "supersede"])
def test_change_ingested_during_register_is_not_missed(
    world: Any, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    world.write("cust", {"version": 42})
    old = world.revision("cust")
    original = ContractRegistry._capture
    done: list[bool] = []

    def then_change(self: ContractRegistry, *args: Any) -> Any:
        captured = original(self, *args)
        if not done:
            done.append(True)
            if how == "in_place":
                world.write("cust", {"version": 43})
            else:
                world.replace("cust", "cust_v43", {"version": 43})
            world.as_("bob").ingest("c43", "cust", old, world.revision("cust"))
        return captured

    monkeypatch.setattr(ContractRegistry, "_capture", then_change)
    contract = _register(world)
    bound = contract.assumptions[0].expected_revision
    held = world.rows("holds", "status='open' AND contract_id=?", contract.contract_id)
    assert bound == world.revision("cust") or held
    if bound != world.revision("cust"):
        assert _validate(world, contract.contract_id).status is not ContractStatus.VALID


def test_pinned_revision_that_changes_during_register_is_refused_or_held(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.write("cust", {"version": 42})
    old = world.revision("cust")
    original = ContractRegistry._capture
    done: list[bool] = []

    def then_change(self: ContractRegistry, *args: Any) -> Any:
        captured = original(self, *args)
        if not done:
            done.append(True)
            world.write("cust", {"version": 43})
            world.as_("bob").ingest("c43", "cust", old, world.revision("cust"))
        return captured

    monkeypatch.setattr(ContractRegistry, "_capture", then_change)
    try:
        contract = _register(world, Assumption("schema", "cust", expected_revision=old))
    except RevisionConflict:
        assert world.rows("contracts") == []
        return
    assert world.rows("holds", "status='open' AND contract_id=?", contract.contract_id)
    assert _validate(world, contract.contract_id).status is ContractStatus.STALE


def test_concurrent_registrars_and_updater_leave_no_contract_behind(world: Any) -> None:
    world.write("cust", {"version": 0})
    registered: list[str] = []
    stop = threading.Event()

    def registrar() -> None:
        while not stop.is_set() and len(registered) < 60:
            try:
                registered.append(_register(world).contract_id)
            except RevisionConflict:
                pass

    def updater() -> None:
        head = "cust"
        try:
            for number in range(1, 16):
                old = world.revision(head)
                new = world.replace(head, f"cust_{number}", {"version": number})
                world.as_("bob").ingest(f"chg{number}", head, old, world.revision(new))
                head = new
        finally:
            stop.set()

    with ThreadPoolExecutor(4) as pool:
        futures = [pool.submit(registrar) for _ in range(3)] + [pool.submit(updater)]
        for future in futures:
            future.result(timeout=120)
    world.as_("alice").poll(limit=1000)

    latest = world.revision("cust")
    assert registered
    for contract_id in registered:
        api = world.as_("alice")
        contract = api.contracts.get(contract_id, api.scope)
        if contract.assumptions[0].expected_revision == latest:
            continue
        assert world.rows("holds", "status='open' AND contract_id=?", contract_id), contract_id
        assert api.validate(contract_id, contract.revision).status is not ContractStatus.VALID


def test_one_change_seen_by_poll_and_validate_opens_one_hold(world: Any) -> None:
    """The impact may be filed under an older id of the source than the contract names."""
    world.write("v1", "one")
    alice = world.as_("alice")
    alice.register("first", [Assumption("a", "v1")], world.clock.now() + 60)
    world.replace("v1", "v2", "two")
    contract = alice.register("second", [Assumption("a", "v2")], world.clock.now() + 60)
    world.replace("v2", "v3", "three")
    alice.poll()
    assert alice.validate(contract.contract_id, 2).contract_revision == 2
    assert len(alice.open_holds(contract.contract_id)) == 1


def test_revalidation_watches_what_the_new_version_was_derived_from(world: Any) -> None:
    world.write("src", "one")
    alice = world.as_("alice")
    contract = alice.register("task", [Assumption("a", "src")], world.clock.now() + 3600)
    world.write("q", "a new upstream")
    world.replace("src", "src2", "two")
    world.edge("src2", "q")
    alice.poll()
    world.evidence("ev", world.revision("src"))
    good = alice.revalidate(contract.contract_id, 2, ["ev"])
    assert good.valid
    world.write("q", "the upstream, rewritten")
    alice.poll()
    assert alice.validate(contract.contract_id, good.contract_revision).status is ContractStatus.STALE


# -- after a restore -----------------------------------------------------------


def test_revalidate_and_renew_wait_until_a_recovery_is_closed(world: Any, tmp_path: Path) -> None:
    """The holds that the evidence would have to answer may be among the rows the copy lacks."""
    contract, new = _stale(world)
    proof = world.evidence("proof", new)
    world.state = Sidecar.restore(world.state.backup(tmp_path / "b.db"), tmp_path / "r.db", clock=world.clock)
    revision, before = _current(world, contract.contract_id), world.state.path.read_bytes()
    for attempt in (partial(world.as_("alice").revalidate, contract.contract_id, revision, [proof]),
                    partial(world.as_("alice").renew, contract.contract_id, revision, world.clock.now() + 2 * WEEK)):
        found = attempt()
        assert found.status is not ContractStatus.VALID
    found = world.as_("alice").revalidate(contract.contract_id, revision, [proof])
    assert (found.status, _codes(found)) == (ContractStatus.UNKNOWN, ["recovery_pending"])
    assert world.state.path.read_bytes() == before
    assert [h["status"] for h in world.rows("holds")] == ["open"]


def test_a_recovery_that_is_closed_during_revalidate_needs_new_evidence(world: Any, monkeypatch: Any) -> None:
    contract, new = _stale(world)
    proof = world.evidence("proof", new)
    alice = world.as_("alice")
    real = alice.contracts.evidence

    def evidence(*args: Any, **kwargs: Any) -> Any:
        cited = real(*args, **kwargs)
        with world.state.transaction() as connection:
            for action in ("recovery_pending", "recovery_closed"):
                world.state.audit(connection, sidecar_scope("rita"), action, *RECOVERY)
        return cited

    monkeypatch.setattr(alice.contracts, "evidence", evidence)
    with pytest.raises(RevisionConflict):
        alice.revalidate(contract.contract_id, _current(world, contract.contract_id), [proof])
    assert [h["status"] for h in world.rows("holds")] == ["open"]


def test_hold_active_holds_what_was_resolved_before_once_per_change(world: Any) -> None:
    contract, new = _stale(world)
    proof = world.evidence("proof", new)
    world.write("extra", "optional")
    optional = _register(world, Assumption("nice", "extra", required=False))
    twice = _register(world, Assumption("a", "cust"), Assumption("b", "extra"), who="bob")
    rita = world.as_("rita")
    with pytest.raises(AccessDenied):
        world.as_("alice").contracts.hold_active("again", world.as_("alice").scope)

    rita.contracts.hold_active("first", rita.scope)
    opened = {(h["contract_id"], h["source_id"], h["change_id"]) for h in world.rows("holds", "status='open'")}
    assert opened == {(contract.contract_id, "cust", "c43"), (twice.contract_id, "cust", "first"),
                      (twice.contract_id, "extra", "first")}, "one that is open already is enough"
    assert _validate(world, optional.contract_id).valid

    assert world.as_("alice").revalidate(contract.contract_id, _current(world, contract.contract_id), [proof]).valid
    for change in ("second", "second"):
        rita.contracts.hold_active(change, rita.scope)
        assert len(world.rows("holds", "status='open'")) == 3, "the same revision is held again, but only once"
    assert world.as_("alice").revalidate(contract.contract_id, _current(world, contract.contract_id), [proof]).valid
    rita.contracts.hold_active("second", rita.scope)
    assert _validate(world, contract.contract_id).valid, "a repeated run does not take back what was cleared"
