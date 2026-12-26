"""Feature 07: targeted warnings."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from uuid import uuid4

import pytest

from ncp.consistency import Assumption, ContractStatus
from ncp.consistency.errors import (
    AccessDenied, EvidenceUnavailable, NotFound, TransportDisabled,
)
from ncp.consistency.notify import DeliveryPolicy, DisabledTransport, WhisperTransport
from ncp.context_policy import AccessFilter

TEAM = "team"
PIPE = "pipe"
WEEK = 7 * 86400.0


class Recorder:
    """Counts sends; optionally delivers for real, stalls or fails."""

    def __init__(
        self, inner: Any = None, *, error: BaseException | None = None, delay: float = 0.0
    ) -> None:
        self.inner = inner
        self.error = error
        self.delay = delay
        self.sent: list[Any] = []

    def send(self, whisper: Any) -> None:
        self.sent.append(whisper)
        if self.delay:
            time.sleep(self.delay)
        if self.inner is not None:
            self.inner.send(whisper)
        if self.error is not None:
            raise self.error


class Crash(BaseException):
    """The process dying: not something ``except Exception`` can handle."""


def _contract(world: Any, owner: str, source: str, key: str = "k") -> str:
    api = world.as_(owner)
    return api.register("task", [Assumption(key, source)], world.clock.now() + WEEK).contract_id


def _subscribe(world: Any, name: str, source: str, role: str = "deployer", ttl: float = WEEK) -> str:
    api = world.as_(name)
    return api.subscribe(
        role=role, expires_at=world.clock.now() + ttl, source_id=source
    ).subscription_id


def _change(world: Any, source: str = "s", change_id: str = "c1", content: str = "") -> tuple[str, str]:
    old = world.revision(source)
    world.write(source, content or f"{source} changed by {change_id}")
    new = world.revision(source)
    world.as_("rita").ingest(change_id, source, old, new)
    return old, new


def _warned(world: Any, name: str) -> list[dict[str, Any]]:
    return world.as_(name).warnings()


def _queued(world: Any, name: str) -> list[Any]:
    return world.store.peek_whispers(
        agent_id=name, pipeline_id=PIPE, max_items=100, min_confidence=0.0
    )


def _status(world: Any, owner: str, contract_id: str) -> ContractStatus:
    api = world.as_(owner)
    revision = api.contracts.get(contract_id, api.scope).revision
    return api.validate(contract_id, revision).status


def _sources(world: Any, *ids: str) -> None:
    for chunk_id in ids:
        world.write(chunk_id, f"content of {chunk_id}")


def _one_warning(world: Any) -> str:
    """alice holds a contract on s, s changes. Returns the contract id."""
    _sources(world, "s")
    contract_id = _contract(world, "alice", "s")
    _change(world)
    assert [w["status"] for w in _warned(world, "alice")] == ["pending"]
    return contract_id


# -- who is told ---------------------------------------------------------


def test_only_interested_principals_are_warned(world: Any) -> None:
    world.grant("carol")
    world.grant("dave")
    world.write("s42", {"schema_version": 42})
    _sources(world, "unrelated")
    _contract(world, "alice", "s42")
    _contract(world, "carol", "unrelated")
    _subscribe(world, "bob", "s42", role="deployment_owner")
    old = world.revision("s42")
    world.replace("s42", "s43", {"schema_version": 43})
    world.as_("rita").ingest("c1", "s42", old, world.revision("s43"))

    report = world.as_("rita").deliver_due()
    assert len(report.sent) == 2
    assert len(_queued(world, "alice")) == 1
    assert len(_queued(world, "bob")) == 1
    for name in ("carol", "dave", "rita"):
        assert _queued(world, name) == []
        assert _warned(world, name) == []

    log = world.as_("rita").decision_log("c1")
    told = {d["recipient"]: d["reason"] for d in log if d["notify"]}
    assert told == {"alice": "active_contract", "bob": "subscription:deployment_owner"}
    assert all(set(d) >= {"recipient", "notify", "reason"} and d["reason"] for d in log)
    for name in ("alice", "bob", "carol", "dave"):
        with pytest.raises(AccessDenied):
            world.as_(name).decision_log("c1")


# -- delivery ------------------------------------------------------------


def test_crash_after_send_redelivers_the_same_id_once(world: Any) -> None:
    _one_warning(world)
    real = WhisperTransport(world.as_("rita").sources)
    dying = Recorder(real, error=Crash())
    with pytest.raises(Crash):
        world.as_("rita", transport=dying).deliver_due()

    again = Recorder(real)
    assert world.as_("rita", transport=again).deliver_due().sent == ()
    assert again.sent == []  # the claim has not lapsed yet
    world.clock.advance(DeliveryPolicy().claim_seconds + 1)
    report = world.as_("rita", transport=again).deliver_due()

    first_id = dying.sent[0].whisper_id
    assert report.sent == (first_id,)
    assert [w.whisper_id for w in again.sent] == [first_id]
    stored = _queued(world, "alice")
    assert [w.whisper_id for w in stored] == [first_id]
    assert world.as_("alice").receive(stored[0]) is True
    assert world.as_("alice").receive(stored[0]) is False


def _revoke(world: Any) -> None:
    world.directory.revoke(TEAM, "alice")


def _leave_pipeline(world: Any) -> None:
    world.grant("alice", pipelines=("elsewhere",))


def _hide(world: Any) -> None:
    world.grant("alice", access_filter=AccessFilter(min_trust=0.9))


@pytest.mark.parametrize("withdraw", [_revoke, _leave_pipeline, _hide])
def test_access_withdrawn_before_sending_suppresses(world: Any, withdraw: Callable[[Any], None]) -> None:
    contract_id = _one_warning(world)
    withdraw(world)
    transport = Recorder()
    report = world.as_("rita", transport=transport).deliver_due()
    assert len(report.suppressed) == 1
    assert report.sent == ()
    assert transport.sent == []
    assert _queued(world, "alice") == []
    assert [h["contract_id"] for h in world.rows("holds", "status='open'")] == [contract_id]
    assert [r["status"] for r in world.rows("outbox")] == ["suppressed"]


def test_expired_warning_leaves_the_hold_and_stays_listed(world: Any) -> None:
    contract_id = _one_warning(world)
    world.clock.advance(DeliveryPolicy().ttl_seconds + 1)
    transport = Recorder()
    report = world.as_("rita", transport=transport).deliver_due()
    assert len(report.expired) == 1
    assert transport.sent == []
    assert [w["status"] for w in _warned(world, "alice")] == ["expired"]
    assert len(world.rows("holds", "status='open'")) == 1
    assert _status(world, "alice", contract_id) is ContractStatus.STALE


def test_disabled_transport_defers_without_using_attempts(world: Any) -> None:
    contract_id = _one_warning(world)
    policy = DeliveryPolicy(max_attempts=2)
    off = world.as_("rita", transport=DisabledTransport(), delivery=policy)
    for _ in range(4):
        report = off.deliver_due()
        assert len(report.deferred) == 1
        assert report.sent == report.failed == ()
        [warning] = _warned(world, "alice")
        assert (warning["status"], warning["reason"], warning["attempts"]) == (
            "deferred", "transport_disabled", 0,
        )
        world.clock.advance(policy.max_backoff_seconds + 1)
    assert _queued(world, "alice") == []
    assert _status(world, "alice", contract_id) is ContractStatus.STALE

    assert len(world.as_("rita", delivery=policy).deliver_due().sent) == 1
    assert len(_queued(world, "alice")) == 1
    assert len(world.rows("holds", "status='open'")) == 1


def test_transport_disabled_is_what_the_disabled_transport_raises() -> None:
    with pytest.raises(TransportDisabled):
        DisabledTransport().send(None)  # type: ignore[arg-type]


def test_budget_defers_until_the_window_moves_and_is_per_recipient(world: Any) -> None:
    _sources(world, "s", "t", "u")
    _contract(world, "alice", "s")
    _contract(world, "alice", "t")
    _contract(world, "bob", "u")
    for source in ("s", "t", "u"):
        _change(world, source, f"c-{source}")
    policy = DeliveryPolicy(budget=1, budget_window_seconds=100.0)
    transport = Recorder()
    api = world.as_("rita", transport=transport, delivery=policy)

    report = api.deliver_due()
    assert sorted(w.target for w in transport.sent) == ["alice", "bob"]
    assert len(report.deferred) == 1
    held_back = report.deferred[0]
    assert sorted(w["status"] for w in _warned(world, "alice")) == ["deferred", "sent"]
    assert [w["status"] for w in _warned(world, "bob")] == ["sent"]

    world.clock.advance(50)
    assert api.deliver_due().sent == ()
    world.clock.advance(51)
    assert api.deliver_due().sent == (held_back,)
    assert sorted(w["status"] for w in _warned(world, "alice")) == ["sent", "sent"]


def test_failures_back_off_exponentially_then_fail(world: Any) -> None:
    contract_id = _one_warning(world)
    policy = DeliveryPolicy(max_attempts=4, backoff_seconds=10.0, max_backoff_seconds=25.0)
    transport = Recorder(error=RuntimeError("down"))
    api = world.as_("rita", transport=transport, delivery=policy)

    assert len(api.deliver_due().retried) == 1
    for attempt, delay in enumerate((10.0, 20.0, 25.0), start=2):
        world.clock.advance(delay - 1)
        early = api.deliver_due()
        assert early.retried == early.failed == ()
        assert len(transport.sent) == attempt - 1
        world.clock.advance(1.5)
        report = api.deliver_due()
        assert len(transport.sent) == attempt
        assert len(report.failed if attempt == 4 else report.retried) == 1
    world.clock.advance(1000)
    api.deliver_due()
    assert len(transport.sent) == 4
    assert len({w.whisper_id for w in transport.sent}) == 1
    [warning] = _warned(world, "alice")
    assert (warning["status"], warning["attempts"]) == ("failed", 4)
    assert _status(world, "alice", contract_id) is ContractStatus.STALE


def test_limit_is_honoured(world: Any) -> None:
    names = [f"s{i}" for i in range(5)]
    _sources(world, *names)
    for name in names:
        _contract(world, "alice", name)
        _change(world, name, f"c-{name}")
    transport = Recorder()
    api = world.as_("rita", transport=transport)
    assert [len(api.deliver_due(limit=2).sent) for _ in range(4)] == [2, 2, 1, 0]
    assert len({w.whisper_id for w in transport.sent}) == 5


def test_concurrent_senders_never_send_one_warning_twice(world: Any) -> None:
    names = [f"s{i}" for i in range(8)]
    _sources(world, *names)
    for name in names:
        _contract(world, "alice", name)
        _change(world, name, f"c-{name}")
    transport = Recorder(delay=0.01)
    workers = 4
    barrier = threading.Barrier(workers)

    def run() -> Any:
        api = world.as_("rita", transport=transport)
        barrier.wait()
        return api.deliver_due()

    with ThreadPoolExecutor(workers) as pool:
        reports = [f.result(timeout=60) for f in [pool.submit(run) for _ in range(workers)]]
    sent = [w.whisper_id for w in transport.sent]
    assert len(sent) == len(set(sent)) == 8
    assert sorted(i for r in reports for i in r.sent) == sorted(sent)


def test_whisper_carries_no_source_content_or_other_names(world: Any) -> None:
    first, second = "principal-zq1", "principal-zq2"
    world.grant(first)
    world.grant(second)
    source = "source-zq3"
    world.write(source, "content-zq4")
    api = world.as_(first)
    contract_id = api.register(
        "task-zq5", [Assumption("key-zq6", source)], world.clock.now() + WEEK
    ).contract_id
    _subscribe(world, second, source, role="role-zq7")
    old, new = _change(world, source, "change-zq8", content="content-zq9")
    transport = Recorder(WhisperTransport(world.as_("rita").sources))
    assert len(world.as_("rita", transport=transport).deliver_due().sent) == 2

    for name, other in ((first, second), (second, first)):
        [stored] = _queued(world, name)
        [emitted] = [w for w in transport.sent if w.target == name]
        for whisper in (emitted, stored):
            text = whisper.model_dump_json()
            for secret in (
                source, "content-zq4", "content-zq9", contract_id, "task-zq5", "key-zq6", "role-zq7",
                old, new, old.rpartition("@")[2], new.rpartition("@")[2], "active_contract",
                "subscription:", other,
            ):
                assert secret not in text, secret


# -- duplicates ----------------------------------------------------------


@pytest.mark.parametrize("first", ["event", "poll"])
def test_one_warning_per_revision_however_it_is_noticed(world: Any, first: str) -> None:
    _sources(world, "s")
    _contract(world, "alice", "s")
    _subscribe(world, "bob", "s")
    old = world.revision("s")
    world.write("s", "second version")
    new = world.revision("s")
    api = world.as_("rita")
    if first == "event":
        api.ingest("c1", "s", old, new)
        api.poll()
    else:
        results, _ = api.poll()
        assert len(results) == 1
        api.ingest("c1", "s", old, new)

    def count() -> dict[str, int]:
        return {name: len(_warned(world, name)) for name in ("alice", "bob")}

    assert count() == {"alice": 1, "bob": 1}
    api.ingest("c1", "s", old, new)  # replayed change_id
    api.ingest("c1-from-another-feed", "s", old, new)
    assert count() == {"alice": 1, "bob": 1}

    world.write("s", "third version")
    api.ingest("c2", "s", new, world.revision("s"))
    assert count() == {"alice": 2, "bob": 2}
    api.ingest("c2", "s", new, world.revision("s"))
    assert count() == {"alice": 2, "bob": 2}


# -- subscriptions -------------------------------------------------------


@pytest.mark.parametrize("how", ["expired", "cancelled"])
def test_dead_subscriptions_are_not_used(world: Any, how: str) -> None:
    _sources(world, "s")
    subscription = _subscribe(world, "bob", "s", ttl=100)
    if how == "expired":
        world.clock.advance(101)
    else:
        world.as_("bob").cancel_subscription(subscription)
    _change(world)
    assert _warned(world, "bob") == []
    assert world.rows("outbox") == []


def test_another_principals_subscription_cannot_be_cancelled(world: Any) -> None:
    _sources(world, "s")
    subscription = _subscribe(world, "bob", "s")
    for name in ("alice", "rita"):
        with pytest.raises(NotFound):
            world.as_(name).cancel_subscription(subscription)
    _change(world)
    assert len(_warned(world, "bob")) == 1


def test_subscribing_to_a_hidden_source_is_refused(world: Any) -> None:
    world.write("secret", "restricted", base_trust=0.2)
    world.write("foreign", "other pipeline", pipeline_id="other")
    world.grant("bob", access_filter=AccessFilter(min_trust=0.5))
    for source in ("secret", "foreign", "missing"):
        with pytest.raises(EvidenceUnavailable):
            _subscribe(world, "bob", source)
    assert world.rows("subscriptions") == []


class Graph:
    """``OntologyPaths`` over labelled edges; follows only the relation types asked for."""

    def __init__(self, *edges: tuple[str, str, str]) -> None:
        self.edges = edges

    def connects(
        self, scope: Any, grant: Any, start: str, targets: frozenset[str],
        relation_types: tuple[str, ...], max_hops: int,
    ) -> bool:
        frontier = {start}
        for _ in range(max_hops):
            frontier = {
                dst for src, relation, dst in self.edges
                if src in frontier and relation in relation_types
            }
            if frontier & targets:
                return True
        return False


class Broken:
    def connects(self, *args: Any) -> bool:
        raise RuntimeError("ontology down")


def _ontology_subscribe(world: Any, ontology: Any, name: str, entity: str, relation: str,
                        max_hops: int = 1) -> None:
    world.grant(name)
    world.as_(name, ontology=ontology).subscribe(
        role="owner", expires_at=world.clock.now() + WEEK, entity_id=entity,
        relation_types=[relation], max_hops=max_hops,
    )


def test_ontology_subscriptions_follow_only_the_named_relations(world: Any) -> None:
    described, service, middle, far = (str(uuid4()) for _ in range(4))
    graph = Graph(
        (service, "depends_on", described),
        (far, "depends_on", middle),
        (middle, "depends_on", described),
    )
    _sources(world, "s")
    world.as_("alice").describe_source("s", described)
    _ontology_subscribe(world, graph, "match", service, "depends_on")
    _ontology_subscribe(world, graph, "wrong-relation", service, "mentions")
    _ontology_subscribe(world, graph, "two-hops", far, "depends_on", max_hops=2)
    _ontology_subscribe(world, graph, "too-far", far, "depends_on", max_hops=1)
    old = world.revision("s")
    world.write("s", "changed")
    world.as_("rita", ontology=graph).ingest("c1", "s", old, world.revision("s"))

    assert {r["recipient"] for r in world.rows("outbox")} == {"match", "two-hops"}
    log = {d["recipient"]: d for d in world.as_("rita").decision_log("c1")}
    assert log["match"]["reason"] == "ontology_path:owner"
    for name in ("wrong-relation", "too-far"):
        assert (log[name]["notify"], log[name]["reason"]) == (False, "no_matching_path")


def test_broken_ontology_blocks_neither_holds_nor_other_recipients(world: Any) -> None:
    described, service = str(uuid4()), str(uuid4())
    _sources(world, "s")
    world.as_("alice").describe_source("s", described)
    contract_id = _contract(world, "alice", "s")
    _subscribe(world, "bob", "s")
    _ontology_subscribe(world, Broken(), "carol", service, "depends_on")
    old = world.revision("s")
    world.write("s", "changed")
    world.as_("rita", ontology=Broken()).ingest("c1", "s", old, world.revision("s"))

    assert [h["contract_id"] for h in world.rows("holds", "status='open'")] == [contract_id]
    assert {r["recipient"] for r in world.rows("outbox")} == {"alice", "bob"}
    log = {d["recipient"]: d for d in world.as_("rita").decision_log("c1")}
    assert (log["carol"]["notify"], log["carol"]["reason"]) == (False, "ontology_unavailable")


# -- atomicity -----------------------------------------------------------


def test_hold_and_warnings_commit_together(world: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    _sources(world, "s")
    contract_id = _contract(world, "alice", "s")
    old = world.revision("s")
    world.write("s", "changed")
    new = world.revision("s")
    api = world.as_("rita")
    enqueue = api.notifier.enqueue

    def queue_then_fail(*args: Any) -> None:
        enqueue(*args)  # rows are written, then the transaction must undo them
        raise RuntimeError("enqueue failed")

    monkeypatch.setattr(api.notifier, "enqueue", queue_then_fail)
    with pytest.raises(RuntimeError, match="enqueue failed"):
        api.ingest("c1", "s", old, new)
    for table in ("impacts", "holds", "outbox"):
        assert world.rows(table) == [], table
    assert [r["revision"] for r in world.rows("contracts")] == [1]

    monkeypatch.undo()
    api.ingest("c1", "s", old, new)
    assert [h["contract_id"] for h in world.rows("holds")] == [contract_id]
    assert len(world.rows("outbox")) == 1


def test_a_replacement_the_recipient_may_not_read_is_not_announced(world: Any) -> None:
    """The old version is visible, the new one is not: the warning would point at hidden knowledge."""
    world.write("cfg", {"v": 1})
    alice = world.as_("alice")
    alice.register("task", [Assumption("cfg", "cfg")], world.clock.now() + 3600)
    old = world.revision("cfg")
    world.replace("cfg", "cfg-secret", {"v": 2}, base_trust=0.5)
    world.as_("rita").ingest("c1", "cfg", old, world.as_("rita").source("cfg").revision)
    world.grant("alice", access_filter=AccessFilter(min_trust=0.7))
    report = world.as_("rita").deliver_due()
    assert len(report.suppressed) == 1 and not report.sent
    assert world.store.peek_whispers(agent_id="alice", pipeline_id=PIPE) == []
