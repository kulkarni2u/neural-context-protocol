"""A reviewer looks at a fact again: the same decision is the same fact, and a claim it settled stays settled."""

from __future__ import annotations

import json
import sqlite3
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from finding_scenarios import CLAIM_250, CLAIM_500, SHARING, SUBJECT, TOPICS, Story, claim, result
from lifecycle_helpers import REV_1, REV_2, Repository, before, live, pgvector
from ncp.cli import main
from ncp.lifecycle import records
from ncp.lifecycle.review import Review, ReviewRefused

READER = ("PAY-204", "r9")
SINCE = "2026-08-01T00:00:00Z"
PEOPLE = {"bob": 'capabilities = ["verify"]'}
ABOUT: dict[str, Any] = {"evidence": [{"kind": "file", "ref": TOPICS}], "paths": [TOPICS], "symbols": [],
                         "subject": SUBJECT, "attest": True}


@pytest.fixture(params=["sqlite", pytest.param("pgvector", marks=live)])
def repository(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Repository]:
    if request.param == "sqlite":
        yield Repository(tmp_path / "p", extra=SHARING, principals=PEOPLE)
        return
    with pgvector() as configuration:
        yield Repository(tmp_path / "p", extra=SHARING + configuration(), principals=PEOPLE)


class Settled:
    """The claim of 250 partitions, and the fact of 500 that a reviewer has put in its place."""

    def __init__(self, repository: Repository) -> None:
        self.repository, self.story, self.asked = repository, Story(repository), 0
        self.claim = self.story.found("PAY-101", "r1", claim())
        self.fact = self.publish()["item_id"]
        self.story.begin(*READER)

    def publish(self, statement: str = CLAIM_500, *, by: str = "rita", **changes: Any) -> dict[str, Any]:
        return self.review(by).publish(statement, **{**ABOUT, "revision": REV_1, "effective_at": SINCE, **changes})

    def again(self, *, by: str = "rita", **changes: Any) -> dict[str, Any]:
        return self.review(by).revalidate(self.fact, **{"revision": REV_1, "attest": True, **changes})

    def review(self, by: str = "rita") -> Review:
        return self.repository.review(by)

    def status(self) -> dict[str, Any]:
        self.asked += 1
        return result(self.story.resolve(f"ask-{self.asked}", "", self.claim, ""))["finding"]["payload"]

    def states(self) -> dict[str, str]:
        return {fact["item_id"]: fact["state"] for fact in self.review().facts()}

    def links(self) -> dict[str, str | None]:
        with self.repository.ledger.reading() as connection:
            return {fact.item_id: fact.replaced_by for fact in records.facts(connection)}

    def holds(self, fact: str | None = None) -> None:
        """One live fact, which is delivered; the claim is still overruled and not offered; nothing replaces itself."""
        fact = fact or self.fact
        assert [item for item, state in self.states().items() if state == "live"] == [fact]
        assert all(item != by for item, by in self.links().items())
        seen = self.status()
        assert (seen["status"], seen["superseded_by"]) == ("superseded", fact)
        self.asked += 1
        handle = self.repository.start(f"PAY-9{self.asked}", principal="harness-b")["task_handle"]
        receipt = self.repository.ok("before_model_call", before(
            handle, text="How many partitions does the events topic have?", paths=[TOPICS]), principal="harness-b")
        assert [item["item_id"] for item in receipt["items"]] == [fact]
        assert "500 partitions" in receipt["context"] and self.claim not in receipt.get("finding_ids", [])

    def raw(self, sql: str, *values: Any) -> None:
        connection = sqlite3.connect(self.repository.ledger.path)
        with connection:
            connection.execute(sql, values)
        connection.close()


@pytest.fixture
def settled(repository: Repository) -> Settled:
    return Settled(repository)


# -- the same decision ----------------------------------------------------


@pytest.mark.parametrize("how", ["revalidate", "republish"])
def test_the_same_decision_keeps_the_fact(settled: Settled, how: str) -> None:
    settled.holds()
    with settled.repository.ledger.reading() as connection:
        was = connection.execute("SELECT * FROM items WHERE item_id=?", (settled.fact,)).fetchone()
        since = connection.execute("SELECT * FROM finding_details WHERE item_id=?", (settled.fact,)).fetchone()
    told = settled.again() if how == "revalidate" else settled.publish(supersedes=settled.fact)
    assert (told["item_id"], told["decision"], told["supersedes"]) == (settled.fact, "confirmed", None)
    with settled.repository.ledger.reading() as connection:
        assert tuple(connection.execute("SELECT * FROM items WHERE item_id=?", (settled.fact,)).fetchone()) == tuple(was)
        assert tuple(connection.execute(
            "SELECT * FROM finding_details WHERE item_id=?", (settled.fact,)).fetchone()) == tuple(since)
    settled.holds()


def test_it_keeps_its_time_limit(repository: Repository) -> None:
    fact = repository.publish(valid_days=3)
    told = repository.review().revalidate(fact, revision=REV_1, attest=True)
    with repository.ledger.reading() as connection:
        kept = records.item(connection, fact)
    assert told["item_id"] == fact and kept is not None and kept.valid_until is not None
    assert 2.9 < (kept.valid_until - time.time()) / 86400 < 3


def test_each_review_is_recorded_and_outlives_a_restart(settled: Settled) -> None:
    settled.again()
    settled.again()
    settled.repository.restart()
    log = settled.review().log(settled.fact)
    assert [(entry["decision"], entry["reviewer"]) for entry in log] == [
        ("published", "rita"), ("confirmed", "rita"), ("confirmed", "rita")]
    assert len({entry["event_id"] for entry in log}) == 3
    settled.holds()


def test_a_finding_that_is_published_as_a_fact_already_there_leaves_the_queue(settled: Settled) -> None:
    other = settled.story.found("PAY-102", "r2", claim("Plan for 500 partitions of the events topic."))
    [waiting] = [c["candidate_id"] for c in settled.review().waiting() if c["item_id"] == other]
    told = settled.publish(candidate_id=waiting, supersedes=settled.fact)
    assert (told["item_id"], told["decision"]) == (settled.fact, "confirmed")
    assert other not in [c["item_id"] for c in settled.review().waiting()]
    settled.holds()


# -- one request, sent again ----------------------------------------------


@pytest.mark.parametrize("revision", [REV_1, REV_2])
def test_a_request_that_is_sent_again_is_one_review(settled: Settled, revision: str) -> None:
    one = settled.again(revision=revision, request_id="q-1")
    settled.repository.restart()
    assert settled.again(revision=revision, request_id="q-1") == one
    assert len([e for e in settled.review().log() if e["request_id"] == "q-1"]) == 1
    with pytest.raises(ReviewRefused, match="request_id"):
        settled.again(revision=revision, request_id="q-1", statement="The events topic has 600 partitions.")


def test_publishing_again_under_the_same_request_does_not_need_the_candidate(settled: Settled) -> None:
    other = settled.story.found("PAY-102", "r2", claim("Topics are made on demand.", subject="events.creation"))
    [waiting] = [c["candidate_id"] for c in settled.review().waiting() if c["item_id"] == other]
    given = {"statement": "Topics are made on demand.", "candidate_id": waiting, "subject": "events.creation",
             "distinct_from": [settled.fact], "request_id": "q-2"}
    assert settled.publish(**given) == settled.publish(**given)


def test_requests_that_arrive_together_are_one_review(settled: Settled) -> None:
    with ThreadPoolExecutor(6) as pool:
        told = list(pool.map(lambda _: settled.again(request_id="q-1"), range(6)))
    assert all(answer == told[0] for answer in told)
    assert [e["decision"] for e in settled.review().log(settled.fact)] == ["published", "confirmed"]
    settled.holds()


def test_reviews_that_arrive_together_leave_one_fact(settled: Settled) -> None:
    with ThreadPoolExecutor(6) as pool:
        told = list(pool.map(lambda _: settled.again(), range(6)))
    assert {answer["item_id"] for answer in told} == {settled.fact}
    assert [e["decision"] for e in settled.review().log(settled.fact)] == ["published"] + ["confirmed"] * 6
    settled.holds()


# -- something is different ------------------------------------------------


@pytest.mark.parametrize("changes", [
    {"mandatory": True}, {"symbols": ["events"]}, {"valid_days": 30}, {"effective_at": "2026-09-01T00:00:00Z"},
    {"statement": "The Events topic has 500 partitions."}, {"by": "bob"},
    {"evidence": [{"kind": "file", "ref": TOPICS}, {"kind": "file", "ref": "docs/capacity.md"}]},
    {"paths": [TOPICS, "config/more.toml"]},
], ids=lambda changes: next(iter(changes)))
def test_a_change_at_the_same_commit_is_a_version_of_its_own(settled: Settled, changes: dict[str, Any]) -> None:
    told = settled.publish(**{"supersedes": settled.fact, **changes})
    assert (told["decision"], told["supersedes"]) == ("published", settled.fact)
    assert told["item_id"] != settled.fact and settled.links()[settled.fact] == told["item_id"]
    settled.holds(told["item_id"])


def test_a_new_subject_or_relation_is_a_version_of_its_own(settled: Settled) -> None:
    other = settled.publish("Mail goes out through one queue.", subject="mail.queue", paths=["mail/send.py"],
                            evidence=[{"kind": "file", "ref": "mail/send.py"}])["item_id"]
    related = settled.publish(supersedes=settled.fact, distinct_from=[other])["item_id"]
    renamed = settled.publish(supersedes=related, subject="events.capacity")["item_id"]
    assert len({settled.fact, related, renamed}) == 3
    assert settled.states()[renamed] == "live" and settled.status()["status"] == "superseded"


def test_a_later_revision_replaces_it(settled: Settled) -> None:
    settled.repository.change(REV_1, REV_2, ["docs/unrelated.md"])
    told = settled.again(revision=REV_2)
    assert told["decision"] == "published" and settled.links()[settled.fact] == told["item_id"]
    back = settled.review().revalidate(told["item_id"], revision=REV_1, attest=True)
    assert back["item_id"] not in (settled.fact, told["item_id"])
    settled.holds(back["item_id"])


def test_a_withdrawn_fact_does_not_come_back(settled: Settled) -> None:
    settled.again(request_id="q-1")
    settled.review().revoke(settled.fact)
    for attempt in (lambda: settled.again(), lambda: settled.again(request_id="q-1"),
                    lambda: settled.publish(supersedes=settled.fact)):
        with pytest.raises(ReviewRefused):
            attempt()
    assert settled.states() == {settled.fact: "revoked"}


# -- a time limit -----------------------------------------------------------


class Crash(BaseException):
    """The process ends here."""


class Limited(Settled):
    """The same with a fact that holds for three days."""

    def __init__(self, repository: Repository, monkeypatch: pytest.MonkeyPatch) -> None:
        self.later, now = 0.0, time.time
        monkeypatch.setattr(time, "time", lambda: now() + self.later * 86400)
        super().__init__(repository)
        self.deadline = self.ends(self.fact)
        assert self.deadline is not None and 2.9 < (self.deadline - now()) / 86400 <= 3

    def publish(self, statement: str = CLAIM_500, **changes: Any) -> dict[str, Any]:
        return super().publish(statement, **({} if hasattr(self, "fact") else {"valid_days": 3}) | changes)

    def ends(self, fact: str) -> float | None:
        """The limit, which is the same in the ledger and in the store."""
        with self.repository.ledger.reading() as connection:
            known = records.item(connection, fact)
        kept = self.repository.store.get_chunk_records_by_ids([fact])[fact]["chunk"]
        assert known is not None and kept.superseded_by is None and kept.valid_to == pytest.approx(known.valid_until)
        return known.valid_until

    def gone(self) -> None:
        """No fact is delivered."""
        self.asked += 1
        handle = self.repository.start(f"PAY-8{self.asked}", principal="harness-b")["task_handle"]
        receipt = self.repository.ok("before_model_call", before(
            handle, text="How many partitions does the events topic have?", paths=[TOPICS]), principal="harness-b")
        assert receipt["items"] == [] and "500 partitions" not in receipt["context"]


@pytest.fixture
def limited(repository: Repository, monkeypatch: pytest.MonkeyPatch) -> Limited:
    return Limited(repository, monkeypatch)


@pytest.mark.parametrize("changes", [
    {"by": "bob"}, {"revision": REV_2}, {"by": "bob", "revision": REV_2},
    {"statement": "The Events topic has 500 partitions."}, {"paths": [TOPICS, "config/more.toml"]},
], ids=lambda changes: "-".join(changes))
@pytest.mark.parametrize("how", ["revalidate", "republish"])
def test_a_new_version_ends_when_the_old_one_would_have(limited: Limited, how: str, changes: dict[str, Any]) -> None:
    limited.repository.change(REV_1, REV_2, ["docs/unrelated.md"])
    limited.later = 1
    told = limited.again(**changes) if how == "revalidate" else limited.publish(
        **{"supersedes": limited.fact, **changes})
    assert told["decision"] == "published" and told["item_id"] != limited.fact
    assert limited.ends(told["item_id"]) == limited.deadline
    limited.holds(told["item_id"])
    limited.later = 3.01
    limited.gone()


def test_many_reviews_do_not_move_the_limit(limited: Limited) -> None:
    fact = limited.fact
    for day, by in enumerate(["bob", "rita", "bob", "rita"]):
        limited.later = day / 2
        fact = limited.review(by).revalidate(fact, revision=REV_1, attest=True, request_id=f"q-{day}")["item_id"]
        assert limited.ends(fact) == limited.deadline
    limited.holds(fact)


def test_a_request_that_is_sent_again_later_does_not_move_it_either(limited: Limited) -> None:
    limited.repository.change(REV_1, REV_2, ["docs/unrelated.md"])
    limited.later = 1
    asked: dict[str, Any] = {"by": "bob", "revision": REV_2, "request_id": "q-1"}
    told = limited.again(**asked)
    limited.repository.restart()
    limited.later = 2
    assert limited.again(**asked) == told and limited.ends(told["item_id"]) == limited.deadline
    limited.holds(told["item_id"])
    limited.later = 4
    assert limited.again(**asked) == told
    limited.gone()
    assert len([event for event in limited.review().log() if event["request_id"] == "q-1"]) == 1


@pytest.mark.parametrize("day", [1, 4])
@pytest.mark.parametrize("how", ["revalidate", "republish"])
@pytest.mark.parametrize("limit", [{"valid_days": 10}, {"permanent": True}], ids=lambda limit: next(iter(limit)))
def test_only_a_reviewer_who_says_so_renews_it(limited: Limited, how: str, day: int, limit: dict[str, Any]) -> None:
    limited.later = day
    given = {**limit, "by": "bob", "request_id": "q-1"}

    def renew() -> dict[str, Any]:
        return limited.again(**given) if how == "revalidate" else limited.publish(supersedes=limited.fact, **given)

    told = renew()
    ends = limited.ends(told["item_id"])
    assert told["decision"] == "renewed" and told["supersedes"] == limited.fact
    if "permanent" in limit:
        assert ends is None and told["valid_until"] is None
    else:
        assert ends is not None and 9.9 < (ends - time.time()) / 86400 <= 10
    limited.later = day + 1
    assert renew() == told and limited.ends(told["item_id"]) == ends  # sent again, it does not start again
    limited.holds(told["item_id"])
    log = limited.review().log()
    assert [(e["decision"], e["reviewer"], e["valid_until"]) for e in log] == [
        ("published", "rita", log[0]["valid_until"]), ("renewed", "bob", told["valid_until"])]
    assert log[0]["valid_until"] is not None


@pytest.mark.parametrize("by", ["rita", "bob"])
def test_a_fact_past_its_time_does_not_come_back_by_itself(limited: Limited, by: str) -> None:
    limited.later = 4
    for attempt in (limited.again, lambda **given: limited.publish(supersedes=limited.fact, **given)):
        with pytest.raises(ReviewRefused, match="valid_days or permanent"):
            attempt(by=by)
    limited.gone()
    assert limited.ends(limited.fact) == limited.deadline
    assert [event["decision"] for event in limited.review().log()] == ["published"]
    assert limited.review().audit() == []  # nothing is damaged


def test_confirming_it_is_not_renewing_it(limited: Limited) -> None:
    limited.later = 1
    told = limited.again()
    assert (told["item_id"], told["decision"]) == (limited.fact, "confirmed")
    assert limited.ends(limited.fact) == limited.deadline
    [published, confirmed] = limited.review().log(limited.fact)
    assert published["valid_until"] == confirmed["valid_until"] == told["valid_until"]


def test_saying_permanent_about_a_fact_without_a_limit_changes_nothing(settled: Settled) -> None:
    assert settled.again(permanent=True)["decision"] == "confirmed"
    with pytest.raises(ReviewRefused, match="not both"):
        settled.again(permanent=True, valid_days=3)
    settled.holds()


@pytest.mark.parametrize("retry", [{"valid_days": 10}, {"valid_days": 5}, {"permanent": True}, {}, {"by": "rita"}],
                         ids=["the_same", "other_days", "permanent", "carried", "another_reviewer"])
def test_after_a_crash_ledger_and_store_have_one_limit(
        limited: Limited, monkeypatch: pytest.MonkeyPatch, retry: dict[str, Any]) -> None:
    """The store has a chunk of the decision that was not made, with the limit of that one."""
    def crash(*_: Any, **__: Any) -> None:
        raise Crash

    with monkeypatch.context() as patch:
        patch.setattr(records, "add_item", crash)
        with pytest.raises(Crash):
            limited.again(by="bob", valid_days=10)
    begun = time.time()
    limited.repository.restart()
    limited.later = 1
    told = limited.again(**{"by": "bob", **({"valid_days": 10} if retry == {"by": "rita"} else {}), **retry})
    ends = limited.ends(told["item_id"])  # compares the two
    if retry == {"valid_days": 10}:
        assert ends is not None and ends <= begun + 10 * 86400  # its time had started
    elif retry == {}:
        assert ends == limited.deadline
    limited.holds(told["item_id"])


def test_another_reviewer_can_finish_what_a_crash_has_interrupted(
        settled: Settled, monkeypatch: pytest.MonkeyPatch) -> None:
    """The store does not let anybody write over a chunk of somebody else."""
    def crash(*_: Any, **__: Any) -> None:
        raise Crash

    with monkeypatch.context() as patch:
        patch.setattr(records, "add_item", crash)
        with pytest.raises(Crash):
            settled.again(by="bob", revision=REV_2)
    settled.repository.change(REV_1, REV_2, ["docs/unrelated.md"])
    settled.holds(settled.again(by="rita", revision=REV_2)["item_id"])


def test_what_a_crash_left_behind_is_not_used_when_its_time_is_over(
        limited: Limited, monkeypatch: pytest.MonkeyPatch) -> None:
    def crash(*_: Any, **__: Any) -> None:
        raise Crash

    with monkeypatch.context() as patch:
        patch.setattr(records, "add_item", crash)
        with pytest.raises(Crash):
            limited.again(by="bob", valid_days=1)
    limited.later = 2
    told = limited.again(by="bob", valid_days=1)
    ends = limited.ends(told["item_id"])
    assert ends is not None and ends > time.time()
    limited.holds(told["item_id"])


# -- a write that was interrupted -------------------------------------------


def test_a_crash_before_the_decision_changes_nothing(settled: Settled, monkeypatch: pytest.MonkeyPatch) -> None:
    def crash(*_: Any, **__: Any) -> None:
        raise Crash

    with monkeypatch.context() as patch:
        patch.setattr(records, "add_item", crash)
        with pytest.raises(Crash):
            settled.again(revision=REV_2)
    settled.repository.restart()
    settled.holds()
    assert settled.again(revision=REV_2)["decision"] == "published"


@pytest.mark.parametrize("error", [Crash, OSError])
def test_a_store_that_was_not_told_is_told_later(
        settled: Settled, monkeypatch: pytest.MonkeyPatch, error: type[BaseException]) -> None:
    """The decision is durable before the old version is retired in the store."""
    def fail(*_: Any, **__: Any) -> bool:
        raise error

    settled.repository.change(REV_1, REV_2, ["docs/unrelated.md"])
    store = settled.repository.service.knowledge.store
    with monkeypatch.context() as patch:
        patch.setattr(type(store), "supersede", fail)
        if error is Crash:
            with pytest.raises(Crash):
                settled.again(revision=REV_2)
        else:
            assert settled.again(revision=REV_2)["pending"] == ["store"]
    settled.repository.restart()
    new = settled.links()[settled.fact]
    assert new is not None
    settled.holds(new)
    assert [found["problem"] for found in settled.review().audit()] == ["store_not_told"]
    assert settled.review().reconcile() == 1 and settled.review().audit() == []
    assert settled.repository.store.get_chunks_by_ids([settled.fact]) == []
    settled.holds(new)


def test_withdrawing_it_then_leaves_no_older_version_in_the_store(
        settled: Settled, monkeypatch: pytest.MonkeyPatch) -> None:
    store = settled.repository.service.knowledge.store
    with monkeypatch.context() as patch:
        patch.setattr(type(store), "supersede", lambda *_, **__: (_ for _ in ()).throw(OSError()))
        new = settled.again(revision=REV_2)["item_id"]
    assert settled.repository.store.get_chunks_by_ids([settled.fact]) != []
    settled.review().revoke(new)
    assert settled.repository.store.get_chunks_by_ids([settled.fact, new]) == []


# -- a ledger that was written before this was right --------------------------


@pytest.fixture
def damaged(settled: Settled) -> Settled:
    """What revalidating at the same commit used to leave behind."""
    settled.raw("UPDATE items SET state='replaced', replaced_by=item_id WHERE item_id=?", settled.fact)
    store = settled.repository.store
    with store._connect() as connection:
        if settled.repository.config.store_type == "pgvector":
            connection.cursor().execute(store._sql(
                "UPDATE {schema}.{prefix}chunks SET superseded_by=chunk_id, valid_to=%s WHERE chunk_id=%s"),
                (time.time(), settled.fact))
            connection.commit()
        else:
            connection.execute("UPDATE chunks SET superseded_by=chunk_id, valid_to=? WHERE chunk_id=?",
                               (time.time(), settled.fact))
    settled.repository.restart()
    return settled


def test_what_it_had_settled_does_not_return_by_itself(damaged: Settled) -> None:
    assert damaged.status()["status"] != "current"
    assert [(found["item_id"], found["problem"]) for found in damaged.review().audit()] == [
        (damaged.fact, "replaces_itself")]
    assert damaged.states() == {damaged.fact: "stale"}  # looking has restored nothing


def test_a_reviewer_restores_it(damaged: Settled) -> None:
    told = damaged.again(statement=CLAIM_500)
    assert told["item_id"] != damaged.fact
    damaged.holds(told["item_id"])
    assert damaged.review().audit() == []


def test_a_successor_that_is_missing_is_found(settled: Settled) -> None:
    settled.raw("UPDATE items SET state='replaced', replaced_by='fact_gone' WHERE item_id=?", settled.fact)
    assert [(found["item_id"], found["problem"]) for found in settled.review().audit()] == [
        (settled.fact, "no_successor")]


def test_a_store_never_lets_a_chunk_replace_itself(repository: Repository) -> None:
    fact = repository.publish()
    assert repository.store.supersede(fact, fact, override_verified=True) is False
    assert [chunk.chunk_id for chunk in repository.store.get_chunks_by_ids([fact])] == [fact]
    assert CLAIM_250 != CLAIM_500


def test_from_the_command_line(repository: Repository) -> None:
    settled = Settled(repository)

    def ncp(command: str, *arguments: str, token: str = "rita", code: int = 0) -> Any:
        done = CliRunner().invoke(main, ["lifecycle", "review", command, "--cwd", str(repository.root), *arguments],
                                  env={"NCP_REVIEWER_TOKEN": token})
        assert done.exit_code == code, done.output
        return json.loads(done.stdout)

    same = ("revalidate", settled.fact, "--revision", REV_1, "--attest", "--request-id", "r-1")
    first = ncp(*same)
    assert (first["item_id"], first["decision"]) == (settled.fact, "confirmed")
    assert ncp(*same)["item_id"] == settled.fact
    assert [entry["decision"] for entry in ncp("log", settled.fact)] == ["published", "confirmed"]
    assert ncp("audit") == ncp("audit", "--reconcile") == []
    assert settled.status()["status"] == "superseded"
    limited = ncp("revalidate", settled.fact, "--revision", REV_1, "--attest", "--valid-days", "3")
    assert limited["decision"] == "published" and limited["valid_until"]
    kept = ncp("revalidate", limited["item_id"], "--revision", REV_1, "--attest", token="bob")
    [listed] = [fact for fact in ncp("facts") if fact["item_id"] == kept["item_id"]]
    assert kept["valid_until"] == limited["valid_until"] == listed["valid_until"]
    renewed = ncp("revalidate", kept["item_id"], "--revision", REV_1, "--attest", "--permanent")
    assert (renewed["decision"], renewed["valid_until"]) == ("renewed", None)
    for command in ("log", "audit"):
        assert ncp(command, token="harness-a", code=2)["error"] == "access_denied"
