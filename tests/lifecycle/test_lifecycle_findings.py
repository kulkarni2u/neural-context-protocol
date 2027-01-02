"""Findings of one task for another: who may read one, whether it holds, and what a verification is worth."""

from __future__ import annotations

import json
import random
import sqlite3
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from finding_scenarios import (
    CAPACITY, CLAIM_250, CLAIM_500, FIXTURES, LIMITED, SCENARIOS, SHARING, SUBJECT, TOPICS, Story, claim, result,
)
from lifecycle_helpers import REV_1, REV_2, REV_3, Checkout, Repository, before, finding, live, pgvector, start
from ncp.config import load_config
from ncp.consistency.state import digest
from ncp.intelligence import parse_record
from ncp.lifecycle import ERROR_CODES, Ledger, LifecycleError, RepositoryMemory
from ncp.lifecycle import contract
from ncp.lifecycle.findings import MAX_OFFERS, MAX_STEPS, contradicts
from ncp.lifecycle.records import facts as facts_of, text_digest
from ncp.lifecycle.review import ReviewRefused
from ncp.mcp import server
from ncp.stores.factory import create_store
from ncp.types import ChunkEdge

READER = ("PAY-204", "r9")
PARALLEL = "How many consumers can read in parallel?"


@pytest.fixture(params=["sqlite", pytest.param("pgvector", marks=live)])
def make(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Callable[..., Repository]]:
    """Each call is a project of its own, on the store of this run."""
    def build(name: str = "payments", *, extra: str = SHARING, store: str = "", **kwargs: Any) -> Repository:
        return Repository(tmp_path / name, extra=extra + store, principals=LIMITED, **kwargs)

    if request.param == "sqlite":
        yield build
        return
    with pgvector() as configuration:
        yield lambda *args, **kwargs: build(*args, store=configuration(), **kwargs)


@pytest.fixture
def repository(make: Callable[..., Repository]) -> Repository:
    return make()


@pytest.fixture
def story(repository: Repository) -> Story:
    """Run r9 of harness-b is at work on another task."""
    story = Story(repository)
    story.begin(*READER)
    return story


def ask(story: Story, item_id: str, **kwargs: Any) -> dict[str, Any]:
    return story.resolve("ask", "", item_id, "", **kwargs)


def look(story: Story, item_id: str, **kwargs: Any) -> dict[str, Any]:
    """The payload of the finding, with ``usable`` and ``verified``."""
    told = result(ask(story, item_id, **kwargs))
    parse_record(told["finding"])
    return {**told["finding"]["payload"], "usable": told["usable"], "verified": told["verified"]}


def code(response: dict[str, Any]) -> str:
    assert response["status"] == "error", response
    return response["error"]["code"]


def accept(story: Story, item_id: str, record_id: str = "v1", decision: str = "accepted", **kwargs: Any) -> str:
    seen = result(ask(story, item_id))
    record = story.record(seen["finding"], record_id, decision, **kwargs)
    return result(story.verify(f"say-{record_id}", "", record))["status"]


def rows(repository: Repository, query: str, *values: Any) -> list[tuple[Any, ...]]:
    with sqlite3.connect(repository.ledger.path) as connection:
        return connection.execute(query, values).fetchall()


def reconfigure(repository: Repository, old: str, new: str) -> None:
    path = repository.root / ".ncp" / "config.toml"
    text = path.read_text()
    assert old in text
    path.write_text(text.replace(old, new))
    repository.config = load_config(cwd=repository.root)
    repository.restart()


# -- the fixtures ---------------------------------------------------------


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_the_fixtures_are_what_the_service_answers(repository: Repository, name: str) -> None:
    assert SCENARIOS[name](repository) == json.loads((FIXTURES / name).read_text())


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_the_fixtures_fit_the_published_schemas(name: str) -> None:
    jsonschema = pytest.importorskip("jsonschema")
    wire = contract.published("v1.json")
    records = {kind: json.loads((FIXTURES / f"{kind}.v1.schema.json").read_text()) for kind in ("finding", "verification")}
    told = json.loads((FIXTURES / name).read_text())
    for step in told["steps"]:
        if "request" not in step:
            continue
        for shape, value in (("Request", step["request"]), ("Response", step["response"])):
            jsonschema.Draft202012Validator({**wire, "oneOf": [{"$ref": f"#/$defs/{shape}"}]}).validate(value)
        answer = step["response"]
        if answer["status"] == "error":
            assert answer["error"]["code"] in ERROR_CODES
        elif step["request"]["event"] == "resolve_finding":
            found = answer["result"]["finding"]
            jsonschema.Draft202012Validator(records["finding"]).validate(found)
            assert parse_record(found).model_dump(mode="json") == found
            # What a client may do follows from the answer alone.
            current = found["payload"]["status"] == "current"
            assert step["then"] == ("use" if answer["result"]["usable"] else "verify" if current else "stop")
        elif step["request"]["event"] == "verify_finding":
            jsonschema.Draft202012Validator(records["verification"]).validate(step["request"]["payload"]["record"])


# -- switched off ---------------------------------------------------------


def test_switched_off_the_contract_is_what_it_was(make: Callable[..., Repository]) -> None:
    repository = make(extra="")
    told = repository.start("PAY-101")
    assert not {"run_id"} & set(told) and "findings" not in told["capabilities"]
    assert "run_id" not in repository.ok("on_task_start", start("PAY-101", run_id="r1"))
    assert "finding_ids" not in repository.ok("before_model_call", before(told["task_handle"]))
    asked = {"task_handle": told["task_handle"], "finding_id": "x", "workspace_id": "w1", "project_id": "demo"}
    assert repository.code("resolve_finding", asked) == "capability_unavailable"
    assert repository.code("verify_finding", {"task_handle": "x", "record": {}}) == "capability_unavailable"
    # An expiry is not dropped in silence.
    assert repository.code("on_task_complete", {"task_handle": told["task_handle"], "outcome": "success", "findings": [
        finding(valid_until="2026-06-02T00:00:00Z")]}) == "capability_unavailable"
    with pytest.raises(ReviewRefused, match="verified_findings"):
        repository.publish(subject="rounding")
    tables = {name for name, in rows(repository, "SELECT name FROM sqlite_master WHERE type='table'")}
    assert not tables & {"finding_details", "finding_runs", "task_runs", "verifications"}
    assert server.LIFECYCLE_MCP_TOOL in server.tools_for_config(repository.config)
    events = server.LIFECYCLE_MCP_TOOL["inputSchema"]["properties"]["event"]["enum"]  # type: ignore[index]
    assert not set(events) & set(contract.FINDING_EVENTS)


def test_a_request_from_before_the_upgrade_is_still_the_same_request() -> None:
    complete = {"task_handle": "t", "outcome": "success", "findings": [finding()]}
    for event, payload in (("on_task_start", start()), ("on_task_complete", complete)):
        told = contract.parse_event(event, payload)
        old = told.model_dump(mode="json")
        old.pop("run_id", None)
        for entry in old.get("findings", ()):
            for name in ("subject", "effective_at", "valid_until"):
                del entry[name]
        assert digest(contract.as_sent(told)) == digest(old)
    assert contract.as_sent(contract.parse_event("on_task_start", start(run_id="r1")))["run_id"] == "r1"


def test_turning_it_off_and_on_again_loses_nothing(repository: Repository, story: Story) -> None:
    item, gone = story.found("PAY-101", "r1", claim()), story.found("PAY-102", "r2", finding())
    accept(story, item)
    fact = repository.publish()
    repository.review().revoke(gone)
    version = rows(repository, "PRAGMA user_version")
    reconfigure(repository, "verified_findings = true", "verified_findings = false")
    assert code(ask(story, item)) == "capability_unavailable"
    assert [i["item_id"] for i in repository.context("PAY-301")["items"]] == [fact]  # published is published
    reconfigure(repository, "verified_findings = false", "verified_findings = true")
    assert look(story, item)["usable"] is True
    assert code(ask(story, gone)) == "finding_unavailable"
    # An older package reads the version and the tables it knows.
    assert rows(repository, "PRAGMA user_version") == version
    assert Ledger(repository.ledger.path).task(story.handles[READER], "harness-b").run_id is None


def test_without_the_lifecycle_a_published_fact_stays_until_it_is_revoked(repository: Repository) -> None:
    fact = repository.publish()
    path = repository.root / ".ncp" / "config.toml"
    text = path.read_text()
    path.write_text(text.replace("[lifecycle]\nenabled = true", "[lifecycle]\nenabled = false"))
    config = load_config(cwd=repository.root)
    assert config.lifecycle.enabled is False

    def ordinary() -> list[str]:
        return [chunk.chunk_id for chunk in create_store(config).query("round money on the invoice total", k=5)]

    assert fact in ordinary()  # it is a global chunk
    path.write_text(text)
    repository.review().revoke(fact)
    assert fact not in ordinary()


# -- who may read it ------------------------------------------------------


def test_every_reason_for_which_it_is_absent_looks_the_same(repository: Repository, story: Story) -> None:
    current = story.found("PAY-101", "r1", claim())
    private = story.found("PAY-102", "r2", finding(propose=False))
    rejected = story.found("PAY-103", "r3", finding("Round every line up."))
    [waiting] = [c for c in repository.review().waiting() if c["item_id"] == rejected]
    repository.review().reject(waiting["candidate_id"])
    revoked = story.found("PAY-104", "r4", finding("Round every line down."))
    repository.review().revoke(revoked)
    story.begin("PAY-900", "r8", "limited")
    answers = [
        ask(story, "find_none"), ask(story, private), ask(story, rejected), ask(story, revoked),
        ask(story, current, workspace_id="w2"),
        ask(story, current, task=("PAY-900", "r8"), principal="limited")]
    assert {json.dumps(answer, sort_keys=True) for answer in answers} == {json.dumps(answers[0], sort_keys=True)}
    assert code(answers[0]) == "finding_unavailable"
    assert look(story, current)["status"] == "current"


def test_a_failed_task_and_a_changed_text_are_no_findings(repository: Repository, story: Story) -> None:
    [failed] = repository.complete("PAY-101", finding(), outcome="failure")
    assert code(ask(story, failed["item_id"])) == "finding_unavailable"
    item = story.found("PAY-102", "r2", claim())
    with sqlite3.connect(repository.ledger.path) as connection:
        connection.execute("UPDATE items SET text_sha256='0' WHERE item_id=?", (item,))
    assert code(ask(story, item)) == "finding_unavailable"


def test_a_finding_from_before_it_was_on_has_no_known_run(make: Callable[..., Repository]) -> None:
    repository = make(extra="verified_findings = false\n" + SHARING.partition("\n")[2])
    [old] = repository.complete("PAY-101", finding())
    reconfigure(repository, "verified_findings = false", "verified_findings = true")
    story = Story(repository)
    story.begin(*READER)
    assert code(ask(story, old["item_id"])) == "finding_unavailable"


def test_an_answer_names_nobody_and_no_other_task(repository: Repository, story: Story) -> None:
    told = json.dumps(ask(story, story.found("PAY-101", "r1", claim())))
    assert "harness-a" not in told and "PAY-101" not in told


def test_a_claim_the_reader_may_not_see_is_not_hinted_at(make: Callable[..., Repository]) -> None:
    principals = {"narrow": 'pipelines = ["payments:PAY-204", "payments:PAY-101"]'}
    repository = make()
    path = repository.root / ".ncp" / "config.toml"
    path.write_text(path.read_text().replace("[principals.limited]", (
        f'[principals.narrow]\nagent_id = "narrow"\ntoken_sha256 = "{"0" * 64}"\n{principals["narrow"]}\n'
        "[principals.limited]")))
    repository.config = load_config(cwd=repository.root)
    repository.restart()
    story = Story(repository)
    story.begin(*READER, "narrow")
    one = story.found("PAY-101", "r1", claim())
    story.found("PAY-102", "r2", claim())
    other = story.found("PAY-103", "r3", claim(CLAIM_500, path=CAPACITY))
    seen = look(story, one, principal="narrow")
    assert (seen["status"], seen["conflicts_with"], seen["origins"]) == (
        "current", [], {"count": 1, "independence": "single"})
    assert code(ask(story, other, principal="narrow")) == "finding_unavailable"


def test_the_handle_of_somebody_else_or_of_a_closed_task(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    assert code(ask(story, item, principal="harness-a")) == "unknown_task"
    repository.ok("on_task_complete", {"task_handle": story.handles[READER], "outcome": "success"}, principal="harness-b")
    assert code(ask(story, item)) == "task_closed"


def test_without_intelligence_the_scope_is_that_of_the_lifecycle(make: Callable[..., Repository]) -> None:
    repository = make(extra="verified_findings = true\n")
    told = repository.start("PAY-101", principal="harness-b")
    scope = told["capabilities"]["findings"]
    assert scope["project_id"] == "payments" and scope["workspace_id"] == repository.service.knowledge.guards.principal_scope
    assert told["run_id"] != repository.start("PAY-101", principal="harness-b")["run_id"]


# -- what it was made from ------------------------------------------------


def derived(story: Story, parent: str, task_id: str = "PAY-204", run_id: str = "r9") -> str:
    """Run r9 has accepted ``parent`` and concludes something from it."""
    handle = story.handles[task_id, run_id]
    saved = story.repository.ok("on_task_complete", {"task_handle": handle, "outcome": "success", "findings": [{
        "key": "consumers", "text": "At most 250 consumers can read in parallel.", "paths": ["ops/consumers.toml"],
        "evidence": [{"kind": "file", "ref": "ops/consumers.toml", "revision": REV_1}], "derived_from": [parent]}]},
        principal="harness-b")
    return saved["findings"][0]["item_id"]


def test_only_what_this_run_has_accepted_can_be_built_on(repository: Repository, story: Story) -> None:
    parent = story.found("PAY-101", "r1", claim())
    told = {"task_handle": story.handles[READER], "outcome": "success", "findings": [
        finding(derived_from=[parent])]}
    assert repository.code("on_task_complete", told, principal="harness-b") == "items_outside_receipt"
    accept(story, parent)
    assert repository.send("on_task_complete", told, principal="harness-b")["status"] == "ok"


@pytest.mark.parametrize("event, status", [
    ("revoked", None), ("replaced", "stale"), ("changed", "stale"), ("expired", "expired"), ("disputed", "uncertain"),
    ("rejected", "uncertain")])
def test_what_happens_to_a_source_happens_to_what_was_made_from_it(
        repository: Repository, story: Story, event: str, status: str | None) -> None:
    parent = story.found("PAY-101", "r1", claim(valid_until="2099-01-01T00:00:00Z"))
    accept(story, parent)
    child = derived(story, parent)
    story.begin("PAY-300", "r10")
    seen = look(story, child, task=("PAY-300", "r10"))
    assert seen["status"] == "current" and {s["ref"] for s in seen["sources"]} == {TOPICS, "ops/consumers.toml"}
    own = [item["item_id"] for item in repository.context("PAY-204", text=PARALLEL, paths=["ops/consumers.toml"])["items"]]
    assert own == [child]
    revision = REV_1
    if event == "revoked":
        repository.review().revoke(parent)
    elif event == "replaced":
        story.found("PAY-101", "r1b", claim("The events topic was removed."))
    elif event == "changed":
        revision = REV_2
        repository.change(REV_1, REV_2, [TOPICS])
    elif event == "expired":
        with sqlite3.connect(repository.ledger.path) as connection:
            connection.execute("UPDATE items SET valid_until=1 WHERE item_id=?", (parent,))
    elif event == "rejected":
        [candidate] = [c["candidate_id"] for c in repository.review().waiting() if c["item_id"] == parent]
        repository.review().reject(candidate)
    else:
        story.found("PAY-103", "r3", claim(CLAIM_500, path=CAPACITY))
    repository.restart()
    answer = ask(story, child, task=("PAY-300", "r10"), revision=revision)
    if status is None:
        assert code(answer) == "finding_unavailable"
    else:
        assert result(answer)["finding"]["payload"]["status"] == status
        assert result(answer)["finding"]["payload"]["claim"] is None
    if event not in ("disputed", "rejected"):  # its own task does not get it either, also with the exchange off
        assert repository.context("PAY-204", text=PARALLEL, paths=["ops/consumers.toml"], revision=revision)["items"] == []
        reconfigure(repository, "verified_findings = true", "verified_findings = false")
        assert repository.context("PAY-204", text=PARALLEL, paths=["ops/consumers.toml"], revision=revision)["items"] == []


def publish_from(repository: Repository, item_id: str, statement: str, **changes: Any) -> str:
    [candidate] = [c["candidate_id"] for c in repository.review().waiting() if c["item_id"] == item_id]
    given = {"evidence": [{"kind": "file", "ref": "ops/consumers.toml"}], "paths": ["ops/consumers.toml"],
             "symbols": [], **changes}
    return repository.publish(statement, candidate_id=candidate, **given)


@pytest.mark.parametrize("again", [False, True])
def test_who_withdraws_a_fact_withdraws_the_finding_behind_it(
        repository: Repository, story: Story, again: bool) -> None:
    item = story.found("PAY-101", "r1", claim())
    accept(story, item)
    fact = publish_from(repository, item, CLAIM_250, paths=[TOPICS])
    assert look(story, item)["usable"] is True
    if again:  # the fact in force is another version of the same statement then
        repository.change(REV_1, REV_2, ["docs/unrelated.md"])
        fact = repository.review().revalidate(fact, revision=REV_2, attest=True)["item_id"]
        assert look(story, item)["usable"] is True
    repository.review().revoke(fact)
    repository.restart()
    assert code(ask(story, item)) == "finding_unavailable"
    story.begin("PAY-300", "r10")
    receipt = repository.ok("before_model_call", before(story.handles["PAY-300", "r10"], paths=[TOPICS]),
                            principal="harness-b")
    assert receipt["finding_ids"] == [] and receipt["items"] == []


def test_who_replaces_a_fact_replaces_the_finding_behind_it(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    fact = publish_from(repository, item, CLAIM_250, paths=[TOPICS])
    other = repository.publish("Topics are created on demand.", evidence=[{"kind": "file", "ref": TOPICS}],
                               paths=[TOPICS], symbols=[], supersedes=fact)
    seen = look(story, item)
    assert (seen["status"], seen["superseded_by"], seen["claim"]) == ("superseded", other, None)


@pytest.mark.parametrize("revalidated", [False, True])
def test_a_withdrawal_reaches_the_facts_that_rest_on_it(
        repository: Repository, story: Story, revalidated: bool) -> None:
    parent = story.found("PAY-101", "r1", claim())
    accept(story, parent)
    child = derived(story, parent)
    fact = publish_from(repository, child, "Reading in parallel stops at 250 consumers.")
    unrelated = repository.publish()
    if revalidated:
        repository.change(REV_1, REV_2, ["docs/unrelated.md"])
        fact = repository.review().revalidate(fact, revision=REV_2, attest=True)["item_id"]
    asked = {"text": PARALLEL, "paths": ["ops/consumers.toml"]}
    assert [i["item_id"] for i in repository.context("PAY-301", **asked)["items"]] == [fact]
    assert repository.review().revoke(parent) == [fact]
    assert repository.context("PAY-302", **asked)["items"] == []
    assert fact not in [c.chunk_id for c in repository.store.query(PARALLEL, k=5)]  # for ordinary reads as well
    assert [i["item_id"] for i in repository.context("PAY-303")["items"]] == [unrelated]
    # It has evidence of its own, so a reviewer may say that it holds without the finding.
    after = repository.review().revalidate(fact, revision=REV_1, attest=True)["item_id"]
    assert [i["item_id"] for i in repository.context("PAY-304", **asked)["items"]] == [after]


def test_a_fact_that_waits_already_is_named_too(repository: Repository, story: Story) -> None:
    parent = story.found("PAY-101", "r1", claim())
    accept(story, parent)
    fact = publish_from(repository, derived(story, parent), "Reading in parallel stops at 250 consumers.")
    repository.change(REV_1, REV_2, ["ops/consumers.toml"])
    waiting = repository.review().waiting()
    assert repository.review().revoke(parent) == [fact]
    assert [c["candidate_id"] for c in repository.review().waiting()] == [
        c["candidate_id"] for c in waiting if c["item_id"] != parent]


def test_nothing_is_published_from_what_was_made_of_something_withdrawn(repository: Repository, story: Story) -> None:
    parent = story.found("PAY-101", "r1", claim())
    accept(story, parent)
    child = derived(story, parent)
    repository.review().revoke(parent)
    with pytest.raises(ReviewRefused, match="was withdrawn"):
        publish_from(repository, child, "Reading in parallel stops at 250 consumers.")


@pytest.mark.parametrize("length, status", [(2, "uncertain"), (MAX_STEPS, "current"), (MAX_STEPS + 2, "uncertain")])
def test_a_circle_or_a_long_way_ends_and_is_called_unknown(
        repository: Repository, story: Story, length: int, status: str) -> None:
    items = [story.found(f"PAY-{100 + n}", f"r{n}", finding(f"Step {n} of the build is cached.", key="k",
                                                            paths=[f"build/{n}.py"], symbols=[], evidence=[
        {"kind": "commit", "ref": REV_1, "revision": REV_1}])) for n in range(100, 100 + length)]
    with sqlite3.connect(repository.ledger.path) as connection:
        for item, source in zip(items, items[1:] + ([items[0]] if length == 2 else []), strict=False):
            connection.execute("UPDATE items SET derived_json=? WHERE item_id=?", (json.dumps([source]), item))
    seen = look(story, items[0])
    assert seen["status"] == status
    assert (seen["origins"]["independence"] == "unknown") is (status == "uncertain")


# -- contradictions -------------------------------------------------------


def test_neither_time_nor_number_nor_a_verification_settles_a_contradiction(repository: Repository, story: Story) -> None:
    old = story.found("PAY-101", "r1", claim())
    accept(story, old)
    story.begin("PAY-300", "r10")
    new = story.found("PAY-102", "r2", claim(CLAIM_500, path=CAPACITY, effective_at="2026-06-09T00:00:00Z"))
    story.found("PAY-103", "r3", claim(CLAIM_500, path="docs/other.md"))
    for item, text in ((old, CLAIM_250), (new, CLAIM_500)):
        seen = look(story, item)
        assert (seen["status"], seen["claim"], seen["usable"]) == ("unresolved", text, False)
        record = story.record(result(ask(story, item))["finding"], f"v-{item}", task=("PAY-300", "r10"))
        assert code(story.verify(f"say-{item}", "", record, task=("PAY-300", "r10"))) == "verification_outdated"
    assert look(story, new)["origins"] == {"count": 2, "independence": "independent"}


@pytest.mark.parametrize("effective_at, status", [
    ("2026-06-01T00:00:00Z", "superseded"), ("2026-05-31T23:59:59Z", "unresolved")])
def test_a_reviewer_settles_only_what_took_effect_before(
        repository: Repository, story: Story, effective_at: str, status: str) -> None:
    item = story.found("PAY-101", "r1", claim())
    fact = repository.publish(CLAIM_500, evidence=[{"kind": "file", "ref": CAPACITY}], paths=[CAPACITY], symbols=[],
                              subject=SUBJECT, effective_at=effective_at)
    seen = look(story, item)
    assert seen["status"] == status
    assert (seen["superseded_by"], seen["conflicts_with"]) == ((fact, []) if status == "superseded" else (None, [fact]))
    assert look(story, fact)["status"] == ("current" if status == "superseded" else "unresolved")


def test_two_facts_that_contradict_each_other_settle_nothing(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    given = {"symbols": [], "subject": SUBJECT}
    one = repository.publish(CLAIM_500, evidence=[{"kind": "file", "ref": CAPACITY}], paths=[CAPACITY], **given)
    two = repository.publish("Every broker runs in one zone.", evidence=[{"kind": "file", "ref": "ops/zones.md"}],
                             paths=["ops/zones.md"], **given)
    repository.store.add_chunk_edges([ChunkEdge(src_chunk_id=one, dst_chunk_id=two, edge_type="contradicts")])
    assert [look(story, i)["status"] for i in (one, two)] == ["unresolved", "unresolved"]
    seen = look(story, item)
    assert seen["status"] == "unresolved" and one in seen["conflicts_with"]


def fact_500(repository: Repository, **changes: Any) -> str:
    """A reviewer says 500, and that it was so since the 10th of June."""
    given = {"evidence": [{"kind": "file", "ref": CAPACITY}], "paths": [CAPACITY], "symbols": [], "subject": SUBJECT,
             "effective_at": "2026-06-10T00:00:00Z", **changes}
    return repository.publish(CLAIM_500, **given)


@pytest.mark.parametrize("way", ["revalidate", "publish", "switched off"])
def test_a_fact_that_is_verified_again_still_contradicts_what_it_did(
        repository: Repository, story: Story, way: str) -> None:
    fact = fact_500(repository)
    # Only the subject says that both are about the same.
    later = story.found("PAY-101", "r1", claim("Expect 250 readers.", effective_at="2026-07-01T00:00:00Z"))
    assert look(story, later)["conflicts_with"] == [fact]
    if way == "switched off":
        reconfigure(repository, "verified_findings = true", "verified_findings = false")
    repository.change(REV_1, REV_2, ["docs/unrelated.md"])
    if way == "publish":
        repository.change(REV_1, REV_2, [CAPACITY])
        [waiting] = [c["candidate_id"] for c in repository.review().waiting() if c["item_id"] == fact]
        after = repository.publish(CLAIM_500, revision=REV_2, evidence=[{"kind": "file", "ref": CAPACITY}],
                                   paths=[CAPACITY], symbols=[], candidate_id=waiting)
    else:
        after = repository.review().revalidate(fact, revision=REV_2, attest=True)["item_id"]
    if way == "switched off":
        reconfigure(repository, "verified_findings = false", "verified_findings = true")
        story.begin("PAY-300", "r10")
    seen = look(story, later, revision=REV_2)
    assert after != fact and (seen["status"], seen["conflicts_with"]) == ("unresolved", [after])
    told = look(story, after, revision=REV_2)
    assert (told["subject"], told["effective_at"]) == (SUBJECT, "2026-06-10T00:00:00.000000Z")


def test_facts_that_are_distinct_stay_so_in_every_version(repository: Repository, story: Story) -> None:
    one = fact_500(repository)
    given = {"evidence": [{"kind": "file", "ref": TOPICS}], "paths": [TOPICS, CAPACITY], "symbols": [], "subject": SUBJECT}
    two = repository.publish(CLAIM_250, distinct_from=[one], **given)
    assert [look(story, item)["status"] for item in (one, two)] == ["current", "current"]
    repository.change(REV_1, REV_2, ["docs/unrelated.md"])
    review = repository.review()
    one = review.revalidate(one, revision=REV_2, attest=True)["item_id"]  # it is the other one that names it
    two = review.revalidate(two, revision=REV_2, attest=True)["item_id"]
    assert [look(story, item, revision=REV_2)["status"] for item in (one, two)] == ["current", "current"]


@pytest.mark.parametrize("event", ["changed", "source withdrawn", "expired"])
def test_what_was_settled_does_not_come_back_by_itself(repository: Repository, story: Story, event: str) -> None:
    settled = story.found("PAY-101", "r1", claim())
    accept(story, settled)
    parent = story.found("PAY-102", "r2", finding())
    accept(story, parent, "v2")
    child = derived(story, parent)
    [candidate] = [c["candidate_id"] for c in repository.review().waiting() if c["item_id"] == child]
    fact = fact_500(repository, candidate_id=candidate)
    story.begin(*READER)
    assert look(story, settled)["superseded_by"] == fact
    if event == "changed":
        repository.change(REV_1, REV_2, [CAPACITY])
    elif event == "source withdrawn":
        assert repository.review().revoke(parent) == [fact]
    else:
        with sqlite3.connect(repository.ledger.path) as connection:
            connection.execute("UPDATE items SET valid_until=1 WHERE item_id=?", (fact,))
    for revision in (REV_1, REV_2) if event == "changed" else (REV_1,):
        seen = look(story, settled, revision=revision)
        assert (seen["status"], seen["claim"], seen["usable"]) == ("uncertain", None, False)
        assert seen["conflicts_with"] == [fact]
    # What took effect after it was never settled by it.
    after = story.found("PAY-104", "r4", claim("The events topic has 252 partitions.", effective_at="2026-07-01T00:00:00Z"))
    repository.review().revoke(settled)
    assert look(story, after)["status"] == "current"


def test_a_reviewer_ends_what_a_waiting_fact_holds_back(make: Callable[..., Repository]) -> None:
    for way in ("revoke", "publish"):
        repository = make(way)
        story = Story(repository)
        story.begin(*READER)
        item = story.found("PAY-101", "r1", claim())
        fact = fact_500(repository)
        repository.change(REV_1, REV_2, [CAPACITY])
        assert look(story, item)["status"] == "uncertain"
        if way == "revoke":
            repository.review().revoke(fact)
        else:
            publish_from(repository, item, CLAIM_250, paths=[TOPICS])
        seen = look(story, item)
        assert (seen["status"], seen["conflicts_with"]) == ("current", [])


def test_a_fact_of_other_files_settles_nothing_and_releases_nothing(tmp_path: Path) -> None:
    checkout = Checkout(tmp_path / "payments")
    one = checkout.commit(topics="250", capacity="500")
    two = checkout.commit(capacity="500, for now")
    repository = Repository(checkout.root, extra=SHARING)
    evidence = [{"kind": "file", "ref": "topics", "revision": one}]
    told = repository.ok("on_task_start", start("PAY-101", run_id="r1", revision=one))
    item = repository.ok("on_task_complete", {"task_handle": told["task_handle"], "outcome": "success", "findings": [
        claim(path="topics", evidence=evidence)]})["findings"][0]["item_id"]
    fact = fact_500(repository, revision=one, evidence=[{"kind": "file", "ref": "capacity"}], paths=["capacity"])
    story = Story(repository)
    told = repository.ok("on_task_start", start(READER[0], run_id=READER[1], revision=one), principal="harness-b")
    story.handles[READER] = told["task_handle"]
    assert look(story, item, revision=one)["superseded_by"] == fact
    seen = look(story, item, revision=two)  # nobody has reported anything: git knows
    assert (seen["status"], seen["superseded_by"], seen["conflicts_with"]) == ("uncertain", None, [fact])


def test_the_side_that_a_reviewer_took_is_not_disputed_by_the_other(repository: Repository, story: Story) -> None:
    lost = story.found("PAY-101", "r1", claim())
    won = story.found("PAY-103", "r3", claim(CLAIM_500, path=CAPACITY, effective_at="2026-06-05T00:00:00Z"))
    assert look(story, won)["conflicts_with"] == [lost]
    fact = fact_500(repository)
    assert (look(story, lost)["status"], look(story, lost)["superseded_by"]) == ("superseded", fact)
    seen = look(story, won)
    assert (seen["status"], seen["conflicts_with"]) == ("current", [])
    accept(story, won)
    assert look(story, won)["usable"] is True


def test_a_reviewer_overrules_a_rejection(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    accept(story, item, decision="rejected")
    story.begin("PAY-300", "r10")
    fact = publish_from(repository, item, CLAIM_250, paths=[TOPICS])
    for about in (item, fact):
        seen = look(story, about, task=("PAY-300", "r10"))
        assert (seen["status"], seen["conflicts_with"]) == ("current", [])
    seen = look(story, item)  # the run that rejected it does not get to use it, and may not have changed its mind
    assert (seen["status"], seen["usable"], seen["verified"]) == ("current", False, "rejected")


def test_a_correction_is_no_confirmation(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim("The client keeps session tokens in local storage."))
    accept(story, item)
    story.begin("PAY-300", "r10")
    task = ("PAY-300", "r10")
    record = story.record(result(ask(story, item, task=task))["finding"], "v2", "rejected", task=task)
    result(story.verify("say-v2", "", record, task=task))
    assert look(story, item)["status"] == "unresolved"
    # Neither the files nor a number says that this is about the same.
    fact = publish_from(repository, item, "Session tokens live in an HttpOnly cookie on the server domain.")
    seen = look(story, item)
    assert (seen["status"], seen["superseded_by"], seen["usable"]) == ("superseded", fact, False)
    repository.change(REV_1, REV_2, ["ops/consumers.toml"])
    seen = look(story, item)
    assert (seen["status"], seen["conflicts_with"], seen["usable"]) == ("uncertain", [fact], False)


@pytest.mark.parametrize("again", ["new commit", "other task", "spelling"])
@pytest.mark.parametrize("decision", ["rejected", "corrected", "revoked", "fact revoked", "fact replaced"])
def test_a_reviewer_decides_about_a_statement_and_not_about_one_record_of_it(
        repository: Repository, story: Story, decision: str, again: str) -> None:
    item = story.found("PAY-101", "r1", claim())
    review = repository.review()
    others: dict[str, Any] = {"evidence": [{"kind": "file", "ref": "ops/consumers.toml"}], "paths": ["ops/consumers.toml"],
                              "symbols": []}
    fact = None
    if decision == "rejected":
        review.reject(review.waiting()[0]["candidate_id"])
    elif decision == "corrected":
        fact = publish_from(repository, item, "Topics are made on demand.")
    elif decision == "revoked":
        review.revoke(item)
    else:
        said = publish_from(repository, item, CLAIM_250, paths=[TOPICS])
        if decision == "fact revoked":
            review.revoke(said)
        else:
            fact = repository.publish("Topics are made on demand.", supersedes=said, **others)
    if again == "new commit":
        repeated = claim(evidence=[{"kind": "file", "ref": TOPICS, "revision": REV_2}])
        handle = repository.ok("on_task_start", start("PAY-101", run_id="r2", revision=REV_2))["task_handle"]
        second = repository.ok("on_task_complete", {
            "task_handle": handle, "outcome": "success", "findings": [repeated]})["findings"][0]["item_id"]
    elif again == "other task":
        second = story.found("PAY-103", "r3", claim(key="other", path=CAPACITY))
    else:
        second = story.found("PAY-103", "r3", claim(CLAIM_250.upper().replace(" ", "  "), key="other"))
    assert second != item
    revision = REV_2 if again == "new commit" else REV_1
    for about in (item, second):
        answer = ask(story, about, revision=revision if about == second else REV_1)
        if fact is None:
            assert code(answer) == "finding_unavailable"
        else:
            told = result(answer)
            assert told["finding"]["payload"]["status"] == "superseded" and told["usable"] is False
            # Its author has replaced the first one as well, if it was the same task.
            assert told["finding"]["payload"]["superseded_by"] in ((fact, second) if about == item else (fact,))
    # Only a reviewer who publishes these words lets it be used again.
    repository.publish(CLAIM_250, revision=revision, evidence=[{"kind": "file", "ref": TOPICS}], paths=[TOPICS], symbols=[],
                       subject=SUBJECT)
    assert look(story, second, revision=revision)["status"] == "current"


@pytest.mark.parametrize("seed", range(12))
def test_in_whatever_order_a_no_of_a_reviewer_holds_until_a_yes(tmp_path: Path, seed: int) -> None:
    """Runs record a statement again and again while a reviewer decides about it, in an order nobody thought of."""
    chance = random.Random(seed)
    repository = Repository(tmp_path / "payments", extra=SHARING, principals=LIMITED)
    story, review = Story(repository), repository.review()
    story.begin(*READER)
    words = [CLAIM_250, CLAIM_250.upper(), CLAIM_250.replace(" ", "  ")]
    correction = {"evidence": [{"kind": "file", "ref": "ops/consumers.toml"}], "paths": ["ops/consumers.toml"],
                  "symbols": [], "subject": SUBJECT}
    as_it_is = {**correction, "evidence": [{"kind": "file", "ref": TOPICS}], "paths": [TOPICS]}
    recorded: list[str] = []
    done: list[str] = []
    refused = False  # what this model says about the statement: a reviewer has said no to it at some time

    def facts(*states: str, same: bool) -> list[str]:
        digests = {text_digest(CLAIM_250)}
        with repository.ledger.reading() as connection:
            return [f.item_id for f in facts_of(connection) if f.state in states and (f.text_sha256 in digests) is same]

    for step in range(25):
        act = chance.choice(["record", "record", "accept", "accept", "reject", "correct", "publish", "revoke finding",
                             "revoke fact", "replace", "say again", "change", "change", "verify again", "run rejects"])
        waiting = [c for c in review.waiting() if c["kind"] == "finding" and c["item_id"] in recorded]
        again = [c for c in review.waiting() if c["kind"] == "revalidation"]
        yes, no = facts("live", same=True), facts("live", same=False)
        try:
            if act == "record":
                task = f"PAY-{chance.randrange(400, 404)}"
                found = story.found(task, f"r{step}", claim(chance.choice(words), key=chance.choice("ab")))
                recorded += [found] if found not in recorded else []
            elif act in ("accept", "run rejects") and recorded:
                accept(story, chance.choice(recorded), f"v{step}", "accepted" if act == "accept" else "rejected")
            elif act == "reject" and waiting + again:
                chosen = chance.choice(waiting + again)
                review.reject(chosen["candidate_id"])
                refused |= chosen in waiting or chosen["item_id"] in facts("stale", same=True)
            elif act == "correct" and waiting:
                repository.publish(f"Topics are made on demand, case {step}.", distinct_from=no + yes, **correction,
                                   candidate_id=chance.choice(waiting)["candidate_id"])
                refused = True
            elif act == "publish" and waiting and not yes:
                repository.publish(CLAIM_250, distinct_from=no, **as_it_is, candidate_id=chance.choice(waiting)["candidate_id"])
            elif act == "revoke finding" and recorded:
                review.revoke(chance.choice(recorded))
                refused = True
            elif act == "revoke fact" and yes + no:
                chosen_fact = chance.choice(yes + no)
                review.revoke(chosen_fact)
                refused |= chosen_fact in yes
            elif act == "replace" and yes:
                repository.publish(f"Topics are made on demand, case {step}.", supersedes=yes[0], distinct_from=no, **correction)
                refused = True
            elif act == "say again" and no and not yes:
                repository.publish(CLAIM_250, supersedes=no[0], distinct_from=no[1:], **as_it_is)
            elif act == "change" and yes + no:
                repository.change(REV_1, f"{step:040x}", [chance.choice([TOPICS, "ops/consumers.toml"])])
            elif act == "verify again" and (stale := facts("stale", same=True) + facts("stale", same=False)):
                review.revalidate(chance.choice(stale), revision=REV_1, attest=True)
            else:
                continue
        except (ReviewRefused, AssertionError) as told:  # a refusal, or a verification of something that is over
            if not isinstance(told, ReviewRefused) and "'status': 'error'" not in str(told):
                raise
            continue
        done.append(act)
        confirmed = bool(facts("live", same=True))
        for item in recorded:
            answer = ask(story, item)
            status = answer["result"]["finding"]["payload"]["status"] if answer["status"] == "ok" else None
            if refused and not confirmed:
                assert status not in ("current", "unresolved") and (
                    status is None or not answer["result"]["usable"]), (done, item)
    # And a yes is a yes, whatever came before. With a fact in force the same words are not put forward any more.
    if not facts("live", same=True):
        fresh = story.found("PAY-499", "last", claim(key="c"))
        repository.publish(CLAIM_250, distinct_from=facts("live", same=False), **as_it_is)
        assert look(story, fresh)["status"] == "current", done


def test_withdrawing_a_replacement_does_not_bring_back_what_it_replaced(repository: Repository, story: Story) -> None:
    given: dict[str, Any] = {"evidence": [{"kind": "file", "ref": TOPICS}], "paths": [TOPICS], "symbols": []}
    first = repository.publish(CLAIM_250, **given)
    second = repository.publish("Topics are made on demand.", supersedes=first, **given)
    item = story.found("PAY-101", "r1", claim())
    assert look(story, item)["superseded_by"] == second
    repository.review().revoke(second)
    assert code(ask(story, item)) == "finding_unavailable"


def test_a_no_counts_again_while_the_yes_waits(repository: Repository, story: Story) -> None:
    given: dict[str, Any] = {"evidence": [{"kind": "file", "ref": TOPICS}], "paths": [TOPICS], "symbols": []}
    item = story.found("PAY-101", "r1", claim())
    corrected = publish_from(repository, item, "Topics are made on demand.")
    back = repository.publish(CLAIM_250, supersedes=corrected, **given)
    assert look(story, item)["status"] == "current"
    repository.change(REV_1, REV_2, [TOPICS])
    assert code(ask(story, item)) == "finding_unavailable"
    repository.review().revalidate(back, revision=REV_1, attest=True)
    assert look(story, item)["status"] == "current"


def test_what_is_true_beside_a_fact_is_true_beside_its_finding(repository: Repository, story: Story) -> None:
    one = fact_500(repository)
    item = story.found("PAY-101", "r1", claim())
    assert look(story, item)["superseded_by"] == one
    publish_from(repository, item, CLAIM_250, paths=[TOPICS], subject=SUBJECT, distinct_from=[one])
    seen = look(story, item)
    assert (seen["status"], seen["conflicts_with"]) == ("current", [])


def test_what_a_reviewer_says_again_holds_again(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    given: dict[str, Any] = {"evidence": [{"kind": "file", "ref": TOPICS}], "paths": [TOPICS], "symbols": []}
    first = publish_from(repository, item, CLAIM_250, paths=[TOPICS])
    second = repository.publish("Topics are made on demand.", supersedes=first, **given)
    assert look(story, item)["superseded_by"] == second
    third = repository.publish(CLAIM_250, supersedes=second, **given)
    assert look(story, item)["status"] == "current"
    repository.review().revoke(third)
    assert code(ask(story, item)) == "finding_unavailable"


def test_a_fact_that_a_reviewer_does_not_verify_again_takes_its_statement_with_it(
        repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    fact = publish_from(repository, item, CLAIM_250)
    repository.change(REV_1, REV_2, ["ops/consumers.toml"])
    assert look(story, item)["status"] == "current"  # its own file is what it was
    [waiting] = [c["candidate_id"] for c in repository.review().waiting() if c["item_id"] == fact]
    repository.review().reject(waiting)
    assert code(ask(story, item)) == "finding_unavailable"


def test_neither_the_words_nor_the_matter_alone_confirm_a_finding(repository: Repository, story: Story) -> None:
    words = "Retries stop after 3 attempts."
    item = story.found("PAY-101", "r1", claim(words, subject="mail.retries", path="mail/send.py"))
    accept(story, item, decision="rejected")
    other = repository.publish(words, subject="billing.retries")
    repository.publish("Mail goes out through one queue.", subject="mail.queue", paths=["mail/send.py"], symbols=[])
    assert look(story, item)["status"] == "unresolved"
    repository.publish(words, revision=REV_2, subject="mail.retries", paths=["mail/queue.py"], symbols=[],
                       evidence=[{"kind": "commit", "ref": REV_2}], distinct_from=[other])
    repository.change(REV_2, REV_1, ["docs/unrelated.md"])
    assert look(story, item)["status"] == "current"


def test_a_receipt_does_not_name_what_is_settled(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())

    def named(n: int) -> list[str]:
        asked = before(story.handles[READER], paths=[TOPICS], turn_id=f"t-{n}")
        return repository.ok("before_model_call", asked, principal="harness-b", request_id=f"turn-{n}")["finding_ids"]

    assert named(1) == [item]
    fact_500(repository)
    assert named(1) == named(2) == []
    repository.change(REV_1, REV_2, [CAPACITY])
    assert named(3) == []


def test_what_was_turned_down_is_not_there_because_it_is_said_again(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    review = repository.review()
    [candidate] = [c["candidate_id"] for c in review.waiting()]
    review.reject(candidate)
    assert story.found("PAY-101", "r2", claim()) == item
    assert code(ask(story, item)) == "finding_unavailable"
    publish_from(repository, item, CLAIM_250, paths=[TOPICS])  # the reviewer may think again
    assert look(story, item)["status"] == "current"
    assert story.found("PAY-101", "r3", claim()) == item
    for waiting in review.waiting():  # a repetition of what is published is turned down, not the finding
        review.reject(waiting["candidate_id"])
    assert look(story, item)["status"] == "current"


def test_an_answer_stays_within_what_the_record_has_room_for(
        repository: Repository, story: Story, monkeypatch: pytest.MonkeyPatch) -> None:
    item = story.found("PAY-101", "r1", claim())
    for n in range(3):
        story.found(f"PAY-{110 + n}", f"r{n}", claim(f"The events topic has {500 + n} partitions."))
    monkeypatch.setattr("ncp.lifecycle.findings.MAX_CONFLICTS", 2)
    seen = look(story, item)
    assert seen["status"] == "unresolved" and len(seen["conflicts_with"]) == 2
    monkeypatch.setattr("ncp.lifecycle.findings.MAX_SOURCES", 0)
    seen = look(story, item)
    assert (seen["status"], seen["sources"]) == ("uncertain", [])


def test_a_verification_that_a_reviewer_overtakes_is_not_kept(
        repository: Repository, story: Story, monkeypatch: pytest.MonkeyPatch) -> None:
    item = story.found("PAY-101", "r1", claim())
    record = story.record(result(ask(story, item))["finding"], "v1")

    def meanwhile(*args: Any) -> bool:
        repository.review().revoke(item)
        return True

    monkeypatch.setattr("ncp.lifecycle.findings._fits", meanwhile)
    assert code(story.verify("say", "", record)) == "finding_unavailable"
    assert rows(repository, "SELECT * FROM verifications") == []


@pytest.mark.parametrize("one, other, same_subject, expected", [
    (CLAIM_250, CLAIM_500, True, True),
    (CLAIM_250, CLAIM_500, False, True),
    ("Retries are enabled.", "Retries are not enabled.", False, True),
    ("Money is rounded half to even.", "Money is rounded half to odd.", False, True),
    (CLAIM_250, CLAIM_250, True, False),
    (CLAIM_250, "The page has 3 buttons and a long explanation of the invoice.", False, False)])
def test_what_counts_as_a_contradiction(one: str, other: str, same_subject: bool, expected: bool) -> None:
    assert contradicts(one, other, same_subject=same_subject) is expected
    assert contradicts(other, one, same_subject=same_subject) is expected


def test_a_claim_about_the_future_is_not_in_effect_and_contradicts_nothing(repository: Repository, story: Story) -> None:
    now = story.found("PAY-101", "r1", claim())
    later = story.found("PAY-102", "r2", claim(CLAIM_500, path=CAPACITY, effective_at="2099-01-01T00:00:00Z"))
    assert [look(story, i)["status"] for i in (now, later)] == ["current", "uncertain"]


# -- verifications --------------------------------------------------------


def test_a_verification_counts_once_and_makes_no_origin(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    [stored] = repository.store.get_chunks_by_ids([item])
    seen = result(ask(story, item))["finding"]
    record = story.record(seen, "v1")
    with ThreadPoolExecutor(8) as pool:
        answers = list(pool.map(lambda n: repository.ok("verify_finding", {
            "task_handle": story.handles[READER], "record": record}, principal="harness-b", request_id=f"c{n}"), range(16)))
    assert sorted(a["status"] for a in answers) == ["accepted"] + ["duplicate"] * 15
    assert accept(story, item, "v2") == "duplicate"  # another name for the same check
    assert rows(repository, "SELECT COUNT(*) FROM verifications") == [(1,)]
    assert look(story, item)["origins"] == {"count": 1, "independence": "single"}
    [after] = repository.store.get_chunks_by_ids([item])
    assert (after.base_trust, after.scope, after.src) == (stored.base_trust, stored.scope, stored.src)
    told = story.record(seen, "v3", "unresolved")
    assert code(story.verify("say again", "", told, request_id="r-again")) == "verification_conflict"


def test_it_counts_for_the_run_that_checked_and_no_other(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    accept(story, item)
    assert look(story, item)["usable"] is True
    story.begin("PAY-204", "r10")
    seen = look(story, item, task=("PAY-204", "r10"))
    assert (seen["usable"], seen["verified"]) == (False, None)
    story.begin("PAY-204", "r9")  # the same run, after a crash of the harness
    assert look(story, item)["usable"] is True


OTHER = ("PAY-300", "r9")  # the same principal and the same run id, for another task


def test_another_task_with_the_same_run_id_inherits_nothing(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    accept(story, item)
    story.begin(*OTHER)
    for turn in ("t-1", "t-2"):
        seen = look(story, item, task=OTHER)
        assert (seen["status"], seen["usable"], seen["verified"]) == ("current", False, None)
        made = {"task_handle": story.handles[OTHER], "outcome": "success", "findings": [finding(derived_from=[item])]}
        assert repository.code("on_task_complete", made, principal="harness-b") == "items_outside_receipt"
        receipt = repository.ok("before_model_call", before(story.handles[OTHER], paths=[TOPICS], turn_id=turn),
                                principal="harness-b")
        assert receipt["finding_ids"] == [item]  # it is told that there is something to check
        repository.restart()
    # The record of the first task is no answer either, under its own name or as it was.
    record = story.record(result(ask(story, item, task=OTHER))["finding"], "v1", task=OTHER)
    assert code(story.verify("say", "", record, task=OTHER)) == "verification_conflict"
    assert code(story.verify("say", "", {**record, "task_id": READER[0]}, task=OTHER)) == "scope_conflict"
    assert look(story, item, task=OTHER)["verified"] is None
    # It has to check for itself.
    record["record_id"] = "v2"
    assert result(story.verify("say", "", record, task=OTHER))["status"] == "accepted"
    assert look(story, item, task=OTHER)["usable"] is look(story, item)["usable"] is True
    [waiting] = repository.review().waiting()
    assert repository.review().show(waiting["candidate_id"])["verifications"] == {"accepted": 2}


@pytest.mark.parametrize("retained", [False, True])
def test_each_task_keeps_its_own_decision(repository: Repository, story: Story, retained: bool) -> None:
    item = story.found("PAY-101", "r1", claim())
    assert accept(story, item) == "accepted"
    if retained:  # a ledger from before the task was a part of the key
        [(source, checked)] = json.loads(rows(repository, "SELECT checked_json FROM verifications")[0][0]).items()
        with sqlite3.connect(repository.ledger.path) as connection:
            connection.execute("UPDATE verifications SET basis=?",
                               (digest("verification-basis", item, [(source, checked)]),))
    repository.restart()
    story.begin(*OTHER)
    assert look(story, item, task=OTHER)["verified"] is None
    finding_record = result(ask(story, item, task=OTHER))["finding"]

    requests = iter(range(100))

    def say(record_id: str, decision: str, task: tuple[str, str]) -> dict[str, Any]:
        """The same request twice: the second one is answered with what the first one was."""
        record, request_id = story.record(finding_record, record_id, decision, task=task), f"say-{next(requests)}"
        one, two = (story.verify("say", "", record, task=task, request_id=request_id) for _ in range(2))
        assert one.get("result") == two.get("result") and one.get("error") == two.get("error")
        return one

    assert result(say("v2", "rejected", OTHER))["status"] == "accepted"
    repository.restart()
    for task, decision, other, record_id in ((READER, "accepted", "rejected", "v1"), (OTHER, "rejected", "accepted", "v2")):
        story.begin(*task)  # the same task again, after a crash of the harness
        assert look(story, item, task=task)["verified"] == decision
        assert result(say(record_id, decision, task))["status"] == "duplicate"  # delivered twice
        assert result(say(f"{record_id}-again", decision, task))["status"] == "duplicate"  # said twice
        assert code(say(f"{record_id}-other", other, task)) == "verification_conflict"
    assert look(story, item)["usable"] is False  # a rejection disputes it for everybody
    assert sorted(rows(repository, "SELECT task_id, run_id, decision FROM verifications")) == [
        ("PAY-204", "r9", "accepted"), ("PAY-300", "r9", "rejected")]


def test_neither_a_run_id_nor_a_decision_opens_a_scope(repository: Repository, story: Story) -> None:
    """Who may not read the task of the finding learns nothing: not with the run id of a reader, nor with a decision."""
    item = story.found("PAY-101", "r1", claim())
    accept(story, item)
    seen = result(ask(story, item))["finding"]

    def nothing(task: tuple[str, str], **who: Any) -> None:
        unknown = ask(story, "find_none", task=task, **who)
        assert code(unknown) == "finding_unavailable"
        assert ask(story, item, task=task, **who) == unknown
        for record_id in ("v1", "v2"):
            assert story.verify("ask", "", story.record(seen, record_id, task=task), task=task, **who) == unknown

    story.begin("PAY-900", READER[1], "limited")
    nothing(("PAY-900", READER[1]), principal="limited")
    # The same principal, task and run that accepted it, without the right to read its task.
    reconfigure(repository, 'agent_id = "harness-b"', 'agent_id = "harness-b"\npipelines = ["payments:PAY-204"]')
    nothing(READER)


def test_a_rejection_disputes_it_for_everybody(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    story.begin("PAY-300", "r10")
    accept(story, item, "v1", "rejected")
    seen = look(story, item, task=("PAY-300", "r10"))
    assert (seen["status"], seen["conflicts_with"], seen["usable"]) == ("unresolved", [], False)
    assert repository.review().show(rows(repository, "SELECT candidate_id FROM candidates")[0][0])["verifications"] == {
        "rejected": 1}


def test_the_origin_cannot_verify_itself_nor_what_became_of_it(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    [candidate] = [c["candidate_id"] for c in repository.review().waiting()]
    fact = repository.publish(CLAIM_250, candidate_id=candidate, evidence=[{"kind": "file", "ref": TOPICS}],
                              paths=[TOPICS], symbols=[])
    origin = ("PAY-105", "r1")
    story.begin(*origin, "harness-a")
    for name in (item, fact):
        seen = result(ask(story, name, task=origin, principal="harness-a"))["finding"]
        told = story.verify(f"say-{name}", "", story.record(seen, f"v-{name}", task=origin), task=origin,
                            principal="harness-a")
        assert code(told) == "not_independent"
    seen = result(ask(story, fact))["finding"]
    assert seen["payload"]["verification_method"] == "review" and "r1" != seen["payload"]["origin_run_id"]
    assert accept(story, fact) == "accepted"


def test_nobody_who_recorded_it_can_verify_it(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    assert story.found("PAY-101", "r2", claim()) == item  # the same words in the same task
    parent_run, child_run = ("PAY-101", "r2"), ("PAY-300", "r2")
    for task in (parent_run, child_run):
        story.begin(*task, "harness-a")
        record = story.record(result(ask(story, item))["finding"], f"v-{task[0]}", task=task)
        assert code(story.verify(f"say-{task[0]}", "", record, task=task, principal="harness-a")) == "not_independent"
        assert look(story, item, task=task, principal="harness-a")["usable"] is False
    accept(story, item)
    fact = publish_from(repository, derived(story, item), "Reading in parallel stops at 250 consumers.")
    story.begin(*child_run, "harness-a")
    record = story.record(result(ask(story, fact, task=child_run, principal="harness-a"))["finding"], "v-fact", task=child_run)
    assert code(story.verify("say-fact", "", record, task=child_run, principal="harness-a")) == "not_independent"


def test_a_finding_that_was_published_twice(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    one = publish_from(repository, item, "Partitions of the events topic: 250, set by hand.", paths=[TOPICS])
    assert story.found("PAY-101", "r2", claim()) == item
    two = publish_from(repository, item, "Operators size the events topic for 250 readers.", paths=[TOPICS],
                       distinct_from=[one])
    for run in ("r1", "r2"):
        task = ("PAY-400", run)
        story.begin(*task, "harness-a")
        for fact in (one, two):
            record = story.record(result(ask(story, fact, task=task, principal="harness-a"))["finding"],
                                  f"v-{run}-{fact}", task=task)
            told = story.verify(f"say-{run}-{fact}", "", record, task=task, principal="harness-a")
            assert code(told) == "not_independent"
    seen = look(story, item)  # a reviewer has put it in other words
    assert seen["status"] == "superseded" and seen["superseded_by"] in (one, two)
    repository.review().revoke(one)
    assert code(ask(story, item)) == "finding_unavailable"


def test_a_run_that_nobody_noted_ends_the_exchange(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    plain = story.found("PAY-102", "r1", finding())
    reconfigure(repository, "verified_findings = true", "verified_findings = false")
    repository.complete("PAY-102", finding())
    reconfigure(repository, "verified_findings = false", "verified_findings = true")
    assert look(story, item)["status"] == "current"
    assert code(ask(story, plain)) == "finding_unavailable"
    fact = publish_from(repository, plain, "Money is rounded once.", paths=["billing/rounding.py"])
    assert look(story, fact)["origins"] == {"count": 1, "independence": "unknown"}


def test_switched_off_a_revoked_fact_ends_what_it_always_ended(make: Callable[..., Repository]) -> None:
    repository = make(extra="")
    [note] = repository.complete("PAY-101", finding())
    fact = repository.publish(candidate_id=note["candidate_id"])
    handle = repository.start("PAY-101")["task_handle"]
    repository.ok("before_model_call", before(handle, required_item_ids=[fact]))
    told = {"task_handle": handle, "outcome": "success", "findings": [
        finding("Invoices are rounded by one service.", key="k", derived_from=[fact])]}
    [made] = repository.ok("on_task_complete", told)["findings"]
    other = repository.publish("One service rounds the invoices.", candidate_id=made["candidate_id"],
                               paths=["billing/service.py"], symbols=[], distinct_from=[fact])
    assert repository.review().revoke(fact) == []
    assert [i["item_id"] for i in repository.context("PAY-300", paths=["billing/service.py"])["items"]] == [other]


def test_recording_it_again_does_not_make_the_second_run_its_origin(make: Callable[..., Repository]) -> None:
    repository = make(extra="verified_findings = false\n" + SHARING.partition("\n")[2])
    plain = finding()
    [old] = repository.complete("PAY-101", plain)
    reconfigure(repository, "verified_findings = false", "verified_findings = true")
    story = Story(repository)
    story.begin(*READER)
    assert story.found("PAY-101", "r2", plain) == old["item_id"]
    assert code(ask(story, old["item_id"])) == "finding_unavailable"


def test_a_verification_is_about_the_files_as_they_were(tmp_path: Path) -> None:
    checkout = Checkout(tmp_path / "payments")
    one = checkout.commit(config__topics="250", docs__readme="a")
    two = checkout.commit(docs__readme="b")
    three = checkout.commit(config__topics="500")
    repository = Repository(checkout.root, extra=SHARING)
    story = Story(repository)
    told = repository.ok("on_task_start", start("PAY-101", run_id="r1", revision=one))
    item = repository.ok("on_task_complete", {
        "task_handle": told["task_handle"], "outcome": "success", "findings": [claim(path="config/topics", evidence=[
            {"kind": "file", "ref": "config/topics", "revision": one}])]})["findings"][0]["item_id"]
    told = repository.ok("on_task_start", start(READER[0], run_id=READER[1], revision=one), principal="harness-b")
    story.handles[READER] = told["task_handle"]
    seen = result(ask(story, item, revision=two))["finding"]
    record = story.record(seen, "v1")
    [checked] = record["payload"]["checked_revisions"]

    def say(revision: str, at: str, record_id: str = "v1") -> dict[str, Any]:
        payload = {**record["payload"], "checked_revisions": [{**checked, "revision": at}]}
        return repository.send("verify_finding", {"task_handle": story.handles[READER], "revision": revision, "record": {
            **record, "record_id": record_id, "payload": payload}}, principal="harness-b")

    assert code(say(two, three)) == "verification_outdated"  # looked at another file
    assert code(say(three, three)) == "verification_outdated"  # it is over there
    assert result(say(two, two))["status"] == "accepted"
    assert look(story, item, revision=one)["usable"] is look(story, item, revision=two)["usable"] is True
    seen = look(story, item, revision=three)
    assert (seen["status"], seen["usable"], seen["claim"]) == ("stale", False, None)
    assert look(story, item, revision=REV_3)["status"] == "uncertain"


@pytest.mark.parametrize("change, expected", [
    ({"kind": "outcome"}, "invalid_request"), ({"kind": "finding"}, "invalid_request"),
    ({"kind": "decision"}, "invalid_request"), ({"kind": "not_a_kind"}, "unsupported_record"),
    ({"schema_version": 2}, "unsupported_record"),
    ({"project_id": "x"}, "scope_conflict"), ({"task_id": "PAY-1"}, "scope_conflict"),
    ({"pipeline_id": "payments:PAY-1"}, "scope_conflict"), ({"occurred_at": "yesterday"}, "invalid_request")])
def test_a_record_that_does_not_belong_here(
        repository: Repository, story: Story, change: dict[str, Any], expected: str) -> None:
    item = story.found("PAY-101", "r1", claim())
    record = {**story.record(result(ask(story, item))["finding"], "v1"), **change}
    answer = story.verify("say", "", record)
    assert code(answer) == expected and "yesterday" not in json.dumps(answer)
    assert rows(repository, "SELECT COUNT(*) FROM verifications") == [(0,)]


# -- outages --------------------------------------------------------------


def test_an_outage_is_no_answer_about_a_finding(
        repository: Repository, story: Story, monkeypatch: pytest.MonkeyPatch) -> None:
    item = story.found("PAY-101", "r1", claim())
    accept(story, item)
    record = story.record(result(ask(story, item))["finding"], "v9")

    def broken(*_: Any, **__: Any) -> Any:
        raise sqlite3.OperationalError("disk I/O error at /secret/path")

    monkeypatch.setattr(type(repository.service.knowledge), "_guard", broken)
    for answer in (ask(story, item), story.verify("say", "", record)):
        assert code(answer) == "memory_unavailable" and "secret" not in json.dumps(answer)


@pytest.mark.parametrize("error", [sqlite3.OperationalError("locked"), LifecycleError("memory_unavailable")])
def test_an_outage_of_the_hint_does_not_cost_the_context(
        repository: Repository, monkeypatch: pytest.MonkeyPatch, error: Exception) -> None:
    fact = repository.publish(mandatory=True)

    def broken(*_: Any, **__: Any) -> Any:
        raise error

    findings = repository.service.knowledge.findings
    monkeypatch.setattr(type(findings), "offers", broken)
    receipt = repository.context()
    assert ([i["item_id"] for i in receipt["items"]], receipt["status"], receipt["finding_ids"]) == ([fact], "ready", [])


def test_a_read_that_ends_after_its_time_changes_no_receipt(
        repository: Repository, monkeypatch: pytest.MonkeyPatch) -> None:
    repository.publish()
    service, late = repository.service, []
    bounded = service.bounded

    def too_slow(work: Callable[[], Any]) -> Any:
        if work.__name__ != "read":
            return bounded(work)
        late.append(work)
        raise LifecycleError("memory_unavailable") from TimeoutError()

    decide = service._require_optional

    def meanwhile(*args: Any) -> str:
        late.pop()()  # it ends just now
        return decide(*args)

    monkeypatch.setattr(service, "bounded", too_slow)
    monkeypatch.setattr(service, "_require_optional", meanwhile)
    receipt = repository.context()
    assert (receipt["status"], receipt["items"], receipt["context"]) == ("degraded", [], "")


# -- receipts -------------------------------------------------------------


def test_a_receipt_names_findings_and_never_shows_them(repository: Repository, story: Story) -> None:
    mine = story.found("PAY-204", "r8", claim("The events topic is compacted.", key="mine"), principal="harness-b")
    items = [story.found(f"PAY-{110 + n}", f"r{n}", claim(text, subject=None)) for n, text in enumerate((
        "Consumer groups commit by hand.", "Old segments go to cold storage at night.", "A producer has to set a key.",
        "Billing is the only writer.", "The schema registry checks every message.", "Lag is watched by the platform team.",
        "Replays need a ticket."))]
    asked = before(story.handles[READER], paths=[TOPICS])

    def receipt(**changes: Any) -> dict[str, Any]:
        return repository.ok("before_model_call", {**asked, **changes}, principal="harness-b", request_id=changes.pop(
            "turn_id", "q1"))

    first = receipt()
    assert len(first["finding_ids"]) == MAX_OFFERS and set(first["finding_ids"]) <= set(items)
    assert mine not in first["finding_ids"] and "Consumer groups" not in json.dumps(first)
    one, two, *_ = first["finding_ids"]
    repository.review().revoke(one)
    assert receipt()["finding_ids"] == first["finding_ids"][1:]  # the replay
    accept(story, two)
    assert not {one, two} & set(receipt(turn_id="t-2")["finding_ids"])
    assert receipt(turn_id="t-3", paths=["docs/unrelated.md"], text="x")["finding_ids"] == []


# -- the hosts ------------------------------------------------------------


def test_the_sdk_goes_the_whole_way(repository: Repository, monkeypatch: pytest.MonkeyPatch) -> None:
    # Time goes on between a verification and its repetition.
    seconds = iter(range(60))
    monkeypatch.setattr("ncp.lifecycle.sdk._now", lambda: f"2026-12-30T10:00:{next(seconds):02}Z")
    a = RepositoryMemory.open(repository.root, principal="harness-a", host="a")
    b = RepositoryMemory.open(repository.root, principal="harness-b", host="b")
    with a.task(repo="payments", revision=REV_1, task_id="PAY-101", run_id="r1") as task:
        task.record(CLAIM_250, key="k", subject=SUBJECT, paths=[TOPICS], evidence=[{"kind": "file", "ref": TOPICS}],
                    effective_at="2026-06-01T00:00:00Z")
    assert task.result is not None
    [found] = task.result["findings"]
    with b.task(repo="payments", revision=REV_1, task_id="PAY-204") as task:
        seen = task.resolve(found["item_id"])
        assert (seen["finding"]["payload"]["claim"], seen["usable"]) == (CLAIM_250, False)
        told = [task.verify(seen["finding"], "accepted", reason="source_read", evidence_refs=["c1"], record_id="v1")
                for _ in range(2)]
        told += [task.verify(seen["finding"], "accepted", reason="source_read", evidence_refs=["c1"])]
        assert [answer["status"] for answer in told] == ["accepted", "duplicate", "duplicate"]
        assert task.resolve(found["item_id"])["usable"] is True
        with pytest.raises(LifecycleError, match="finding_unavailable"):
            task.resolve("find_none")


def test_mcp_lists_the_events_only_if_they_are_there(repository: Repository) -> None:
    [tool] = [t for t in server.tools_for_config(repository.config) if t["name"] == "ncp_lifecycle"]
    assert tool["inputSchema"]["properties"]["event"]["enum"] == list(contract.EVENTS)  # type: ignore[index]
    handler = server.make_handlers(repository.store, config=repository.config)["ncp_lifecycle"]
    answer = handler({"version": "1.0", "event": "on_task_start", "request_id": "m1", "payload": start(run_id="r1")})
    told = answer if isinstance(answer, dict) else json.loads(answer)
    assert told["result"]["capabilities"]["findings"]["finding"] == 1


def test_a_reviewer_ends_only_what_they_may_see(repository: Repository, story: Story) -> None:
    item = story.found("PAY-101", "r1", claim())
    review = repository.review()
    review._may_see = lambda about: False  # type: ignore[method-assign]
    with pytest.raises(ReviewRefused, match="no such fact"):
        review.revoke(item)
    assert look(story, item)["status"] == "current"


def test_a_fact_cannot_be_dated_in_the_future(repository: Repository) -> None:
    with pytest.raises(ReviewRefused, match="future"):
        repository.publish(effective_at="2099-01-01T00:00:00Z")
