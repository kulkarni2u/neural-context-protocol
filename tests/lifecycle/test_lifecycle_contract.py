"""The contract alone, with no memory behind it."""

from __future__ import annotations

import json
import sqlite3
import stat
import threading
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import pytest

from lifecycle_helpers import REV_1, REV_2, Repository, after, before, start
from ncp.config import load_config
from ncp.lifecycle import ERROR_CODES, Ledger, LifecycleError, LifecycleService, bind_repository, build_schema, published
from ncp.lifecycle.contract import EVENTS, RESULTS
from ncp.lifecycle.ledger import MIGRATIONS
from ncp.lifecycle.setup import set_up
from ncp.lifecycle.source import NoKnowledge, Selected, SelectedItem
from ncp.stores.sqlite import SQLiteStore


def rows(repository: Repository) -> dict[str, int]:
    with sqlite3.connect(repository.ledger.path) as connection:
        return {t: connection.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                for t in ("tasks", "requests", "receipts", "receipt_items")}


class Fixed(NoKnowledge):
    """Always the same item. ``shown`` is whether it may be shown again."""

    available = True

    def __init__(self) -> None:
        super().__init__("payments")
        self.shown, self.mandatory, self.selections, self.recorded = True, False, 0, 0
        self.select_with: Callable[[], None] = lambda: None

    def has_mandatory(self) -> bool:
        return self.mandatory

    def select(self, task: Any, asked: Any, *, budget: int) -> Selected:
        self.selections += 1
        self.select_with()
        item = SelectedItem("fact-1", "v1", "global", False, ("path_match",), 9, "ROUND_HALF_EVEN", (
            {"evidence_id": "ev-1", "kind": "test", "ref": "tests/t.py::t", "revision": REV_1},))
        return Selected("ROUND_HALF_EVEN", 9, budget, (item,), {"stale": 1})

    def still_shown(self, task: Any, revision: str, items: Mapping[str, str]) -> bool:
        return self.shown

    def record_turn(self, task: Any, receipt: Any, told: Any) -> str | None:
        self.recorded += 1
        return "turn-1"


@pytest.fixture
def repository(tmp_path: Path) -> Repository:
    return Repository(tmp_path / "payments")


@pytest.fixture
def fixed(repository: Repository) -> Fixed:
    knowledge = Fixed()
    repository.service = repository.open(knowledge=knowledge)
    return knowledge


# -- the published schema -------------------------------------------------


def test_the_shipped_schema_is_the_one_the_code_enforces() -> None:
    assert published("v1.json") == build_schema()


def test_the_examples_fit_the_schema_and_the_code() -> None:
    jsonschema = pytest.importorskip("jsonschema")
    schema, examples = published("v1.json"), published("examples.v1.json")
    jsonschema.Draft202012Validator.check_schema(schema)

    def valid(name: str, value: object) -> bool:
        return jsonschema.Draft202012Validator({**schema, "oneOf": [{"$ref": f"#/$defs/{name}"}]}).is_valid(value)

    seen = set()
    for exchange in examples["exchanges"]:
        request, response = exchange["request"], exchange["response"]
        assert valid("Request", request) and valid("Response", response), exchange["name"]
        EVENTS[request["event"]].model_validate(request["payload"])
        if response["status"] == "ok":
            RESULTS[request["event"]].model_validate_json(json.dumps(response["result"]))
        else:
            kind = ERROR_CODES[response["error"]["code"]]
            assert (kind.retryable, kind.blocks_dispatch) == (
                response["error"]["retryable"], response["error"]["blocks_dispatch"])
        seen.add(request["event"])
    assert seen == set(EVENTS)


def test_the_documentation_lists_every_error_code() -> None:
    text = (Path(__file__).parents[2] / "docs" / "lifecycle" / "README.md").read_text()
    for code, kind in ERROR_CODES.items():
        yes = ["yes" if value else "" for value in (kind.retryable, kind.blocks_dispatch)]
        assert f"| `{code}` | {yes[0]} | {yes[1]} | {kind.meaning} |" in text


@pytest.mark.parametrize("example", published("examples.v1.json")["invalid"], ids=lambda e: e["name"])
def test_the_invalid_examples_are_refused_and_nothing_is_kept(repository: Repository, example: dict[str, Any]) -> None:
    response = repository.service.handle(example["request"])
    assert response["error"]["code"] == example["code"]
    assert response["request_id"] == example["request"]["request_id"]
    assert set(rows(repository).values()) == {0}


@pytest.mark.parametrize("version", ["2.0", "0.9", "1", "", "1.0 ", "01.0x", None, 1.0])
def test_another_major_version_is_refused_before_anything_else(repository: Repository, version: Any) -> None:
    response = repository.service.handle({"version": version, "nonsense": True, "request_id": "r"})
    assert response["error"]["code"] == "unsupported_version"
    assert set(rows(repository).values()) == {0}


def test_a_later_minor_version_is_understood(repository: Repository) -> None:
    assert repository.send("on_task_start", start(), version="1.7")["status"] == "ok"


@pytest.mark.parametrize("request_", [None, [], "x", {}, {"version": "1.0"},
                                      {"version": "1.0", "event": "on_task_start", "request_id": 7, "payload": {}},
                                      {"version": "1.0", "event": ["x"], "request_id": "r", "payload": {}}])
def test_anything_that_is_not_a_request_gets_a_typed_answer(repository: Repository, request_: Any) -> None:
    response = repository.service.handle(request_)
    assert response["status"] == "error" and response["error"]["code"] in ERROR_CODES


def test_a_refusal_does_not_repeat_what_was_sent(repository: Repository) -> None:
    response = repository.send("on_task_start", {**start(), "sk-secret-value": "sk-secret-value"})
    assert "sk-secret-value" not in json.dumps(response)


# -- the binding ----------------------------------------------------------


def test_a_task_starts_on_the_bound_repository(repository: Repository) -> None:
    task = repository.start("PAY-101")
    assert (task["pipeline_id"], task["principal"], task["repository_id"]) == (
        "payments:PAY-101", "harness-a", "payments")
    assert task["capabilities"] == {
        "delivery": "automatic", "report_delivery": True, "knowledge": True, "repository_change": False}


def test_a_host_that_cannot_change_its_input_gets_manual_delivery(repository: Repository) -> None:
    task = repository.start(modify_input=False)
    assert task["capabilities"]["delivery"] == "manual"
    assert repository.ok("before_model_call", before(task["task_handle"]))["delivery"] == "manual"


def test_an_issue_key_or_a_folder_does_not_name_a_repository(repository: Repository, tmp_path: Path) -> None:
    assert repository.code("on_task_start", start(repository_id="ledgerly")) == "repository_mismatch"
    (tmp_path / "other" / "payments" / ".ncp").mkdir(parents=True)
    workspace = str(tmp_path / "other" / "payments")
    assert repository.code("on_task_start", start(workspace=workspace)) == "ambiguous_binding"
    assert repository.send("on_task_start", start(workspace=str(repository.root)))["status"] == "ok"


def test_two_repositories_cannot_share_a_store(repository: Repository, tmp_path: Path) -> None:
    other = Repository(tmp_path / "other", repository_id="other")
    with pytest.raises(LifecycleError, match="ambiguous_binding"):
        bind_repository(other.ledger, other.config, repository.store, by="operator", replace=True)
    other.service = LifecycleService(other.config, repository.store)
    assert other.code("on_task_start", start(repository_id="other")) == "ambiguous_binding"


def test_a_project_that_moved_is_ambiguous_until_it_is_bound_again(repository: Repository, tmp_path: Path) -> None:
    repository.root.rename(tmp_path / "moved")
    config = load_config(cwd=tmp_path / "moved")
    store = SQLiteStore(config.store_path)
    ledger = Ledger(tmp_path / "moved" / config.lifecycle.ledger)
    request = {"version": "1.0", "event": "on_task_start", "request_id": "r", "payload": start()}
    assert LifecycleService(config, store).handle(request)["error"]["code"] == "ambiguous_binding"
    with pytest.raises(LifecycleError, match="ambiguous_binding"):
        bind_repository(ledger, config, store, by="operator")
    assert set(set_up(config, store, reviewer="rita", replace=True).values()) == {True, False}
    assert not any(set_up(config, store, reviewer="rita").values())
    assert LifecycleService(config, store).handle(request)["status"] == "ok"


def test_an_unbound_project_is_refused_and_no_file_appears(tmp_path: Path) -> None:
    repository = Repository(tmp_path / "p", bind=False)
    assert repository.code("on_task_start", start()) == "repository_unbound"
    assert not repository.ledger.path.exists()


def test_a_process_without_an_identity_is_refused(repository: Repository) -> None:
    repository.service.principal = None
    assert repository.code("on_task_start", start()) == "access_denied"


def test_a_task_belongs_to_the_principal_that_started_it(repository: Repository) -> None:
    handle = repository.start(principal="harness-a")["task_handle"]
    assert repository.code("before_model_call", before(handle), principal="harness-b") == "unknown_task"
    assert repository.code("on_task_complete", {"task_handle": handle, "outcome": "success"},
                           principal="harness-b") == "unknown_task"


# -- repeated requests ----------------------------------------------------


def test_a_repeated_request_gets_the_first_answer(repository: Repository) -> None:
    first = repository.send("on_task_start", start(), request_id="r-1")
    again = repository.send("on_task_start", start(), request_id="r-1")
    assert again == {**first, "replayed": True} and first["replayed"] is False
    assert rows(repository)["tasks"] == 1


def test_a_request_id_cannot_be_used_for_another_payload(repository: Repository) -> None:
    repository.send("on_task_start", start(), request_id="r-1")
    assert repository.code("on_task_start", start("PAY-102"), request_id="r-1") == "idempotency_conflict"
    # Another principal or another event has request ids of its own.
    assert repository.send("on_task_start", start("PAY-102"), request_id="r-1", principal="harness-b")["status"] == "ok"


def test_a_refused_request_may_be_corrected_under_its_id(repository: Repository) -> None:
    handle = repository.start()["task_handle"]
    receipt = repository.ok("before_model_call", before(handle))["receipt_id"]
    wrong = after(handle, receipt, delivered_ids=["x"])
    assert repository.code("after_model_call", wrong, request_id="r-9") == "items_outside_receipt"
    assert repository.send("after_model_call", after(handle, receipt), request_id="r-9")["status"] == "ok"


def test_the_same_request_at_the_same_time_has_one_effect(repository: Repository, fixed: Fixed) -> None:
    handle = repository.start()["task_handle"]
    barrier = threading.Barrier(6)
    found: list[dict[str, Any]] = []

    def send() -> None:
        barrier.wait()
        found.append(repository.send("before_model_call", before(handle), request_id="same"))

    threads = [threading.Thread(target=send) for _ in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len({response["result"]["receipt_id"] for response in found}) == 1 and len(found) == 6
    assert rows(repository)["receipts"] == 1


# -- attempts and receipts ------------------------------------------------


def test_a_receipt_names_its_items_and_evidence(repository: Repository, fixed: Fixed) -> None:
    receipt = repository.ok("before_model_call", before(repository.start()["task_handle"]))
    assert (receipt["status"], receipt["reason"], receipt["withheld"]) == ("ready", None, {"stale": 1})
    assert [item["item_id"] for item in receipt["items"]] == ["fact-1"]
    assert receipt["evidence"][0]["evidence_id"] == "ev-1" == receipt["items"][0]["evidence_ids"][0]


def test_a_retry_needs_a_new_attempt(repository: Repository, fixed: Fixed) -> None:
    handle = repository.start()["task_handle"]
    first = repository.ok("before_model_call", before(handle))["receipt_id"]
    assert repository.code("before_model_call", before(handle)) == "attempt_conflict"
    second = repository.ok("before_model_call", before(handle, attempt_id="a-2"))["receipt_id"]
    assert first != second
    assert repository.code("after_model_call", after(handle, first, attempt_id="a-2")) == "unknown_receipt"
    repository.ok("after_model_call", after(handle, first, outcome="failure", dispatch="unknown", delivered_ids=None))
    repository.ok("after_model_call", after(handle, second, attempt_id="a-2"))
    assert repository.code("after_model_call", after(handle, second, attempt_id="a-2")) == "receipt_closed"


@pytest.mark.parametrize("changes", [
    {"delivered_ids": ["fact-2"]}, {"delivered_ids": ["fact-1"], "used_ids": ["fact-2"]},
    {"delivered_ids": [], "used_ids": ["fact-1"]}, {"delivered_ids": [], "verified_ids": ["fact-1"]},
    {"delivered_ids": None, "used_ids": ["fact-2"]}])
def test_claims_outside_the_receipt_are_refused(repository: Repository, fixed: Fixed, changes: dict[str, Any]) -> None:
    handle = repository.start()["task_handle"]
    receipt = repository.ok("before_model_call", before(handle))["receipt_id"]
    assert repository.code("after_model_call", after(handle, receipt, **changes)) == "items_outside_receipt"
    assert fixed.recorded == 0


@pytest.mark.parametrize(("used", "kept"), [(None, None), ([], "[]"), (["fact-1"], '["fact-1"]')])
def test_unknown_use_is_not_the_same_as_no_use(repository: Repository, fixed: Fixed, used: Any, kept: Any) -> None:
    handle = repository.start()["task_handle"]
    receipt = repository.ok("before_model_call", before(handle))["receipt_id"]
    repository.ok("after_model_call", after(handle, receipt, delivered_ids=["fact-1"], used_ids=used))
    with sqlite3.connect(repository.ledger.path) as connection:
        assert connection.execute("SELECT used_json, delivered_json FROM receipts").fetchone() == (kept, '["fact-1"]')


def test_what_was_cut_off_on_the_way_is_named(repository: Repository, fixed: Fixed) -> None:
    handle = repository.start()["task_handle"]
    receipt = repository.ok("before_model_call", before(handle))["receipt_id"]
    closed = repository.ok("after_model_call", after(handle, receipt, delivered_ids=[]))
    assert (closed["delivered"], closed["omitted_ids"]) == (0, ["fact-1"])


def test_a_call_that_was_not_sent_has_no_success(repository: Repository) -> None:
    handle = repository.start()["task_handle"]
    receipt = repository.ok("before_model_call", before(handle))["receipt_id"]
    assert repository.code("after_model_call", after(handle, receipt, dispatch="not_sent")) == "invalid_request"


def test_completing_a_task_closes_it_and_its_open_attempts(repository: Repository) -> None:
    handle = repository.start()["task_handle"]
    receipt = repository.ok("before_model_call", before(handle))["receipt_id"]
    closed = repository.ok("on_task_complete", {"task_handle": handle, "outcome": "failure"})
    assert closed["abandoned_receipts"] == 1
    assert repository.code("before_model_call", before(handle, attempt_id="a-2")) == "task_closed"
    assert repository.code("after_model_call", after(handle, receipt)) == "receipt_closed"
    assert repository.code("on_task_complete", {"task_handle": handle, "outcome": "failure"}) == "task_closed"


def test_without_memory_nothing_is_offered_and_nothing_is_pretended(repository: Repository) -> None:
    repository.service = repository.open(knowledge=NoKnowledge("payments"))
    handle = repository.start()["task_handle"]
    receipt = repository.ok("before_model_call", before(handle))
    assert (receipt["status"], receipt["reason"], receipt["context"], receipt["items"]) == (
        "empty", "no_knowledge", "", [])
    assert repository.code("before_model_call", before(handle, attempt_id="b", required_item_ids=["x"])) == (
        "mandatory_unavailable")
    finding = {"key": "k", "text": "t"}
    assert repository.code("on_task_complete", {"task_handle": handle, "outcome": "success", "findings": [finding]}) \
        == "capability_unavailable"
    change = {"repository_id": "payments", "old_revision": REV_1, "new_revision": REV_2, "affected_paths": None}
    assert repository.code("on_repository_change", change) == "capability_unavailable"


# -- a context that is asked for again ------------------------------------


def test_the_same_context_comes_back_only_while_it_may_be_shown(repository: Repository, fixed: Fixed) -> None:
    handle = repository.start()["task_handle"]
    first = repository.send("before_model_call", before(handle), request_id="r-1")
    assert repository.send("before_model_call", before(handle), request_id="r-1") == {**first, "replayed": True}
    assert fixed.selections == 1
    fixed.shown = False
    assert repository.code("before_model_call", before(handle), request_id="r-1") == "replay_unavailable"
    fixed.shown = True  # the text is gone from this process, too
    assert repository.code("before_model_call", before(handle), request_id="r-1") == "replay_unavailable"


def test_the_ledger_has_no_text(repository: Repository, fixed: Fixed) -> None:
    handle = repository.start()["task_handle"]
    receipt = repository.ok("before_model_call", before(handle, text="a very private question"))["receipt_id"]
    repository.ok("after_model_call", after(handle, receipt, summary="a very private answer"))
    data = b"".join(p.read_bytes() for p in repository.root.glob(".ncp/lifecycle.db*"))
    assert b"private" not in data and b"ROUND_HALF_EVEN" not in data
    # After a restart the text is not available. That is said, instead of selecting anew under an old receipt.
    repository.service = repository.open(knowledge=fixed)
    repository.ok("before_model_call", before(handle, attempt_id="a-2"), request_id="again")
    repository.service = repository.open(knowledge=fixed)
    assert repository.code("before_model_call", before(handle, attempt_id="a-2"), request_id="again") == (
        "replay_unavailable")


# -- outages --------------------------------------------------------------


def fail() -> None:
    raise sqlite3.OperationalError("disk I/O error at /secret/place")


def test_an_optional_outage_is_visible_and_empty(repository: Repository, fixed: Fixed) -> None:
    handle = repository.start()["task_handle"]
    fixed.select_with = fail
    receipt = repository.ok("before_model_call", before(handle))
    assert (receipt["status"], receipt["reason"], receipt["context"], receipt["items"]) == ("degraded", "outage", "", [])
    assert receipt["receipt_id"] is not None  # the ledger still works, so the attempt can be reported


def test_a_slow_store_is_not_waited_for(tmp_path: Path) -> None:
    repository = Repository(tmp_path / "p", extra="timeout_ms = 60\n")
    knowledge = Fixed()
    repository.service = repository.open(knowledge=knowledge)
    handle = repository.start()["task_handle"]
    release = threading.Event()
    knowledge.select_with = lambda: release.wait(20) and None
    try:
        for attempt in range(10):  # more than may hang at the same time
            receipt = repository.ok("before_model_call", before(handle, attempt_id=f"a-{attempt}"))
            assert (receipt["status"], receipt["reason"]) == ("degraded", "timeout" if attempt < 8 else "outage")
    finally:
        release.set()


def test_an_outage_blocks_when_something_is_mandatory(repository: Repository, fixed: Fixed) -> None:
    handle = repository.start()["task_handle"]
    fixed.select_with = fail
    response = repository.send("before_model_call", before(handle, required_item_ids=["fact-1"]))
    assert response["error"]["code"] == "mandatory_unavailable" and response["error"]["blocks_dispatch"] is True
    fixed.mandatory = True
    handle = repository.start("PAY-102")["task_handle"]
    assert repository.code("before_model_call", before(handle)) == "mandatory_unavailable"


def test_a_ledger_that_can_only_be_read_degrades_too(repository: Repository) -> None:
    handle = repository.start()["task_handle"]
    repository.service.ledger._lock_wait = 0.05
    with sqlite3.connect(repository.ledger.path, isolation_level=None) as other:
        other.execute("BEGIN IMMEDIATE")
        receipt = repository.ok("before_model_call", before(handle))
        other.execute("ROLLBACK")
    assert (receipt["status"], receipt["receipt_id"], receipt["context"]) == ("degraded", None, "")


def test_a_ledger_that_cannot_be_read_blocks(repository: Repository) -> None:
    handle = repository.start()["task_handle"]
    repository.ledger.path.write_bytes(b"not a database, at all" * 100)
    response = repository.send("before_model_call", before(handle))
    assert response["error"]["code"] == "mandatory_unavailable" and response["error"]["blocks_dispatch"] is True
    assert repository.code("on_task_start", start("PAY-102")) == "mandatory_unavailable"
    assert repository.code("on_task_complete", {"task_handle": handle, "outcome": "success"}) == "memory_unavailable"


def test_a_defect_is_not_reported_as_an_outage(
    repository: Repository, fixed: Fixed, caplog: pytest.LogCaptureFixture,
) -> None:
    handle = repository.start()["task_handle"]

    def defect() -> None:
        raise ValueError("private text")

    fixed.select_with = defect
    response = repository.send("before_model_call", before(handle), request_id="r-1")
    assert response["error"]["code"] == "internal_error"
    assert "private text" not in json.dumps(response) + caplog.text
    fixed.select_with = lambda: None
    assert repository.send("before_model_call", before(handle), request_id="r-1")["status"] == "ok"


# -- the file -------------------------------------------------------------


def test_the_ledger_is_for_its_owner_only(repository: Repository) -> None:
    assert stat.S_IMODE(repository.ledger.path.stat().st_mode) == 0o600


def test_an_older_ledger_is_migrated_with_its_rows(repository: Repository) -> None:
    repository.start()
    newer = (*MIGRATIONS, (99, ("ALTER TABLE tasks ADD COLUMN extra TEXT",)))
    ledger = Ledger(repository.ledger.path, migrations=newer)
    assert ledger.counts()["schema_version"] == 99 and ledger.counts()["tasks"] == {"open": 1}
    # The older package then refuses the file instead of guessing what is in it.
    with pytest.raises(LifecycleError, match="newer package"):
        Ledger(repository.ledger.path).counts()


def test_a_migration_that_fails_leaves_the_old_file(repository: Repository) -> None:
    broken = (*MIGRATIONS, (99, ("ALTER TABLE tasks ADD COLUMN extra TEXT", "CREATE NONSENSE")))
    with pytest.raises(LifecycleError, match="memory_unavailable"):
        Ledger(repository.ledger.path, migrations=broken).counts()
    assert Ledger(repository.ledger.path).counts()["schema_version"] == MIGRATIONS[-1][0]


def test_a_file_of_another_kind_is_left_alone(tmp_path: Path) -> None:
    path = tmp_path / "other.db"
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE theirs (x)")
    with pytest.raises((LifecycleError, sqlite3.Error)):
        Ledger(path, create=True)
    with sqlite3.connect(path) as connection:
        assert [r[0] for r in connection.execute("SELECT name FROM sqlite_master")] == ["theirs"]


def test_old_closed_tasks_are_dropped(repository: Repository) -> None:
    old = repository.start("PAY-1")["task_handle"]
    repository.ok("before_model_call", before(old))
    repository.ok("on_task_complete", {"task_handle": old, "outcome": "success"})
    still_open = repository.start("PAY-2")["task_handle"]
    with sqlite3.connect(repository.ledger.path) as connection:
        connection.execute("UPDATE tasks SET created_at=1, closed_at=1 WHERE handle=?", (old,))
        connection.execute("UPDATE tasks SET created_at=1 WHERE handle=?", (still_open,))
    repository.start("PAY-3")
    assert rows(repository)["tasks"] == 2 and rows(repository)["receipts"] == 0


# -- switched off ---------------------------------------------------------


def test_switched_off_it_is_not_there(tmp_path: Path) -> None:
    config = load_config(cwd=tmp_path)
    assert config.lifecycle.enabled is False and "lifecycle" not in config.values
    with pytest.raises(LifecycleError, match="lifecycle_disabled"):
        LifecycleService(config, SQLiteStore(config.store_path))
    assert not (tmp_path / ".ncp" / "lifecycle.db").exists()


@pytest.mark.parametrize("text", ["enabled = true", 'enabled = true\nrepository_id = "a b"', "enabledd = true"])
def test_a_half_written_section_does_not_pass_for_off(tmp_path: Path, text: str) -> None:
    (tmp_path / ".ncp").mkdir()
    (tmp_path / ".ncp" / "config.toml").write_text(f"[lifecycle]\n{text}\n")
    with pytest.raises(ValueError):
        load_config(cwd=tmp_path)
