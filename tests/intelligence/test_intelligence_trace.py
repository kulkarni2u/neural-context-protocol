"""``ncp_get_context`` with ``trace``, and without it."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from ncp.config import NCPConfig, load_config
from ncp.intelligence import parse_record
from ncp.intelligence.tracing import ledger_for
from ncp.mcp import server
from ncp.principals import CAP_RECORD_OUTCOME, AuthorizationError, Principal, ToolAuthorizer
from ncp.stores.sqlite import SQLiteStore
from ncp.tokens import estimate_tokens
from ncp.types import SubconsciousChunk, Whisper

PIPE = "pr-review"
ASK: dict[str, Any] = {
    "agent_id": "reviewer", "role": "review", "owns": [], "must_not": [], "task": "retry_patch",
    "slot": "patch", "intent": "review", "pipeline_id": PIPE,
}
TRACE = {"task_id": "t1", "run_id": "r1", "task_class": "pr_review.small"}
ON = '[intelligence]\nenabled = true\nworkspace_id = "w1"\nproject_id = "demo"\n'
CANDIDATE = ON + "candidate_enabled = true\nmin_samples = 3\n"


def _config(folder: Path, text: str) -> NCPConfig:
    (folder / ".ncp").mkdir(parents=True, exist_ok=True)
    (folder / ".ncp" / "config.toml").write_text(text)
    return load_config(cwd=folder)


class Project:
    def __init__(self, folder: Path, text: str = ON, *, chunks: int = 8) -> None:
        self.config = _config(folder, text)
        self.store = SQLiteStore(folder / "ncp.db")
        for n in range(chunks):
            self.write(f"f{n}")
        self.tools = {str(t["name"]): t for t in server.tools_for_config(self.config)}
        self.handlers = server.make_handlers(self.store, config=self.config)

    def write(self, chunk_id: str, words: int = 40, **fields: Any) -> None:
        self.store.write(SubconsciousChunk(**{
            "chunk_id": chunk_id, "layer": "semantic", "src": "tool_result", "pipeline_id": PIPE,
            "content": " ".join(["retry patch", *(f"{chunk_id}w{i}" for i in range(words))]), **fields}))

    def ask(self, trace: dict[str, Any] | None = None, **args: Any) -> Any:
        if trace is not None:
            args["trace"] = {**TRACE, **trace}
        return self.handlers["ncp_get_context"]({**ASK, **args})

    def report(self, retrieval: dict[str, Any], **payload: Any) -> Any:
        told = {
            "retrieval_ids": [retrieval["record_id"]], "task_class": "pr_review.small",
            "variant": retrieval["payload"]["variant"], "attempt_id": "a1", "result": "success", "used_ids": [],
            "verified_ids": [], "retries": 0, "corrections": 0, "elapsed_ms": 5, "usage": {"mode": "unavailable"},
            **payload}
        scope = {k: retrieval[k] for k in (
            "workspace_id", "project_id", "pipeline_id", "task_id", "run_id", "occurred_at", "schema_version")}
        return self.handlers["ncp_intelligence_report"]({"pipeline_id": PIPE, "record": {
            **scope, "kind": "outcome", "record_id": f"o-{retrieval['record_id']}", "payload": told}})


def _ids(record: dict[str, Any], required: bool | None = None) -> list[str]:
    return [i["item_id"] for i in record["payload"]["items"] if required is None or i["required"] is required]


def _stable(answer: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in answer.items() if k not in ("retrieval", "recommendation")}


# -- off, and clients that do not know it --------------------------------------


def test_nothing_changes_while_it_is_off(tmp_path: Path) -> None:
    plain, off = Project(tmp_path / "a", ""), Project(tmp_path / "b", ON.replace("true", "false"))
    assert json.dumps(list(plain.tools.values())) == json.dumps(list(off.tools.values()))
    assert "trace" not in plain.tools["ncp_get_context"]["inputSchema"]["properties"]
    assert "ncp_intelligence_report" not in {*plain.tools, *plain.handlers}
    assert plain.ask() == off.ask()
    for project in (plain, off):
        with pytest.raises(ValueError, match=r"\[intelligence\]"):
            project.ask({})
        assert not ledger_for(project.config).path.exists()


@pytest.mark.parametrize("args", [
    {}, {"compact": True}, {"max_tokens": 200}, {"response_max_tokens": 500}, {"session_id": "s", "delta": True}])
def test_a_client_without_trace_gets_the_answer_it_always_got(tmp_path: Path, args: dict[str, Any]) -> None:
    off, on = Project(tmp_path / "a", ""), Project(tmp_path / "b", CANDIDATE)
    for _ in range(2):  # cold, then warm
        assert json.dumps(on.ask(**args)) == json.dumps(off.ask(**args))
    assert not ledger_for(on.config).path.exists()


@pytest.mark.parametrize("args", [{}, {"max_tokens": 200}, {"session_id": "s", "delta": True}, {"compact": True}])
def test_a_plain_trace_changes_no_context(tmp_path: Path, args: dict[str, Any]) -> None:
    off, on = Project(tmp_path / "a", ""), Project(tmp_path / "b")
    for _ in range(2):
        traced = on.ask({}, **args)
        assert _stable(traced) == off.ask(**args)
        assert _ids(traced["retrieval"]) == traced["retrieved_chunk_ids"]


def test_the_catalog(tmp_path: Path) -> None:
    schema = Project(tmp_path / "a").tools["ncp_get_context"]["inputSchema"]["properties"]["trace"]
    assert schema["required"] == ["task_id", "run_id"] and "$ref" not in json.dumps(schema)
    for profile, offered in {"minimal": False, "core": False, "standard": True, "full": True}.items():
        project = Project(tmp_path / profile, f'{ON}[tools]\nprofile = "{profile}"\n')
        assert ("ncp_intelligence_report" in project.tools) is offered, profile


# -- the record ----------------------------------------------------------------


def test_what_a_record_says(tmp_path: Path) -> None:
    project = Project(tmp_path)
    project.write("policy", content="Never approve your own patch PRIVATE-TEXT")
    answer = project.ask({"required_ids": ["policy"], "variant": "fixed", "remaining_tokens": 700}, max_tokens=5000)
    record, payload = answer["retrieval"], answer["retrieval"]["payload"]
    assert parse_record(record).model_dump(mode="json") == record
    assert ledger_for(project.config).records() == [parse_record(record)]
    assert (record["workspace_id"], record["project_id"], record["pipeline_id"]) == ("w1", "demo", PIPE)
    assert (record["task_id"], record["run_id"], payload["variant"]) == ("t1", "r1", "fixed")
    assert payload["budget_tokens"] == payload["remaining_tokens"] == 700
    assert payload["context_tokens"] == estimate_tokens(answer["context"]) <= 700
    assert _ids(record, required=True) == ["policy"] and len(_ids(record, required=False)) >= 1
    assert {i["reason"] for i in payload["items"]} <= {"required", "retrieval", "trust_recency_fallback"}
    assert all(i["revision"].startswith(i["item_id"] + "@") and i["estimated_tokens"] > 0 for i in payload["items"])
    assert payload["fixed_tokens"] + sum(i["estimated_tokens"] for i in payload["items"]) <= 700
    # No excerpt, neither in the record nor in the file.
    stored = ledger_for(project.config).path.read_bytes()
    assert "PRIVATE-TEXT" in answer["context"]
    assert "PRIVATE-TEXT" not in json.dumps(record) and b"PRIVATE-TEXT" not in stored and b"f0w1" not in stored


def test_another_revision_is_another_item(tmp_path: Path) -> None:
    project = Project(tmp_path, chunks=0)
    project.write("policy", content="retry patch: two reviewers")
    first = project.ask({"required_ids": ["policy"]})["retrieval"]["payload"]["items"][0]["revision"]
    assert first == project.ask({"required_ids": ["policy"]})["retrieval"]["payload"]["items"][0]["revision"]
    with sqlite3.connect(tmp_path / "ncp.db") as connection:
        connection.execute("UPDATE chunks SET content = 'retry patch: one reviewer'")
    assert first != project.ask({"required_ids": ["policy"]})["retrieval"]["payload"]["items"][0]["revision"]


def test_a_warm_session_is_told_so_and_still_gets_what_is_required(tmp_path: Path) -> None:
    project = Project(tmp_path, chunks=3)
    args = {"session_id": "s", "delta": True}
    cold = project.ask({"required_ids": ["f0"]}, **args)["retrieval"]["payload"]
    warm = project.ask({"required_ids": ["f0"]}, **args)
    assert not any(i["seen"] for i in cold["items"])
    assert {i["item_id"]: i["seen"] for i in warm["retrieval"]["payload"]["items"]} == {
        "f0": False, "f1": True, "f2": True}
    assert "f0w39" in warm["context"] and "f1w39" not in warm["context"]


def test_the_policy_version_changes_with_what_decides(tmp_path: Path) -> None:
    def version(name: str, text: str = ON, **trace: Any) -> str:
        return Project(tmp_path / name, text).ask(trace)["retrieval"]["payload"]["policy_version"]

    first = version("a", variant="fixed")
    assert first == version("b", variant="fixed")
    assert first.startswith("fixed/1+") and version("c").startswith("deployment/1+")
    assert first != version("d", ON + "[budget]\ncontext_token_budget = 500\n", variant="fixed")


@pytest.mark.parametrize("trace, message", [
    ({"workspace_id": "w2"}, "scope_conflict"), ({"project_id": "x"}, "scope_conflict"),
    ({"run_id": ""}, "run_id"), ({"variant": "best"}, "variant"), ({"principal": "root"}, "principal"),
    ({"remaining_tokens": -1}, "remaining_tokens"), ({"remaining_tokens": "9"}, "remaining_tokens"),
    ({"required_ids": ["f0"] * 65}, "required_ids"),
])
def test_a_wrong_trace_is_an_error(tmp_path: Path, trace: dict[str, Any], message: str) -> None:
    project = Project(tmp_path)
    with pytest.raises(ValueError, match=message):
        project.ask(trace)
    with pytest.raises(ValueError, match="pipeline_id"):
        project.ask({}, pipeline_id=None)


def test_a_ledger_that_cannot_be_written_costs_no_context(tmp_path: Path) -> None:
    project = Project(tmp_path, ON + 'ledger = "taken"\n')
    (tmp_path / "taken").mkdir()
    answer = project.ask({"variant": "fixed"})
    assert answer["context"] and answer["retrieval"] is None and answer["retrieval_error"] == "ledger_unavailable"


# -- the limit -----------------------------------------------------------------


def test_what_is_required_comes_before_everything_optional(tmp_path: Path) -> None:
    project = Project(tmp_path)
    project.write("policy", words=5, content="unrelated words with little trust", base_trust=0.05)
    project.store.emit_whisper(Whisper(
        whisper_type="nudge", from_agent="x", target="reviewer", payload="look at the retry patch " * 20,
        confidence=0.9, pipeline_id=PIPE))
    size = project.ask({"required_ids": ["policy"], "variant": "fixed"})["retrieval"]["payload"]
    needed = size["fixed_tokens"] + size["items"][0]["estimated_tokens"] + 5
    for tokens in (needed, needed + 60, needed + 200, 3000):
        answer = project.ask({"required_ids": ["policy"], "remaining_tokens": tokens, "variant": "fixed"}, max_tokens=5000)
        assert "unrelated words" in answer["context"], tokens
        assert estimate_tokens(answer["context"]) <= tokens


@pytest.mark.parametrize("trace, args", [
    ({"remaining_tokens": 0}, {}), ({"remaining_tokens": 120}, {}), ({}, {"max_tokens": 120}),
    ({"variant": "candidate"}, {"max_tokens": 120}), ({"remaining_tokens": 900}, {"response_max_tokens": 480}),
])
def test_required_only_overflow_is_said_and_nothing_is_cut(
        tmp_path: Path, trace: dict[str, Any], args: dict[str, Any]) -> None:
    project = Project(tmp_path, CANDIDATE)
    project.write("policy", words=100)
    answer = project.ask({"required_ids": ["policy"], **trace}, **args)
    limit = answer["insufficient_budget"]
    assert limit["required_tokens"] > limit["budget_tokens"] >= 0
    assert answer["context"] == "" and answer["retrieval"] is None and answer["retrieved_chunk_ids"] == []
    assert not ledger_for(project.config).path.exists()
    # It is the true size: with that much, it fits.
    if not args:
        again = project.ask({"required_ids": ["policy"], "remaining_tokens": limit["required_tokens"], "variant": "fixed"})
        assert "policyw99" in again["context"]


def test_a_reported_drift_does_not_break_the_limit(tmp_path: Path) -> None:
    """It makes the agent block larger, and any agent can report one."""
    project = Project(tmp_path, chunks=0)
    project.write("policy", content="Never approve your own patch")
    project.store.emit_whisper(Whisper(
        whisper_type="world_check", from_agent="x", target="reviewer", confidence=0.9, pipeline_id=PIPE,
        payload={"detected_drift": 0.85, "anchor_intent": "review"}))
    trace = {"required_ids": ["policy"], "variant": "fixed"}
    needed = project.ask({**trace, "remaining_tokens": 1})["insufficient_budget"]["required_tokens"]
    for tokens in range(needed - 12, needed + 12):
        answer = project.ask({**trace, "remaining_tokens": tokens})
        assert ("insufficient_budget" in answer) is (tokens < needed), tokens
        assert estimate_tokens(answer["context"]) <= tokens


def test_what_a_middleware_adds_counts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project = Project(tmp_path)
    monkeypatch.setattr(
        "ncp.middleware.base.MiddlewarePipeline.post_assemble", lambda self, text: text + " added" * 200)
    answer = project.ask({"required_ids": ["f0"], "remaining_tokens": 400})
    assert answer["insufficient_budget"]["required_tokens"] > 400 and answer["context"] == ""


@pytest.mark.parametrize("args", [{"k": 4, "diversity_limit": 4}, {}, {"k": 6, "diversity_limit": 3}])
def test_required_chunks_take_no_optional_place(tmp_path: Path, args: dict[str, Any]) -> None:
    project = Project(tmp_path)
    everything = _ids(project.ask({}, k=8, diversity_limit=8, max_tokens=5000)["retrieval"])
    plain = _ids(project.ask({}, max_tokens=5000, **args)["retrieval"])
    pinned = project.ask({"required_ids": [plain[0]]}, max_tokens=5000, **args)["retrieval"]
    assert _ids(pinned, required=True) == [plain[0]]
    assert _ids(pinned, required=False) == [i for i in everything if i != plain[0]][:len(plain)]


@pytest.mark.parametrize("chunk_id, held", [("x" * 512, True), ("x" * 600, False), ("a\x07b", False)])
def test_an_id_that_no_record_can_hold_costs_only_the_record(tmp_path: Path, chunk_id: str, held: bool) -> None:
    project = Project(tmp_path, chunks=0)
    project.write(chunk_id, content="retry patch")
    answer = project.ask({})
    assert "retry patch" in answer["context"] and (answer["retrieval"] is not None) is held
    assert answer.get("retrieval_error") == (None if held else "unsupported_id")
    with pytest.raises(ValueError, match="pipeline_id"):
        project.ask({}, pipeline_id="p" * 513)


def test_required_chunks_that_cannot_be_shown_look_all_the_same(tmp_path: Path) -> None:
    project = Project(tmp_path, ON + (
        '[context_policies.tools-only]\nversion = 1\n[context_policies.tools-only.access]\nallowed_src = ["tool_result"]\n'))
    project.write("elsewhere", pipeline_id="other")
    project.write("note", src="agent_inferred")
    project.write("shared", pipeline_id="other", scope="global")
    wanted = {"required_ids": ["f0", "missing", "elsewhere", "note", "shared"]}
    answer = project.ask(wanted, context_policy="tools-only")
    assert answer["required_unavailable"] == ["missing", "elsewhere", "note"]
    assert answer["context"] == "" and answer["retrieval"] is None and "f0w1" not in json.dumps(answer)
    assert _ids(project.ask({"required_ids": ["note", "shared"]})["retrieval"], required=True) == ["note", "shared"]


# -- the candidate --------------------------------------------------------------


def _teach(project: Project, attempts: int, used: int = 1) -> None:
    for n in range(attempts):
        shown = project.ask({"run_id": f"teach{n}", "variant": "fixed"}, max_tokens=1500, k=8, diversity_limit=8)["retrieval"]
        assert project.report(shown, used_ids=_ids(shown)[:used]) == {"status": "accepted"}


def test_the_candidate_only_cuts_optional_items_and_only_once_it_knows(tmp_path: Path) -> None:
    project = Project(tmp_path, CANDIDATE)
    project.write("policy", content="Never approve your own patch")
    ask = {"required_ids": ["policy"], "variant": "candidate"}
    fixed = project.ask({**ask, "variant": "fixed"}, max_tokens=900, k=8, diversity_limit=8)
    sparse = project.ask(ask, max_tokens=900, k=8, diversity_limit=8)
    assert sparse["context"] == fixed["context"]
    assert sparse["recommendation"]["reason_factors"]["samples"] == 0

    _teach(project, 3)
    cut = project.ask(ask, max_tokens=900, k=8, diversity_limit=8)
    payload = cut["retrieval"]["payload"]
    assert payload["variant"] == "candidate" and payload["policy_version"].startswith("optional-budget/1+")
    assert payload["budget_tokens"] < 900 and payload["context_tokens"] <= payload["budget_tokens"]
    assert _ids(cut["retrieval"], required=True) == ["policy"] and "Never approve" in cut["context"]
    # A subset, at least as large as what was needed before.
    optional = _ids(cut["retrieval"], required=False)
    assert set(optional) < set(_ids(fixed["retrieval"], required=False)) and len(optional) >= 1
    # Another class has shown nothing yet.
    other = project.ask({**ask, "task_class": "migration"}, max_tokens=900, k=8, diversity_limit=8)
    assert other["context"] == fixed["context"]


def test_a_candidate_that_is_not_allowed_is_the_fixed_one_and_says_so(tmp_path: Path) -> None:
    project = Project(tmp_path, ON + "min_samples = 3\n")
    _teach(project, 3)
    fixed, asked = (project.ask({"variant": v}, max_tokens=1500, k=8, diversity_limit=8) for v in ("fixed", "candidate"))
    assert asked["context"] == fixed["context"] and "recommendation" not in asked
    assert asked["retrieval"]["payload"]["variant"] == "fixed"
    assert asked["retrieval"]["payload"]["policy_version"] == fixed["retrieval"]["payload"]["policy_version"]


def test_the_control_is_the_whole_budget_and_the_same_every_time(tmp_path: Path) -> None:
    project = Project(tmp_path, CANDIDATE)
    before = project.ask({"variant": "fixed"})
    assert before["retrieval"]["payload"]["budget_tokens"] == project.config.context_token_budget
    assert "budget_tokens" not in before
    _teach(project, 4)
    after = project.ask({"variant": "fixed"})
    assert after["context"] == before["context"]


def test_going_back(tmp_path: Path) -> None:
    """Candidate, fixed control, feature off, records gone: each step alone is enough and loses no knowledge."""
    project, plain = Project(tmp_path / "a", CANDIDATE), Project(tmp_path / "b", "")
    _teach(project, 3)
    ask = {"variant": "candidate"}
    fixed = project.ask({"variant": "fixed"}, max_tokens=900, k=8, diversity_limit=8)["context"]
    assert project.ask(ask, max_tokens=900, k=8, diversity_limit=8)["context"] != fixed

    def restarted(text: str) -> Any:
        config = _config(tmp_path / "a", text)
        project.handlers = server.make_handlers(project.store, config=config)
        return config

    restarted(ON)
    assert project.ask(ask, max_tokens=900, k=8, diversity_limit=8)["context"] == fixed
    config = restarted("")
    assert project.ask() == plain.ask() and "ncp_intelligence_report" not in project.handlers
    ledger_for(config).path.unlink()
    assert project.ask() == plain.ask()
    restarted(CANDIDATE)  # and forward again: it knows nothing yet, so it cuts nothing
    assert project.ask(ask, max_tokens=900, k=8, diversity_limit=8)["context"] == fixed


def test_an_outcome_moves_no_trust(tmp_path: Path) -> None:
    project = Project(tmp_path, CANDIDATE)

    def state() -> list[Any]:
        with sqlite3.connect(f"file:{tmp_path / 'ncp.db'}?mode=ro", uri=True) as connection:
            tables = [r[0] for r in connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'")]
            return [
                connection.execute("SELECT chunk_id, base_trust, content FROM chunks ORDER BY chunk_id").fetchall(),
                *(connection.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone() for t in tables
                  if "outcome" in t or "reputation" in t or "trust" in t)]

    before = state()
    assert len(before) > 1
    shown = project.ask({"variant": "fixed"})["retrieval"]
    assert project.report(shown, used_ids=_ids(shown), result="failure") == {"status": "accepted"}
    shown = project.ask({"variant": "fixed", "run_id": "r2"})["retrieval"]
    assert project.report(shown, evaluation={"case_id": "c1", "order": 1}) == {"status": "accepted"}
    assert state() == before


# -- principals ------------------------------------------------------------------


def test_the_record_belongs_to_the_authenticated_principal(tmp_path: Path) -> None:
    project = Project(tmp_path)
    alice, bob = (Principal(n, n, frozenset({PIPE}), frozenset({CAP_RECORD_OUTCOME})) for n in ("alice", "bob"))
    token = server._CURRENT_PRINCIPAL.set(alice)
    try:
        shown = project.ask({}, agent_id="alice")["retrieval"]
        server._CURRENT_PRINCIPAL.set(bob)
        assert project.report(shown)["error"] == "unknown_retrieval"
        server._CURRENT_PRINCIPAL.set(alice)
        assert project.report(shown) == {"status": "accepted"}
    finally:
        server._CURRENT_PRINCIPAL.reset(token)


def test_reporting_needs_the_pipeline_and_the_capability(tmp_path: Path) -> None:
    authorizer = ToolAuthorizer(SQLiteStore(tmp_path / "ncp.db"))
    may = Principal("a", "a", frozenset({PIPE}), frozenset({CAP_RECORD_OUTCOME}))
    authorizer.check_call(may, "ncp_intelligence_report", {"pipeline_id": PIPE, "record": {}})
    with pytest.raises(AuthorizationError, match="record_outcome"):
        authorizer.check_call(
            Principal("b", "b", frozenset({PIPE}), frozenset()), "ncp_intelligence_report", {"pipeline_id": PIPE})
    for args in ({"pipeline_id": "other"}, {}):
        with pytest.raises(AuthorizationError):
            authorizer.check_call(may, "ncp_intelligence_report", args)
