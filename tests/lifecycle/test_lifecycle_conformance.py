"""The conformance suite, on the example harnesses, and on harnesses that are wrong."""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import uuid
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

import pytest

import ncp
from lifecycle_helpers import live, pgvector
from ncp.config import load_config
from ncp.lifecycle import MessagesAdapter, conformance
from ncp.lifecycle.adapters import Context
from ncp.lifecycle.conformance import Harness, Job, Observed, Result, World, deliveries, examine, exchange
from ncp.mcp import server
from ncp.principals import ToolAuthorizer, load_principals
from ncp.stores.factory import create_store
from ncp.types import SubconsciousChunk

ROOT = Path(__file__).parents[2]
EXAMPLES = ROOT / "examples" / "15_lifecycle"
TRANSCRIPTS = ROOT / "docs" / "lifecycle" / "transcripts.v1.json"
sys.path.insert(0, str(EXAMPLES))

import ncp_run_harness  # noqa: E402
import python_harness  # noqa: E402
from provider import Cancelled, FakeProvider  # noqa: E402

needs_node = pytest.mark.skipif(shutil.which("node") is None, reason="needs Node.js")
PYTHON = Harness("python-sdk", [sys.executable, str(EXAMPLES / "python_harness.py")])
NODE = Harness("node-stdio", ["node", str(EXAMPLES / "node_harness.mjs")])


def over_mcp(job: Job) -> Observed:
    """A host that has only MCP: it calls the tool itself and puts the answer into its request by hand."""
    config = load_config(cwd=job["project"])
    store = create_store(config)
    registry = load_principals(config.principals_config)
    assert registry is not None
    handlers, tools = server.make_handlers(store, config=config), server.tools_for_config(config)
    provider, adapter = FakeProvider(job.get("ending", "ok")), MessagesAdapter()
    out: Observed = dict.fromkeys(("receipt", "delivered_ids", "reported", "completed", "error"))
    messages = [{"role": "user", "content": job["text"]}]

    def call(event: str, payload: dict[str, Any]) -> Any:
        answer = server._handle_request(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "ncp_lifecycle", "arguments": {
                "version": "1.0", "event": event, "request_id": uuid.uuid4().hex, "payload": payload}}},
            handlers, tools=tools, principal=registry.resolve_token(job["principal"]), authorizer=ToolAuthorizer(store))
        assert answer is not None
        return json.loads(json.loads(answer)["result"]["content"][0]["text"])

    if "ncp_lifecycle" not in handlers:
        provider.send(messages, tools=[])
        return {**out, "sent": provider.sent, "error": "lifecycle_disabled"}
    started = call("on_task_start", {
        "repository_id": job["repository"], "revision": job["revision"], "task_id": job["task_id"],
        "host": {"name": "mcp", "capabilities": {"modify_input": True, "report_delivery": True}}})
    if started["status"] == "error":
        return {**out, "sent": [], "error": started["error"]["code"]}
    handle = started["result"]["task_handle"]
    outcome = "failure"
    for attempt in range(2 if job.get("retry") else 1):
        asked = call("before_model_call", {
            "task_handle": handle, "turn_id": "t", "attempt_id": f"a{attempt}", "text": job["text"],
            "paths": job.get("paths", []), "max_tokens": job["max_tokens"]})
        if asked["status"] == "error":
            out["error"] = asked["error"]["code"]
            break
        receipt = out["receipt"] = asked["result"]
        about = {"task_handle": handle, "receipt_id": receipt["receipt_id"], "attempt_id": f"a{attempt}"}
        try:
            provider.send(adapter.attach_as_data(messages, Context.of(receipt)), tools=[])
        except (TimeoutError, RuntimeError, Cancelled) as exc:
            out["error"] = type(exc).__name__
            outcome = {"TimeoutError": "timed_out", "Cancelled": "cancelled"}.get(out["error"], "failure")
            call("after_model_call", {**about, "dispatch": "unknown", "outcome": outcome, "delivered_ids": None})
            continue
        out["error"], outcome = None, "success"
        out["delivered_ids"] = adapter.sent_ids(provider.sent[-1])
        out["reported"] = call("after_model_call", {
            **about, "dispatch": "sent", "outcome": outcome, "delivered_ids": out["delivered_ids"]})["result"]
    out["completed"] = call("on_task_complete", {"task_handle": handle, "outcome": outcome, "findings": []}).get("result")
    return {**out, "sent": provider.sent}


def in_process(job: Job) -> Observed:
    from ncp.lifecycle import LifecycleError, RepositoryMemory

    try:
        memory = RepositoryMemory.open(job["project"], principal=job["principal"])
    except LifecycleError:
        return python_harness.without_memory(job)
    return python_harness.work(memory, job)


@pytest.mark.parametrize("harness", [
    Harness("python-sdk", in_process), pytest.param(NODE, marks=needs_node),
    Harness("ncp-run", ncp_run_harness.work, owner="ncp"), Harness("mcp", over_mcp, delivery="manual"),
], ids=lambda harness: harness.name)
def test_a_harness_conforms(tmp_path: Path, harness: Harness) -> None:
    result = examine(harness, tmp_path)
    assert {name: problem for name, problem in result.checks.items() if problem} == {}
    assert result.numbers["recall"] == 1.0 and result.numbers["expected_items"] == result.numbers["delivered_items"] == 11
    assert result.numbers["unrelated_items"] == 0
    if harness.owner == "host":
        assert result.numbers["tokens_added"]["in_tasks_without_facts"] == 0
    if harness.name in ("python-sdk", "node-stdio"):  # so the two are the same as each other
        kept = json.loads(TRANSCRIPTS.read_text(encoding="utf-8"))["tasks"]
        assert {name: result.transcripts[name] for name in kept} == kept


@needs_node
@pytest.mark.parametrize("first, second", [(PYTHON, NODE), (NODE, PYTHON)], ids=["python-to-node", "node-to-python"])
def test_a_rule_goes_from_one_harness_to_the_other(tmp_path: Path, first: Harness, second: Harness) -> None:
    result = exchange(first, second, tmp_path)
    assert {name: problem for name, problem in result.checks.items() if problem} == {}
    assert result.transcripts == json.loads(TRANSCRIPTS.read_text(encoding="utf-8"))["exchange"]


@live
@pytest.mark.parametrize("backend", ["pgvector"])
def test_another_store_gives_a_harness_the_same_as_sqlite(tmp_path: Path, backend: str) -> None:
    with pgvector() as configuration:
        result = examine(Harness("python-sdk", in_process), tmp_path / "tasks", store=configuration)
        again = exchange(PYTHON, PYTHON, tmp_path / "exchange", store=configuration)
    assert {name: problem for name, problem in {**result.checks, **again.checks}.items() if problem} == {}
    kept = json.loads(TRANSCRIPTS.read_text(encoding="utf-8"))
    assert {name: result.transcripts[name] for name in kept["tasks"]} == kept["tasks"]
    assert again.transcripts == kept["exchange"]


# -- a suite that cannot fail proves nothing ------------------------------


def broken(change: Callable[[Observed], None]) -> Harness:
    def run(job: Job) -> Observed:
        got = in_process(job)
        if got["receipt"] and got["receipt"]["items"] and got["sent"]:
            change(got)
        return got
    return Harness("broken", run)


def _forget(got: Observed) -> None:
    got["sent"] = [json.dumps({"messages": [{"role": "user", "content": "x"}], "tools": []})]


def _twice(got: Observed) -> None:
    body = json.loads(got["sent"][-1])
    got["sent"][-1] = json.dumps({**body, "messages": [*body["messages"], body["messages"][-1]]})


def _tools(got: Observed) -> None:
    got["sent"][-1] = json.dumps({**json.loads(got["sent"][-1]), "tools": [{"name": "ncp_recall"}]})


def test_a_harness_that_is_wrong_is_found(tmp_path: Path) -> None:
    on, off = World(tmp_path / "on"), World(tmp_path / "off", enabled=False)
    for change, check in (
        (_forget, "every task gets its facts and no other"), (_forget, "reports what was sent"),
        (_twice, "one copy each"), (_tools, "needs no tool"),
        (lambda got: got.update(delivered_ids=[]), "reports what was sent"),
        (lambda got: got["receipt"].update(delivery="manual"), "reports what was sent"),
        (lambda got: got.update(sent=[got["sent"][0].replace("yen", on.never()[0])]),
         "no forbidden text in requests, output or log"),
    ):
        result = Result("broken")
        deliveries(result, broken(change), on, off)
        assert result.checks[check] is not None, check


def test_the_command_reports_and_measures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """The command itself. The checks it runs have their own tests, so they are left out here."""
    asked: list[Harness] = []
    monkeypatch.setattr(conformance, "examine", lambda harness, folder: asked.append(harness) or Result(harness.name))
    monkeypatch.setattr(conformance, "exchange", lambda a, b, folder: Result(
        f"{a.name} -> {b.name}", checks={"arrives": "it did not"}))
    monkeypatch.setattr(conformance, "measure", partial(conformance.measure, facts=3, turns=6))
    report = tmp_path / "report.json"
    assert conformance.main(["--harness", "mine=run me", "--manual", "mine", "--report", str(report)]) == 1
    assert [(harness.run, harness.delivery, harness.owner) for harness in asked] == [(["run", "me"], "manual", "host")]
    out = capsys.readouterr().out
    assert "PASS mine\n" in out and "FAIL mine -> mine\n     arrives: it did not" in out
    timing = json.loads(report.read_text(encoding="utf-8"))["assembly"]
    assert timing["turns"] == 6 and timing["before_model_call_ms"]["p95"] > 0


@needs_node
@pytest.mark.parametrize("command", [None, f"{sys.executable} -c 0"], ids=["no-ledger", "no-server"])
def test_a_json_host_sends_nothing_if_it_cannot_know(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str | None) -> None:
    world = World(tmp_path / "payments")
    if command is None:
        world.break_ledger()
        got = NODE.do(world.job(world.data["tasks"][0]))
        assert got["error"] == "mandatory_unavailable"
    else:
        done = subprocess.run(["node", str(EXAMPLES / "node_harness.mjs")], text=True, capture_output=True, timeout=60,
                              input=json.dumps(world.job(world.data["tasks"][0])), env={**os.environ, "NCP_COMMAND": command})
        got = json.loads(done.stdout.splitlines()[-1])
        assert got["error"] == "server_gone"
    assert got["sent"] == []


# -- turning it off -------------------------------------------------------


def contents(world: World) -> list[str]:
    with sqlite3.connect(world.config.store_path) as connection:
        return sorted(line for line in connection.iterdump() if line.startswith("INSERT"))


def test_a_rollback_keeps_the_memory_and_the_harness_goes_on(tmp_path: Path) -> None:
    world = World(tmp_path / "payments")
    task = world.data["tasks"][0]
    pipeline = "payments:PAY-1"
    world.store.write(SubconsciousChunk(
        chunk_id="older", layer="semantic", content="The shop shows yen amounts in the footer.", src="agent_inferred",
        base_trust=0.6, written_by="someone", pipeline_id=pipeline), allow_duplicate=True)
    assert in_process(world.job(task))["delivered_ids"] == [world.ids["currency"]]
    before = contents(world)

    world._configure(enabled=False)
    got = in_process(world.job(task))
    assert (got["error"], got["receipt"], len(got["sent"])) == ("lifecycle_disabled", None, 1)
    assert "minor units of the currency" not in got["sent"][0]
    config = load_config(cwd=world.root)
    assert "ncp_lifecycle" not in {tool["name"] for tool in server.tools_for_config(config)}
    assert contents(world) == before
    # The project's ordinary memory is there as it was.
    agent = ncp.agent(id="someone", role="r", task="PAY-1", slot="s", intent="i", pipeline_id=pipeline)
    context = ncp.get_context(agent=agent, query_text="yen amounts footer", store=create_store(config), config=config)
    assert "The shop shows yen amounts in the footer." in context

    (world.root / config.lifecycle.ledger).rename(tmp_path / "kept.db")  # a rollback may take the file away, too
    assert "The shop shows yen amounts" in ncp.get_context(
        agent=agent, query_text="yen amounts footer", store=create_store(config), config=config)
    (tmp_path / "kept.db").rename(world.root / config.lifecycle.ledger)
    world._configure(enabled=True)
    assert in_process(world.job({**task, "task_id": "PAY-2"}))["delivered_ids"] == [world.ids["currency"]]
