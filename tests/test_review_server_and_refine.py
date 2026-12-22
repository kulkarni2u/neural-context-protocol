"""Regression tests for MCP server, refine.py, and pyproject.toml hardening fixes."""

from __future__ import annotations

from contextlib import closing, contextmanager
import fcntl
import os
import shutil
import signal
import subprocess
import json
import logging
import socket
import threading
import time
from pathlib import Path
from typing import Iterator

import httpx
import pytest
import tomllib

from ncp.skill_cache import outline_skill
from ncp.config import load_config
from ncp.mcp.server import (
    MCP_TOOLS,
    STANDARD_TOOL_NAMES,
    _handle_request,
    create_http_server,
    make_handlers,
    narrow_tools,
    tools_for_config,
)
from ncp.principals import AuthorizationError, Principal, ToolAuthorizer, hash_token
from ncp.refine import (
    RefineError,
    RefineGateError,
    _procedure_rows,
    _prune_gate_details,
    apply_refinement,
    ingest_procedure,
    propose_prune,
    propose_refinement,
    reject_refinement,
)
from ncp.stores.sqlite import SQLiteStore
from ncp.types import ImprovementAttempt, OutcomeRecord, SubconsciousChunk

LONG_PROC = (
    "Deploy checklist. Run the unit tests before every deploy. Verify the migration plan with the "
    "database owner. Confirm the rollback command works in staging. Announce the deploy window in "
    "the team channel. Watch the dashboards for ten minutes after the deploy finishes."
)
SHORT_PROC = "Deploy checklist. Run tests, verify migrations, confirm rollback, announce, then watch dashboards."


def _free_port() -> int:
    with closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _write_config(root: Path, toml: str) -> None:
    (root / ".ncp").mkdir(exist_ok=True)
    (root / ".ncp" / "config.toml").write_text(toml, encoding="utf-8")


@contextmanager
def _serve(root: Path, toml: str = "", **kwargs: object) -> Iterator[tuple[int, object]]:
    if toml:
        _write_config(root, toml)
    port = _free_port()
    server = create_http_server(host="127.0.0.1", port=port, cwd=root, **kwargs)  # type: ignore[arg-type]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield port, server
    finally:
        server._shutdown_event.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _out(
    store: SQLiteStore,
    oid: str,
    chunk_ids: list[str],
    success: bool,
    *,
    tokens: int | None = None,
    split: str | None = None,
    note: str | None = None,
) -> None:
    store.record_outcome(
        OutcomeRecord(
            outcome_id=oid,
            chunk_ids=chunk_ids,
            success=success,
            output_tokens=tokens,
            split=split,
            note=note,
        )
    )


# ── MCP server fixes ──────────────────────────────────────────────────────────


def test_get_context_description_clarifies_ack_whisper_ids_and_budget(tmp_path: Path) -> None:
    tool = next(t for t in MCP_TOOLS if t["name"] == "ncp_get_context")
    desc = str(tool["description"])
    assert "pending_whisper_ids" in desc
    assert "ack_whisper_ids" in desc
    assert "retrieved_chunk_ids" in desc
    assert "ncp_post_turn" in desc
    assert "ncp_improvement_log" not in STANDARD_TOOL_NAMES

    _write_config(tmp_path, '[tools]\nprofile = "standard"\n[tasks]\nenabled = true\n[memoization]\nenabled = true\n')
    std_tools = tools_for_config(load_config(cwd=tmp_path))
    assert len(json.dumps(std_tools, separators=(",", ":"))) <= 16000
    assert "ncp_improvement_log" not in {t["name"] for t in std_tools}


def test_post_turn_missing_result_summary_raises_value_error(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "s.db")
    handlers = make_handlers(store)
    with pytest.raises(ValueError, match="ncp_post_turn requires 'result_summary'"):
        handlers["ncp_post_turn"]({
            "agent_id": "a",
            "role": "build",
            "task": "t",
            "slot": "s",
            "intent": "i",
        })


def test_auto_calibrate_failure_does_not_suppress_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    config = load_config(cwd=tmp_path, env={})
    config.values["calibration"]["auto_min_interval_seconds"] = 3600
    store = SQLiteStore(tmp_path / "s.db")
    store.write(SubconsciousChunk(
        chunk_id="c1", layer="semantic", content="debounce retry test", src="tool_result",
        pipeline_id="p1", written_by="a", base_trust=0.5,
    ))
    attempts = 0
    real_calibrate = store.calibrate

    def flaky_calibrate(**kwargs: object):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("transient db error")
        return real_calibrate(**kwargs)  # type: ignore[arg-type]

    store.calibrate = flaky_calibrate  # type: ignore[method-assign]
    clock = [100.0]
    monkeypatch.setattr("ncp.mcp.server.time.monotonic", lambda: clock[0])
    h = make_handlers(store, config=config)

    first = h["ncp_record_outcome"]({"success": True, "chunk_ids": ["c1"], "pipeline_id": "p1"})
    assert first["calibrated"] is False
    assert "auto-calibration failed" in capsys.readouterr().err

    # Immediately retry within interval: must run because the first attempt failed.
    clock[0] += 1.0
    second = h["ncp_record_outcome"]({"success": True, "chunk_ids": ["c1"], "pipeline_id": "p1"})
    assert second["calibrated"] is True
    assert attempts == 2

    # Third call within interval after success: must now be debounced.
    clock[0] += 1.0
    third = h["ncp_record_outcome"]({"success": True, "chunk_ids": ["c1"], "pipeline_id": "p1"})
    assert third["calibrated"] is False
    assert attempts == 2


def test_improvement_log_resolve_attempt_rejects_repair_and_prune(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "s.db")
    call = make_handlers(store)["ncp_improvement_log"]

    head = ingest_procedure(store, key="deploy", content=LONG_PROC)
    for i in range(5):
        _out(store, f"s{i}", [head.chunk_id], True, tokens=100)
    for i in range(3):
        _out(store, f"f{i}", [head.chunk_id], False, note="missed rollback check")

    repair = propose_refinement(store, key="deploy")
    assert repair.new_chunk is not None
    repair_att = store.list_improvement_attempts(candidate_chunk_id=repair.new_chunk.chunk_id)[0]

    prune = propose_prune(store, key="deploy", content=SHORT_PROC)
    assert prune.new_chunk is not None
    prune_att = store.list_improvement_attempts(candidate_chunk_id=prune.new_chunk.chunk_id)[0]

    for att in (repair_att, prune_att):
        with pytest.raises(ValueError, match="ncp refine apply/reject/rollback"):
            call({"action": "resolve_attempt", "attempt_id": att.attempt_id, "status": "applied"})

    manual = call({
        "action": "record_attempt", "problem_name": "manual fix", "scope": "AGENTS.md", "what": "fixed wording"
    })["attempt"]
    resolved = call({
        "action": "resolve_attempt", "attempt_id": manual["attempt_id"], "status": "applied"
    })["attempt"]
    assert resolved["status"] == "applied"


def test_improvement_log_record_attempt_checks_pipeline_without_principals(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "s.db")
    call = make_handlers(store)["ncp_improvement_log"]
    att = call({
        "action": "record_attempt",
        "problem_name": "flaky retry",
        "scope": "retry.py",
        "what": "added jitter",
        "pipeline_id": "pipe_a",
    })["attempt"]
    with pytest.raises(ValueError, match="belongs to pipeline"):
        call({
            "action": "record_attempt",
            "problem_id": att["problem_id"],
            "what": "cross-pipeline write",
            "pipeline_id": "pipe_b",
        })
    # Matching pipeline succeeds.
    ok = call({
        "action": "record_attempt",
        "problem_id": att["problem_id"],
        "what": "same pipeline write",
        "pipeline_id": "pipe_a",
    })["attempt"]
    assert ok["problem_id"] == att["problem_id"]


def test_unknown_tool_profile_rejected_fail_closed(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="unknown tool profile"):
        narrow_tools(MCP_TOOLS, profile="bogus")
    assert narrow_tools(MCP_TOOLS, profile=None) == list(MCP_TOOLS)
    assert narrow_tools(MCP_TOOLS, profile="") == list(MCP_TOOLS)

    with _serve(tmp_path, '[tools]\nprofile = "standard"\n') as (port, _):
        body = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
        with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=5) as client:
            r_query = client.post("/mcp?profile=bogus", json=body)
            assert r_query.status_code == 400
            assert r_query.json()["error"] == "invalid_profile"

            r_hdr = client.post("/mcp", json=body, headers={"X-NCP-Tool-Profile": "bogus"})
            assert r_hdr.status_code == 400
            assert r_hdr.json()["error"] == "invalid_profile"

            r_sse = client.get("/sse?profile=bogus")
            assert r_sse.status_code == 400
            assert r_sse.json()["error"] == "invalid_profile"


def test_sse_enforces_max_subscribers_and_releases(tmp_path: Path) -> None:
    with _serve(tmp_path, "", max_subscribers=1, keepalive_seconds=0.05) as (port, server):
        with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=5) as client:
            with client.stream("GET", "/sse") as stream1:
                assert stream1.status_code == 200
                # Read first event so server has definitely entered subscriber block.
                line = next(stream1.iter_lines())
                assert line == "event: endpoint"
                second = client.get("/sse")
                assert second.status_code == 503
                assert second.json()["error"] == "too_many_subscribers"
            # Wait briefly for stream1 disconnect to hit finally and release.
            deadline = time.monotonic() + 3.0
            while getattr(server, "_subscriber_count", 1) != 0 and time.monotonic() < deadline:
                time.sleep(0.05)
            assert getattr(server, "_subscriber_count") == 0


def test_dispatch_tool_masks_unexpected_exception_and_keeps_domain_errors(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store = SQLiteStore(tmp_path / "s.db")
    secret_detail = "SELECT secret FROM internal_table; password=xyz"

    def boom(_args: dict[str, object]) -> object:
        raise RuntimeError(secret_detail)

    def bad_val(_args: dict[str, object]) -> object:
        raise ValueError("explicit validation message")

    def bad_refine(_args: dict[str, object]) -> object:
        raise RefineError("explicit refine message")

    tools = [
        {"name": "boom", "description": "", "inputSchema": {"type": "object", "properties": {}}},
        {"name": "bad_val", "description": "", "inputSchema": {"type": "object", "properties": {}}},
        {"name": "bad_refine", "description": "", "inputSchema": {"type": "object", "properties": {}}},
        {"name": "not_impl", "description": "", "inputSchema": {"type": "object", "properties": {}}},
    ]
    handlers = {
        "boom": boom,
        "bad_val": bad_val,
        "bad_refine": bad_refine,
        "not_impl": lambda _a: (_ for _ in ()).throw(NotImplementedError("backend missing")),
    }
    with caplog.at_level(logging.ERROR, logger="ncp.mcp.server"):
        raw = _handle_request(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "boom", "arguments": {}}},
            handlers,
            tools=tools,
        )
    msg = json.loads(raw)["error"]["message"]
    assert msg == "Tool error: internal error"
    assert secret_detail not in msg
    assert any(secret_detail in rec.getMessage() or (rec.exc_info is not None) for rec in caplog.records)

    assert json.loads(_handle_request(
        {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "bad_val", "arguments": {}}},
        handlers, tools=tools,
    ))["error"]["message"] == "Tool error: explicit validation message"
    assert json.loads(_handle_request(
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "bad_refine", "arguments": {}}},
        handlers, tools=tools,
    ))["error"]["message"] == "Tool error: explicit refine message"
    assert "backend missing" in json.loads(_handle_request(
        {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "not_impl", "arguments": {}}},
        handlers, tools=tools,
    ))["error"]["message"]
    assert store is not None


def test_api_get_masks_unexpected_exception(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import ncp.mcp.server as server_mod

    secret_detail = "pg dsn postgres://admin:secret@host/db"

    def explode(_store: object, _params: object) -> object:
        raise RuntimeError(secret_detail)

    monkeypatch.setitem(server_mod._API_ROUTES, "/api/boom", explode)
    with _serve(tmp_path) as (port, _):
        with caplog.at_level(logging.ERROR, logger="ncp.mcp.server"):
            resp = httpx.get(f"http://127.0.0.1:{port}/api/boom", timeout=5)
    assert resp.status_code == 500
    assert resp.json() == {"error": "internal server error"}
    assert secret_detail not in resp.text
    assert any("API GET /api/boom failed" in rec.getMessage() for rec in caplog.records)


def test_skill_register_oversized_body_returns_413(tmp_path: Path) -> None:
    token = "tok-skill-secret"
    toml = f"""
[skill_cache]
enabled = true

[principals.writer]
token_sha256 = "{hash_token(token)}"
agent_id = "writer"
capabilities = ["cache_skill"]
"""
    with _serve(tmp_path, toml, max_body_bytes=64) as (port, _):
        payload = json.dumps({"skill_id": "s1", "content": "x" * 200})
        resp = httpx.post(
            f"http://127.0.0.1:{port}/skills",
            content=payload,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            timeout=5,
        )
    assert resp.status_code == 413
    assert resp.json()["error"] == "request_too_large"


def test_authorization_error_logs_audit_warning_without_token(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    token = "super-secret-bearer-token-value"
    toml = f"""
[principals.reader]
token_sha256 = "{hash_token(token)}"
agent_id = "reader"
pipelines = ["pipe_a"]
"""
    # HTTP path (_send_forbidden)
    with _serve(tmp_path, toml) as (port, _):
        with caplog.at_level(logging.WARNING, logger="ncp.mcp.server"):
            resp = httpx.get(
                f"http://127.0.0.1:{port}/api/status?pipeline_id=pipe_b",
                headers={"Authorization": f"Bearer {token}"},
                timeout=5,
            )
    assert resp.status_code == 403
    joined = "\n".join(rec.getMessage() for rec in caplog.records)
    assert "authorization_denied" in joined
    assert "path=/api/status" in joined
    assert "principal=reader" in joined
    assert token not in joined

    # Tool dispatch path (_handle_request)
    caplog.clear()
    store = SQLiteStore(tmp_path / "auth.db")
    principal = Principal(name="alice", agent_id="alice", pipelines=frozenset({"pipe_a"}), capabilities=frozenset())
    authorizer = ToolAuthorizer(store)
    denied_tool = {"name": "ncp_get_context", "description": "", "inputSchema": {"type": "object", "properties": {}}}

    def _deny(_p: object, _t: str, _a: dict[str, object]) -> dict[str, object]:
        raise AuthorizationError("pipeline denied")

    authorizer.check_call = _deny  # type: ignore[method-assign]
    with caplog.at_level(logging.WARNING, logger="ncp.mcp.server"):
        raw = _handle_request(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "ncp_get_context", "arguments": {}}},
            {"ncp_get_context": lambda _a: {}},
            tools=[denied_tool],
            principal=principal,
            authorizer=authorizer,
        )
    assert json.loads(raw)["error"]["code"] == -32003
    tool_logs = "\n".join(rec.getMessage() for rec in caplog.records)
    assert "authorization_denied" in tool_logs
    assert "tool=ncp_get_context" in tool_logs
    assert "principal=alice" in tool_logs
    assert token not in tool_logs


# ── refine.py fixes ───────────────────────────────────────────────────────────


def test_propose_prune_requires_positive_success_rate(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "s.db")
    head = ingest_procedure(store, key="deploy", content=LONG_PROC)
    for i in range(5):
        _out(store, f"f{i}", [head.chunk_id], False, tokens=100)
    with pytest.raises(RefineError, match="no working anchor"):
        propose_prune(store, key="deploy", content=SHORT_PROC)
    assert store.list_improvement_attempts() == []


def test_prune_gate_fails_when_candidate_output_tokens_missing(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "s.db")
    head = ingest_procedure(store, key="deploy", content=LONG_PROC)
    for i in range(5):
        _out(store, f"a{i}", [head.chunk_id], True, tokens=100)
    cand = propose_prune(store, key="deploy", content=SHORT_PROC).new_chunk
    assert cand is not None
    # Record 5 passing outcomes WITHOUT output_tokens!
    for i in range(5):
        _out(store, f"c{i}", [cand.chunk_id], True, tokens=None)
    with pytest.raises(RefineGateError, match="candidate mean output tokens missing") as err:
        apply_refinement(store, chunk_id=cand.chunk_id)
    assert "candidate mean output tokens missing; record ctx.output_tokens" in err.value.details["reasons"]

    att = ImprovementAttempt(
        attempt_id="att_x", problem_id="prob_x", kind="prune", what="w",
        anchor_rate=1.0, anchor_output_tokens=100.0, created_at=time.time(),
    )
    stats = store.outcome_stats(chunk_ids=[cand.chunk_id])
    details = _prune_gate_details(att, stats, gate_ratio=0.9, min_trial_outcomes=5)
    assert "candidate mean output tokens missing; record ctx.output_tokens" in details["reasons"]


def test_propose_prune_gate_split_consistency(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "s.db")
    head = ingest_procedure(store, key="deploy", content=LONG_PROC)
    for i in range(5):
        _out(store, f"tr{i}", [head.chunk_id], False, split="train", tokens=200)
    for i in range(5):
        _out(store, f"ho{i}", [head.chunk_id], True, split="holdout", tokens=80)
    # auto picks holdout (5 >= 5) -> anchor rate 1.0, tokens 80.
    res_auto = propose_prune(store, key="deploy", content=SHORT_PROC, gate_split="auto")
    assert res_auto.new_chunk is not None
    att_auto = store.list_improvement_attempts(candidate_chunk_id=res_auto.new_chunk.chunk_id)[0]
    assert att_auto.anchor_rate == pytest.approx(1.0)
    assert att_auto.anchor_output_tokens == pytest.approx(80.0)

    # holdout fails when holdout outcomes are below min_anchor_outcomes.
    store2 = SQLiteStore(tmp_path / "s2.db")
    head2 = ingest_procedure(store2, key="deploy", content=LONG_PROC)
    for i in range(5):
        _out(store2, f"t{i}", [head2.chunk_id], True, split="train", tokens=100)
    with pytest.raises(RefineError, match="no anchor"):
        propose_prune(store2, key="deploy", content=SHORT_PROC, gate_split="holdout")


def test_apply_refinement_fails_closed_when_head_missing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = SQLiteStore(tmp_path / "s.db")
    head = ingest_procedure(store, key="deploy", content=LONG_PROC)
    for i in range(5):
        _out(store, f"a{i}", [head.chunk_id], True, tokens=100)
    cand = propose_prune(store, key="deploy", content=SHORT_PROC).new_chunk
    assert cand is not None
    monkeypatch.setattr("ncp.refine.find_procedure_head", lambda *_a, **_kw: None)
    with pytest.raises(RefineError, match="has no live head"):
        apply_refinement(store, chunk_id=cand.chunk_id, force=True)


def test_reject_refinement_excludes_shared_and_uses_holdout_split(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "s.db")
    head = ingest_procedure(store, key="deploy", content=LONG_PROC)
    for i in range(5):
        _out(store, f"ah{i}", [head.chunk_id], True, split="holdout", tokens=100)
    cand = propose_prune(store, key="deploy", content=SHORT_PROC).new_chunk
    assert cand is not None
    # 5 holdout failures for candidate alone.
    for i in range(5):
        _out(store, f"ch{i}", [cand.chunk_id], False, split="holdout", tokens=70)
    # 3 train successes (ignored because holdout is selected).
    for i in range(3):
        _out(store, f"ct{i}", [cand.chunk_id], True, split="train", tokens=50)
    # 4 shared successes crediting both head and candidate (must be excluded).
    for i in range(4):
        _out(store, f"sh{i}", [head.chunk_id, cand.chunk_id], True, split="holdout", tokens=40)

    rejected = reject_refinement(store, chunk_id=cand.chunk_id)
    assert rejected.status == "rejected"
    assert rejected.passed == 0.0
    assert rejected.total == 5.0
    assert rejected.note == "gate split: holdout"


def test_procedure_rows_paginates_past_200_and_warns_on_cap(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store = SQLiteStore(tmp_path / "s.db")
    # Write 210 filler procedural chunks + 1 target procedure chunk.
    for i in range(210):
        store.write(SubconsciousChunk(
            chunk_id=f"fill_{i:03d}",
            layer="procedural",
            content=f"Distinct filler procedural rule number {i} for pagination testing.",
            src="user_verified",
            written_by="test",
            source_refs=[f"filler-{i}"],
            generation=0,
        ))
    target = ingest_procedure(store, key="target-rule", content="Target procedure found beyond page 1.")
    rows = _procedure_rows(store, key="target-rule", pipeline_id=None, limit=50, max_pages=10)
    assert [r["chunk_id"] for r in rows] == [target.chunk_id]

    # When max_pages is hit before exhausting total, emit a warning.
    with caplog.at_level(logging.WARNING, logger="ncp.refine"):
        _procedure_rows(store, key="target-rule", pipeline_id=None, limit=50, max_pages=2)
    assert any("page cap" in rec.getMessage() for rec in caplog.records)


# ── pyproject.toml fixes ──────────────────────────────────────────────────────


def test_pyproject_mypy_and_anthropic_extra() -> None:
    data = tomllib.loads(Path("pyproject.toml").read_text(encoding="utf-8"))
    mypy = data["tool"]["mypy"]
    assert mypy["python_version"] == "3.11"
    assert mypy["ignore_missing_imports"] is True
    assert mypy["warn_redundant_casts"] is True
    assert mypy["no_implicit_optional"] is True
    assert "anthropic>=2.19.0" in data["project"]["optional-dependencies"]["all"]


@pytest.mark.parametrize(
    "signature",
    ['def f(sep="#"):', "def f(a=')'):", "def f():  # note", "def f(): return 1"],
)
def test_outline_skill_does_not_leak_body_after_signature(signature: str) -> None:
    text = f"```python\n{signature}\n    secret_body = 1\n```\n"
    outline = outline_skill(text)
    assert signature in outline
    assert "secret_body" not in outline


@pytest.mark.parametrize(
    "tool,arguments,missing",
    [
        ("ncp_write_memory", {"layer": "episodic", "src": "tool_result"}, "content"),
        ("ncp_post_turn", {"result_summary": "x"}, "agent_id"),
    ],
)
def test_missing_required_argument_is_named(
    tmp_path: Path, tool: str, arguments: dict[str, object], missing: str
) -> None:
    handlers = make_handlers(SQLiteStore(tmp_path / "s.db"))
    raw = _handle_request(
        {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool, "arguments": arguments}},
        handlers,
    )
    assert json.loads(raw)["error"]["message"] == f"Tool error: missing required argument {missing!r}"


@pytest.mark.skipif(shutil.which("flock") is None or shutil.which("curl") is None, reason="needs flock and curl")
def test_ensure_serve_does_not_leave_its_lock_with_the_server(tmp_path: Path) -> None:
    fake = tmp_path / ".venv" / "bin" / "ncp"
    fake.parent.mkdir(parents=True)
    fake.write_text("#!/bin/sh\nexec sleep 60\n")
    fake.chmod(0o755)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = {**os.environ, "NCP_CWD": str(tmp_path), "NCP_PORT": str(port), "NCP_HOST": "127.0.0.1"}
    script = Path(__file__).resolve().parents[1] / "scripts" / "ncp_ensure_serve.sh"
    subprocess.run(["bash", str(script)], env=env, capture_output=True, timeout=40, check=False)
    pid = int((tmp_path / ".ncp" / "serve.pid").read_text())
    try:
        with (tmp_path / ".ncp" / "serve.lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        os.kill(pid, signal.SIGTERM)
