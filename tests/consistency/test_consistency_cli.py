"""The ``python -m ncp.consistency`` command line."""

from __future__ import annotations

import json
import os
import queue
import signal
import subprocess
import sys
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from ncp.consistency import Assumption, ConfigDirectory
from ncp.consistency.__main__ import main
from ncp.consistency.errors import AccessDenied
from ncp.context_policy import AccessFilter
from ncp.principals import hash_token
from ncp.stores.sqlite import SQLiteStore

WEEK = 7 * 86400.0
COMMAND = [sys.executable, "-B", "-m", "ncp.consistency"]
ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def _no_ncp_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in [n for n in os.environ if n.startswith("NCP_")]:
        monkeypatch.delenv(name)


def _env() -> dict[str, str]:
    path = os.pathsep.join(p for p in (str(ROOT), os.environ.get("PYTHONPATH", "")) if p)
    return {**os.environ, "PYTHONPATH": path, "PYTHONUNBUFFERED": "1"}


def _run(cwd: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [*COMMAND, *args], cwd=cwd, env=_env(), capture_output=True, text=True, timeout=90)


def _invoke(*args: object) -> tuple[int, Any]:
    result = CliRunner().invoke(main, [str(a) for a in args])
    text = result.stdout.strip()
    return result.exit_code, json.loads(text) if text.startswith(("{", "[")) else result.output


def _files(folder: Path) -> list[str]:
    return sorted(str(p.relative_to(folder)) for p in folder.rglob("*"))


# -- demo and dry run ------------------------------------------------------


def test_demo_twice_then_dry_run_changes_nothing(tmp_path: Path) -> None:
    for _ in range(2):
        done = _run(tmp_path, "demo", "--temporary-store", "--format", "json", "--state", "kept.db")
        assert done.returncode == 0, done.stderr + done.stdout
        report = json.loads(done.stdout)
        assert report["ok"] is True
        assert report["checks"] and all(v is True for v in report["checks"].values())
    state = tmp_path / "kept.db"
    assert _files(tmp_path) == ["kept.db"]
    content = state.read_bytes()
    done = _run(tmp_path, "maintain", "--dry-run", "--state", "kept.db")
    assert done.returncode == 0, done.stderr + done.stdout
    report = json.loads(done.stdout)
    assert report["dry_run"] is True
    assert len(report["scopes"]) == 2
    assert all(s["pipeline"] == "orders" and any(s["backlog"].values()) for s in report["scopes"])
    assert state.read_bytes() == content
    assert _files(tmp_path) == ["kept.db"]


def test_demo_needs_a_temporary_store(tmp_path: Path) -> None:
    code, _ = _invoke("demo", "--state", tmp_path / "s.db")
    assert code == 2
    assert _files(tmp_path) == []


def test_dry_run_of_a_missing_file(tmp_path: Path) -> None:
    done = _run(tmp_path, "maintain", "--dry-run", "--state", "none.db")
    assert done.returncode == 2
    assert json.loads(done.stdout)["error"] == "state_error"
    assert _files(tmp_path) == []


# -- maintain --apply -------------------------------------------------------


def _config(project: Path, *names: str) -> None:
    text = '[store]\ntype = "sqlite"\npath = ".ncp/store.db"\n'
    for name in names:
        capabilities = '["verify"]' if name == "ops" else "[]"
        text += (f'\n[principals.{name}]\nagent_id = "{name}"\ntoken_sha256 = "{hash_token(name)}"\n'
                 f'pipelines = ["pipe"]\ncapabilities = {capabilities}\n')
    (project / ".ncp" / "config.toml").write_text(text)


@pytest.fixture
def project(tmp_path: Path, make_world: Callable[..., Any]) -> tuple[Path, Any]:
    """An NCP project with principals, and a sidecar with one unannounced change."""
    root = tmp_path / "project"
    (root / ".ncp").mkdir(parents=True)
    _config(root, "alice", "ops")
    world = make_world(store=SQLiteStore(root / ".ncp" / "store.db"))
    world.write("t1", "content")
    world.as_("alice").register("task", [Assumption("k", "t1")], world.clock.now() + WEEK)
    world.write("t1", "changed without an event")
    return root, world


def _apply_args(root: Path, state: Path) -> list[str]:
    return ["maintain", "--apply", "--state", str(state), "--scope", "team", "--pipeline", "pipe",
            "--project", str(root), "--principal", "ops", "--no-access-filters"]


@pytest.mark.parametrize("missing", ["--project", "--principal", "--scope", "--pipeline", "principals"])
def test_apply_without_identity_is_refused(project: tuple[Path, Any], missing: str) -> None:
    root, world = project
    args = _apply_args(root, world.state.path)
    if missing == "principals":
        _config(root)
    else:
        at = args.index(missing)
        del args[at:at + 2]
    content = world.state.path.read_bytes()
    code, _ = _invoke(*args)
    assert code == 2
    assert world.state.path.read_bytes() == content


def test_one_pass_with_configured_principals(project: tuple[Path, Any], tmp_path: Path) -> None:
    root, world = project
    done = _run(tmp_path, *_apply_args(root, world.state.path))
    assert done.returncode == 0, done.stderr + done.stdout
    report = json.loads(done.stdout)
    assert (report["status"], report["dry_run"]) == ("completed", False)
    assert report["actions"]["sources_changed"] == 1
    assert report["actions"]["warnings_sent"] == 1
    assert [h["status"] for h in world.rows("holds")] == ["open"]


# -- access filters ----------------------------------------------------------

FILTERS = {"ops": None, "alice": None, "bob": AccessFilter(min_trust=0.5),
           "carol": AccessFilter(allowed_src=frozenset({"user_verified", "tool_result"}))}
POLICY = """[ops]
[alice]
[bob]
min_trust = 0.5
[carol]
allowed_src = ["tool_result", "user_verified"]
"""


def _restricted(root: Path, make_world: Callable[..., Any], filters: dict[str, AccessFilter | None]) -> Any:
    """Three owners of one assumption whose new version is weaker and inferred."""
    (root / ".ncp").mkdir(parents=True)
    _config(root, *FILTERS)
    world = make_world(store=SQLiteStore(root / ".ncp" / "store.db"), name=f"{root.name}.db")
    for name, access_filter in filters.items():
        world.grant(name, reviewer=name == "ops", access_filter=access_filter)
    world.write("t1", "content")
    for name in ("alice", "bob", "carol"):
        world.as_(name).register("task", [Assumption("k", "t1")], world.clock.now() + WEEK)
    world.write("t2", "a guess", src="agent_inferred", base_trust=0.3)
    assert world.store.supersede("t1", "t2")
    return world


def _eligibility(world: Any) -> dict[str, tuple[str, str]]:
    return {row["recipient"]: (row["status"], row["reason"]) for row in world.rows("outbox")}


def _policy_args(root: Path, world: Any, policy: Path) -> list[str]:
    return [*_apply_args(root, world.state.path)[:-1], "--access-policy", str(policy)]


def test_restricted_recipients_are_treated_alike_by_cli_and_python(
    tmp_path: Path, make_world: Callable[..., Any]
) -> None:
    by_python = _restricted(tmp_path / "python", make_world, FILTERS)
    assert by_python.as_("ops").run_once(dry_run=False).status == "completed"

    by_cli = _restricted(tmp_path / "cli", make_world, FILTERS)
    policy = tmp_path / "access.toml"
    policy.write_text(POLICY)
    done = _run(tmp_path, *_policy_args(tmp_path / "cli", by_cli, policy))
    assert done.returncode == 0, done.stderr + done.stdout

    unfiltered = _restricted(tmp_path / "open", make_world, dict.fromkeys(FILTERS))
    unfiltered.as_("ops").run_once(dry_run=False)

    assert _eligibility(by_cli) == _eligibility(by_python)
    logs = [{(d["recipient"], d["notify"], d["reason"]) for i in w.rows("impacts")
             for d in w.as_("ops").decision_log(i["change_id"])} for w in (by_cli, by_python)]
    assert logs[0] == logs[1]
    told = [{name for name, (status, _) in _eligibility(w).items() if status == "sent"}
            for w in (by_cli, unfiltered)]
    assert told == [{"alice"}, {"alice", "bob", "carol"}]


def test_no_access_filters_is_refused_when_filters_were_used(
    tmp_path: Path, make_world: Callable[..., Any]
) -> None:
    world = _restricted(tmp_path / "project", make_world, FILTERS)
    content = world.state.path.read_bytes()
    code, out = _invoke(*_apply_args(tmp_path / "project", world.state.path))
    assert (code, out["error"]) == (2, "invalid_input")
    assert "['bob', 'carol']" in out["message"]
    assert world.state.path.read_bytes() == content


def test_apply_needs_exactly_one_statement_about_filters(project: tuple[Path, Any], tmp_path: Path) -> None:
    root, world = project
    policy = tmp_path / "access.toml"
    policy.write_text("[alice]\n[ops]\n")
    args = _apply_args(root, world.state.path)
    content = world.state.path.read_bytes()
    assert _invoke(*args[:-1])[0] == 2
    assert _invoke(*args, "--access-policy", policy)[0] == 2
    assert world.state.path.read_bytes() == content
    assert _invoke(*_policy_args(root, world, policy))[0] == 0


@pytest.mark.parametrize("text", [
    "[alice]\n", "[alice]\n[ops]\n[mallory]\n", "[alice]\nmin_trust = 2.0\n[ops]\n",
    "[alice]\nmin_turst = 0.5\n[ops]\n", "alice = 1\n[ops]\n", "[alice", ""],
    ids=["missing", "unknown", "range", "typo", "not_a_table", "syntax", "empty"])
def test_an_unusable_policy_is_refused(project: tuple[Path, Any], tmp_path: Path, text: str) -> None:
    root, world = project
    policy = tmp_path / "access.toml"
    policy.write_text(text)
    content = world.state.path.read_bytes()
    code, out = _invoke(*_policy_args(root, world, policy))
    assert (code, out["error"]) == (2, "invalid_input")
    assert world.state.path.read_bytes() == content


def test_a_policy_that_breaks_during_a_pass_drops_no_warning(
    tmp_path: Path, make_world: Callable[..., Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "project"
    world = _restricted(root, make_world, FILTERS)
    policy = tmp_path / "access.toml"
    policy.write_text(POLICY)
    world.directory = ConfigDirectory(root, "team", policy)
    ops = world.as_("ops")
    ops.poll()
    policy.write_text("[alice")
    with pytest.raises(AccessDenied):
        ops.run_once(dry_run=False)
    assert {status for status, _ in _eligibility(world).values()} <= {"pending", "inflight"}
    policy.write_text(POLICY + "\n")
    world.clock.advance(60)
    assert ops.run_once(dry_run=False).status == "completed"
    assert {n for n, (status, _) in _eligibility(world).items() if status == "sent"} == {"alice"}


@pytest.fixture
def worker(
    project: tuple[Path, Any], tmp_path: Path
) -> Iterator[tuple[subprocess.Popen[str], Callable[[], Any], Path, Any]]:
    root, world = project
    process = subprocess.Popen(
        [*COMMAND, *_apply_args(root, world.state.path), "--every", "0.2"], cwd=tmp_path, env=_env(),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    lines: queue.Queue[str] = queue.Queue()

    def pump() -> None:
        assert process.stdout is not None
        for line in process.stdout:
            lines.put(line)

    threading.Thread(target=pump, daemon=True).start()

    def following() -> Any:
        return json.loads(lines.get(timeout=30))

    try:
        yield process, following, root, world
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(10)


def _ending(following: Callable[[], Any]) -> Any:
    for _ in range(1000):
        line = following()
        if "ended" in line:
            return line
    pytest.fail("no final line")


def test_sigterm_stops_the_worker_cleanly(worker: Any) -> None:
    process, following, _, world = worker
    assert following()["status"] == "completed"
    process.send_signal(signal.SIGTERM)
    assert _ending(following)["ended"] == "stopped"
    assert process.wait(30) == 0
    job = world.rows("jobs")[0]
    assert (job["holder"], job["lease_expires_at"]) == (None, None)


def test_removing_the_principal_ends_the_worker(worker: Any) -> None:
    process, following, root, world = worker
    assert following()["status"] == "completed"
    _config(root, "alice")
    assert _ending(following)["ended"] == "access_denied"
    assert process.wait(30) == 1
    assert world.rows("jobs")[0]["holder"] is None


# -- operator commands -----------------------------------------------------


def test_pause_resume_and_status(project: tuple[Path, Any]) -> None:
    root, world = project
    state = world.state.path
    where = ("--state", state, "--scope", "team", "--pipeline", "pipe")
    code, out = _invoke("pause", *where, "--reason", "deploy")
    assert (code, out["paused"]) == (0, True)
    code, out = _invoke("status", "--state", state)
    assert code == 0
    assert [(s["scope"], s["pipeline"], s["paused"]) for s in out] == [("team", "pipe", True)]
    code, out = _invoke(*_apply_args(root, state))
    assert (code, out["status"]) == (1, "paused")
    assert world.rows("holds") == []
    code, out = _invoke("resume", *where, "--reason", "done")
    assert (code, out["paused"]) == (0, False)


@pytest.mark.parametrize("command", ["pause", "resume"])
def test_pause_and_resume_do_not_create_a_sidecar(tmp_path: Path, command: str) -> None:
    code, _ = _invoke(command, "--state", tmp_path / "no.db", "--scope", "team", "--pipeline", "pipe",
                      "--reason", "x")
    assert code == 2
    assert _files(tmp_path) == []


def test_backup_restore_and_export_pending(project: tuple[Path, Any], tmp_path: Path) -> None:
    _, world = project
    world.as_("alice").poll()
    state, copy, restored = world.state.path, tmp_path / "copy.db", tmp_path / "restored.db"
    code, out = _invoke("export-pending", "--state", state)
    assert code == 0
    assert [w["recipient"] for w in out["warnings"]] == ["alice"]
    assert [h["source_id"] for h in out["open_holds"]] == ["t1"]
    assert out["unfinished_walks"] == out["unfinished_merges"] == out["held_items"] == out["truncated"] == []

    assert _invoke("backup", "--state", state, "--to", copy)[0] == 0
    assert _invoke("restore", "--from", copy, "--to", restored)[0] == 0
    assert _invoke("export-pending", "--state", restored) == (0, out)

    for command in (("backup", "--state", state, "--to", copy),
                    ("restore", "--from", copy, "--to", restored),
                    ("restore", "--from", copy, "--to", state)):
        target = Path(str(command[-1]))
        content = target.read_bytes()
        code, error = _invoke(*command)
        assert (code, error["error"]) == (2, "state_error")
        assert target.read_bytes() == content


def test_pause_refuses_a_misspelled_pipeline(project: tuple[Path, Any]) -> None:
    """Success here would leave the real workers running."""
    state = project[1].state.path
    before = state.read_bytes()
    code, out = _invoke("pause", "--state", state, "--scope", "team", "--pipeline", "pip", "--reason", "x")
    assert (code, out["error"]) == (2, "not_found")
    assert state.read_bytes() == before
