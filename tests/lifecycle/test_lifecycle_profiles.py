"""Profiles: what a new project gets, what an existing one keeps, and the way there and back."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import stat
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from lifecycle_helpers import REV_1, Repository, finding, live, pgvector, start
from ncp.cli import main
from ncp.config import load_config
from ncp.experience import EXPERIMENTS, effective_settings
from ncp.lifecycle import LifecycleService
from ncp.lifecycle import migrate
from ncp.stores.factory import create_store
from ncp.types import SubconsciousChunk, TurnRecord

DOCS = Path(__file__).parents[2] / "docs" / "lifecycle"


@pytest.fixture(autouse=True)
def _no_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in [name for name in os.environ if name.startswith("NCP_") and "PGVECTOR" not in name
                 and name != "NCP_REDIS_URL"]:
        monkeypatch.delenv(name)


@pytest.fixture(params=["sqlite", pytest.param("pgvector", marks=live)])
def store_table(request: pytest.FixtureRequest) -> Iterator[Callable[[], str]]:
    """The configuration of a new, empty store."""
    if request.param == "sqlite":
        yield lambda: ""
        return
    with pgvector() as configuration:
        yield configuration


def project(root: Path, text: str = "") -> Path:
    (root / ".ncp").mkdir(parents=True, exist_ok=True)
    (root / ".ncp" / "config.toml").write_text("[embedding]\nenabled = false\n" + text)
    return root


def run(root: Path, *arguments: str, code: int = 0) -> Any:
    result = CliRunner().invoke(main, ["lifecycle", arguments[0], "--cwd", str(root), *arguments[1:]])
    assert result.exit_code == code, result.output
    return json.loads(result.stdout)


def set_up(root: Path, code: int = 0, *more: str) -> Any:
    return run(root, "setup", "--repository", "payments", "--harness", "harness-a", *more, code=code)


def text_of(root: Path) -> str:
    return (root / ".ncp" / "config.toml").read_text()


def setting(root: Path, name: str, env: dict[str, str] | None = None) -> tuple[Any, str]:
    entries = effective_settings(load_config(cwd=root, env=env or {}))["settings"]
    return next((entry["value"], entry["source"]) for entry in entries if entry["name"] == name)


def files(root: Path) -> dict[str, bytes]:
    return {str(p.relative_to(root)): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()}


# -- a new project --------------------------------------------------------


def test_the_first_set_up_writes_standard(tmp_path: Path, store_table: Callable[[], str]) -> None:
    root = project(tmp_path / "p", store_table())
    done = set_up(root)
    assert done["profile"] == "standard" and "migrate" not in done
    text = text_of(root)
    assert '[experience]\nprofile = "standard"\n' in text
    config = load_config(cwd=root, env={})
    assert (config.tool_profile, config.lifecycle.enabled, config.lifecycle.verified_findings) == ("standard", True, True)
    assert (config.context_token_budget, config.adaptive_budget_enabled, config.adaptive_allow_expand) == (840, False, False)
    assert not config.knowledge.enabled and not config.intelligence.enabled and not config.rerank_enabled
    assert run(root, "status")["experience"]["profile"] == "standard"
    again = set_up(root)
    assert again["profile"] == "standard" and not any(again["written"].values()) and text_of(root) == text


def test_a_project_of_ncp_init_is_new(tmp_path: Path) -> None:
    root = tmp_path / "p"
    root.mkdir()
    done = CliRunner().invoke(main, ["init", "--cwd", str(root), "--store", "sqlite"])
    assert done.exit_code == 0, done.output
    assert set_up(root)["profile"] == "standard"
    assert setting(root, "budget.adaptive_budget_enabled") == (False, "profile")


def test_an_interrupted_first_set_up_is_finished_by_the_next(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = project(tmp_path / "p")
    with monkeypatch.context() as patched:
        patched.setattr("ncp.lifecycle.setup.bind_repository", lambda *a, **k: (_ for _ in ()).throw(OSError("full")))
        assert CliRunner().invoke(main, ["lifecycle", "setup", "--cwd", str(root), "--repository", "payments"]).exit_code == 2
    text = text_of(root)
    assert run(root, "status", code=1)["checks"][-1]["ok"] is True  # the ledger is there; the binding is not
    done = set_up(root)
    assert done["written"]["binding"] is True and done["profile"] == "standard" and text_of(root) == text


def test_an_unbound_folder_gets_no_state(tmp_path: Path) -> None:
    root = project(tmp_path / "p", '[experience]\nprofile = "standard"\n')
    before = files(root)
    config = load_config(cwd=root, env={})
    assert config.lifecycle.enabled is False and setting(root, "lifecycle.verified_findings") == (False, "default")
    report = run(root, "status", code=1)
    assert report["checks"][0]["code"] == "lifecycle_disabled"
    assert "ncp lifecycle setup" in next(
        e["reason"] for e in report["experience"]["settings"] if e["name"] == "lifecycle.enabled")
    assert files(root) == before


def test_an_incomplete_binding_is_said_and_not_repaired(tmp_path: Path) -> None:
    root = project(tmp_path / "p", '[experience]\nprofile = "standard"\n[lifecycle]\nrepository_id = "payments"\n'
                                   'principal = "harness-a"\n[principals.harness-a]\nagent_id = "harness-a"\n'
                                   f'token_sha256 = "{"a" * 64}"\n')
    config = load_config(cwd=root, env={})
    assert config.lifecycle.enabled is True
    service = LifecycleService(config, create_store(config))
    answer = service.handle({"version": "1.0", "event": "on_task_start", "request_id": "r", "payload": start()})
    assert answer["error"]["code"] == "repository_unbound"
    assert not (root / ".ncp" / "lifecycle.db").exists() and not (root / ".ncp" / "consistency.db").exists()


# -- an existing project --------------------------------------------------


def test_without_the_table_nothing_changes(tmp_path: Path) -> None:
    root = project(tmp_path / "p", "[lifecycle]\nenabled = true\nrepository_id = \"payments\"\n[intelligence]\n"
                                   "enabled = true\nworkspace_id = \"w\"\nproject_id = \"p\"\ncandidate_enabled = true\n"
                                   "[budget]\nadaptive_allow_expand = true\n")
    before = files(root)
    config = load_config(cwd=root, env={})
    assert config.experience.profile == "legacy" and effective_settings(config)["profile_source"] == "default"
    # Explicit opt-ins, experiments included, and the defaults of the package.
    assert config.adaptive_budget_enabled and config.adaptive_allow_expand and config.intelligence.candidate_enabled
    assert config.lifecycle.enabled and not config.lifecycle.verified_findings
    assert "experience" not in config.values and "verified_findings" not in config.values["lifecycle"]
    assert files(root) == before


@pytest.mark.parametrize("what", ["chunk", "turn", "sidecar", "intelligence", "table"])
def test_a_project_that_was_used_is_bound_and_stays_legacy(tmp_path: Path, what: str,
                                                           store_table: Callable[[], str]) -> None:
    root = project(tmp_path / "p", store_table() + ("[knowledge]\nenabled = false\n" if what == "table" else ""))
    config = load_config(cwd=root)
    if what == "chunk":
        create_store(config).write(SubconsciousChunk(
            chunk_id="old", layer="semantic", content="It was here before.", src="tool_result", base_trust=0.5,
            written_by="somebody", pipeline_id="p"))
    if what == "turn":
        create_store(config).log_turn_record(TurnRecord(
            agent_id="somebody", pipeline_id="p", task="t", slot="s", result="r", result_full="r"))
    if what == "intelligence":
        (root / ".ncp" / "intelligence.db").write_bytes(b"")
    if what == "sidecar":  # without its store mark: whoever made it knows why
        (root / ".ncp" / "consistency.db").write_bytes(b"")
        before = text_of(root)
        set_up(root, 2)
        assert "[experience]" not in text_of(root) and text_of(root).startswith(before)
        return
    done = set_up(root)
    assert done["profile"] == "legacy" and "ncp lifecycle migrate" in done["migrate"]
    assert "[experience]" not in text_of(root) and setting(root, "budget.adaptive_budget_enabled") == (True, "default")


def test_a_lost_ledger_or_a_foreign_store_is_found_before_anything_is_written(
        tmp_path: Path, store_table: Callable[[], str]) -> None:
    root = project(tmp_path / "p", store_table())
    before = text_of(root)
    set_up(root)
    (root / ".ncp" / "lifecycle.db").unlink()
    (root / ".ncp" / "config.toml").write_text(before)
    assert set_up(root, 2)["error"] == "ambiguous_binding" and text_of(root) == before
    assert not (root / ".ncp" / "lifecycle.db").exists()
    assert run(root, "setup", "--repository", "ledgerly", "--replace", code=2)["error"] == "ambiguous_binding"
    assert text_of(root) == before


def test_a_store_that_does_not_answer_is_not_taken_for_a_new_one(tmp_path: Path) -> None:
    root = project(tmp_path / "p")
    (root / ".ncp" / "store.db").write_bytes(b"this is no database, and nobody knows what was in it" * 50)
    before = files(root)
    result = CliRunner().invoke(main, ["lifecycle", "setup", "--cwd", str(root), "--repository", "payments"])
    assert result.exit_code != 0 and files(root) == before


@pytest.mark.parametrize("profile", ["standard", "advanced"])
def test_what_is_set_explicitly_wins(tmp_path: Path, profile: str) -> None:
    root = project(tmp_path / "p", f'[experience]\nprofile = "{profile}"\n[lifecycle]\nrepository_id = "payments"\n'
                                   "enabled = false\n[budget]\ncontext_token_budget = 500\n")
    config = load_config(cwd=root, env={})
    assert config.lifecycle.enabled is False and config.lifecycle.verified_findings is False
    assert config.context_token_budget == 500
    assert setting(root, "lifecycle.enabled") == (False, "file")
    root = project(tmp_path / "q", f'[experience]\nprofile = "{profile}"\n[lifecycle]\nrepository_id = "payments"\n'
                                   "verified_findings = false\n")
    config = load_config(cwd=root, env={})
    assert config.lifecycle.enabled is True and config.lifecycle.verified_findings is False


def test_standard_fixes_the_budget_unless_somebody_set_it(tmp_path: Path) -> None:
    root = project(tmp_path / "p", '[experience]\nprofile = "standard"\n')
    name = "budget.adaptive_budget_enabled"
    assert setting(root, name) == (False, "profile")
    assert setting(root, name, {"NCP_ADAPTIVE_BUDGET_ENABLED": "true"}) == (True, "environment")
    root = project(tmp_path / "q", '[experience]\nprofile = "standard"\n[budget]\nadaptive_budget_enabled = true\n')
    assert setting(root, name) == (True, "file")


# -- advanced -------------------------------------------------------------


INTELLIGENCE = '[intelligence]\nenabled = true\nworkspace_id = "w"\nproject_id = "p"\n'


@pytest.mark.parametrize("name", EXPERIMENTS)
def test_an_experiment_needs_the_profile_its_name_and_its_switch(tmp_path: Path, name: str) -> None:
    section, _, key = name.partition(".")
    switch = INTELLIGENCE + f"{key} = true\n" if section == "intelligence" else f"[{section}]\n{key} = true\n"
    def values(at: str, text: str) -> tuple[Any, str]:
        return setting(project(tmp_path / at, text), name)

    named = f'[experience]\nprofile = "advanced"\nexperiments = ["{name}"]\n'
    assert values("a", '[experience]\nprofile = "advanced"\n') == (False, "default")
    assert values("b", named) == (False, "default")
    assert values("c", '[experience]\nprofile = "advanced"\n' + switch) == (False, "policy")
    assert values("d", '[experience]\nprofile = "standard"\n' + switch) == (False, "policy")
    assert values("e", named + switch) == (True, "file")


def test_advanced_alone_is_standard(tmp_path: Path) -> None:
    def config(profile: str) -> Any:
        found = load_config(cwd=project(tmp_path / profile, f'[experience]\nprofile = "{profile}"\n[lifecycle]\n'
                                                            'repository_id = "payments"\n'), env={})
        return {name: value for name, value in found.values.items() if name not in ("experience", "store")}

    assert config("advanced") == config("standard")


@pytest.mark.parametrize("table, said", [
    ('profile = "fast"', "standard, legacy, advanced"), ("profile = 3", "standard, legacy, advanced"),
    ('profile = "standard"\nexperiments = ["budget.adaptive_allow_expand"]', "advanced"),
    ('profile = "advanced"\nexperiments = ["everything"]', "budget.adaptive_allow_expand"),
    ('profil = "standard"', "profil"),
])
def test_a_wrong_profile_is_refused(tmp_path: Path, table: str, said: str) -> None:
    with pytest.raises(ValueError, match=re.escape(said)):
        load_config(cwd=project(tmp_path / "p", f"[experience]\n{table}\n"), env={})


# -- migration ------------------------------------------------------------


def test_a_preview_writes_nothing_and_a_rollback_restores_every_byte(tmp_path: Path) -> None:
    repository = Repository(tmp_path / "payments")
    root, path = repository.root, repository.root / ".ncp" / "config.toml"
    path.write_bytes(path.read_bytes().replace(b"\n", b"\r\n") + b"# the end")
    path.chmod(0o640)
    before = files(root)
    shown = run(root, "migrate")
    assert files(root) == before
    assert (shown["from"], shown["from_source"], shown["to"], shown["applied"]) == ("legacy", "default", "standard", False)
    assert {(c["name"], c["before"], c["after"]) for c in shown["changes"]} == {
        ("budget.adaptive_budget_enabled", True, False), ("lifecycle.verified_findings", False, True)}
    assert [entry["name"] for entry in shown["kept"]] == ["lifecycle.enabled"] and shown["problems"] == []
    assert shown["edit"] == {"file": ".ncp/config.toml", "remove": "", "add": '[experience]\nprofile = "standard"'}

    done = run(root, "migrate", "--apply")
    assert done == {**shown, "applied": True}
    assert load_config(cwd=root, env={}).lifecycle.verified_findings is True
    assert stat.S_IMODE(path.stat().st_mode) == 0o640
    text = path.read_bytes()
    assert run(root, "migrate", "--apply")["applied"] is False and path.read_bytes() == text
    record = root / ".ncp" / migrate.RECORD
    assert stat.S_IMODE(record.stat().st_mode) == 0o600 and "token_sha256" not in record.read_text()

    back = run(root, "migrate", "--rollback")
    assert (back["from"], back["to"], back["restored"]) == ("standard", "legacy", "file")
    assert files(root) == before
    assert run(root, "migrate", "--rollback", code=2)["error"] == "refused"


def test_a_rollback_keeps_what_was_edited_since(tmp_path: Path) -> None:
    root = Repository(tmp_path / "payments").root
    path = root / ".ncp" / "config.toml"
    before = path.read_text()
    run(root, "migrate", "--apply")
    run(root, "migrate", "--profile", "advanced", "--experiment", EXPERIMENTS[0], "--apply")
    path.write_text(path.read_text() + "\n[whispers]\nmax_per_drain = 2\n")
    assert run(root, "migrate", "--rollback")["restored"] == "table"
    assert load_config(cwd=root).experience.profile == "standard"
    assert run(root, "migrate", "--rollback")["to"] == "legacy"
    assert path.read_text() == before + "\n[whispers]\nmax_per_drain = 2\n"


def test_a_rollback_does_not_guess(tmp_path: Path) -> None:
    root = Repository(tmp_path / "payments").root
    path = root / ".ncp" / "config.toml"
    run(root, "migrate", "--apply")
    path.write_text(path.read_text().replace('profile = "standard"', 'profile = "legacy"  # mine'))
    text = path.read_text()
    assert run(root, "migrate", "--rollback", code=2)["error"] == "refused" and path.read_text() == text


def test_a_rollback_moves_no_setting_into_another_table(tmp_path: Path) -> None:
    root = Repository(tmp_path / "payments").root
    path = root / ".ncp" / "config.toml"
    run(root, "migrate", "--apply")
    path.write_text(path.read_text() + "experiments = []\n")  # without its header it would belong to [principals.*]
    text = path.read_text()
    assert run(root, "migrate", "--rollback", code=2)["error"] == "refused" and path.read_text() == text


def test_a_step_that_was_only_written_down_is_not_undone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = Repository(tmp_path / "payments").root
    before = text_of(root)
    with monkeypatch.context() as patched, pytest.raises(KeyboardInterrupt):
        patched.setattr(migrate, "write_config", lambda *a: (_ for _ in ()).throw(KeyboardInterrupt()))
        migrate.apply(root, "standard")
    assert text_of(root) == before
    assert run(root, "migrate", "--rollback", code=2)["error"] == "refused"
    assert run(root, "migrate", "--apply")["applied"] and run(root, "migrate", "--rollback")["to"] == "legacy"
    assert text_of(root) == before


def test_a_migration_needs_a_binding_and_takes_no_opt_in_away(tmp_path: Path) -> None:
    root = project(tmp_path / "p", "[budget]\nadaptive_allow_expand = true\n")
    before = files(root)
    shown = run(root, "migrate", code=1)
    assert [p["code"] for p in shown["problems"]] == ["repository_unbound", "experiment_in_use"]
    assert run(root, "migrate", "--apply", code=2)["error"] == "refused" and files(root) == before
    set_up(root)  # an experiment was in use, but NCP has kept nothing: this is still a first set-up
    root = Repository(tmp_path / "payments", extra="[budget]\nadaptive_allow_expand = true\n").root
    assert [p["code"] for p in run(root, "migrate", code=1)["problems"]] == ["experiment_in_use"]
    done = run(root, "migrate", "--profile", "advanced", "--experiment", "budget.adaptive_allow_expand", "--apply")
    assert done["applied"] and setting(root, "budget.adaptive_allow_expand") == (True, "file")


def test_an_odd_spelling_is_left_alone(tmp_path: Path) -> None:
    repository = Repository(tmp_path / "payments")
    path = repository.root / ".ncp" / "config.toml"
    path.write_text('experience = { profile = "standard" }\n' + path.read_text())
    text = path.read_text()
    assert run(repository.root, "migrate", "--profile", "legacy", "--apply", code=2)["error"] == "refused"
    assert path.read_text() == text


def test_history_survives_the_way_there_and_back(tmp_path: Path) -> None:
    repository = Repository(tmp_path / "payments")
    repository.complete("PAY-101", finding())
    with sqlite3.connect(repository.ledger.path) as connection:
        version = connection.execute("PRAGMA user_version").fetchone()
    run(repository.root, "migrate", "--apply")
    repository.config = load_config(cwd=repository.root)
    repository.restart()
    [kept] = repository.complete("PAY-102", finding("Totals are in cents.", revision=REV_1))
    run(repository.root, "migrate", "--rollback")
    repository.config = load_config(cwd=repository.root)
    repository.restart()
    assert repository.start("PAY-101")["task_handle"]
    with sqlite3.connect(repository.ledger.path) as connection:
        assert connection.execute("PRAGMA user_version").fetchone() == version  # an older package can still open it
        assert connection.execute("SELECT state FROM items WHERE item_id=?", (kept["item_id"],)).fetchone() == ("live",)


# -- the report and the documents -----------------------------------------


def test_the_report_has_no_secret(tmp_path: Path) -> None:
    root = project(tmp_path / "p", '[server]\nauth_token = "s3cret-token"\n[pgvector]\ndsn = "postgresql://u:pw@h/db"\n')
    text = json.dumps(set_up(root)["written"]) + json.dumps(run(root, "status")) + json.dumps(run(root, "migrate"))
    assert "s3cret" not in text and "postgresql://" not in text and str(tmp_path) not in text


def test_the_table_of_controls_is_true() -> None:
    tests = Path(__file__).parents[1]
    config = load_config(cwd=Path("/"), env={})
    values = {**config.values, "knowledge": config.knowledge.model_dump(), "lifecycle": config.lifecycle.model_dump(),
              "intelligence": config.intelligence.model_dump(), "experience": config.experience.model_dump()}
    text = (DOCS / "profiles.md").read_text().partition("## Controls")[2]
    rows = [row for row in text.splitlines() if row.startswith("| ") and "---" not in row][1:]
    assert len(rows) >= 19
    stated = [match for row in rows for match in re.findall(r"`([a-z_.]+) = ([^`]+)`", row.split("|")[2])]
    stated += re.findall(r"^- `([a-z_.]+) = ([^`]+)`", text, re.MULTILINE)
    assert len(stated) >= 13
    for name, default in stated:
        found: Any = values
        for part in name.split("."):
            found = found[part]
        assert (list(found) if isinstance(found, tuple) else found) == json.loads(default), name
    for row in rows:
        assert row.count(" | ") == 8, row
        file, name = re.findall(r"`tests/(\S+)::(\w+)`", row)[0]
        assert re.search(rf"^def {name}\(", (tests / file).read_text(), re.MULTILINE), row
