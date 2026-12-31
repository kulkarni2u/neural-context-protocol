"""Moving a project to another profile: a preview that writes nothing, an explicit step, and the way back.

Only the table ``[experience]`` of ``.ncp/config.toml`` is edited. What was
there before is kept in a file next to it, so that a rollback restores the
same bytes, or, if somebody has edited the file since, that table alone.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tomllib
from pathlib import Path
from typing import Any

from ncp.config import NCPConfig, config_from_values
from ncp.experience import EXPERIMENTS, effective_settings
from ncp.lifecycle.binding import require_binding
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.ledger import Ledger
from ncp.lifecycle.service import is_outage
from ncp.principals import load_principals
from ncp.stores.factory import create_store

RECORD = "experience-rollback.json"
_HEADER = re.compile(r"[ \t]*\[[ \t]*experience[ \t]*\][ \t]*(?:#.*)?")
_ANY_HEADER = re.compile(r"[ \t]*\[")


class MigrationRefused(ValueError):
    """Nothing was written."""


def preview(root: Path, profile: str, experiments: tuple[str, ...] = ()) -> dict[str, Any]:
    """What would change, and what stands in the way. Reads the configuration, the ledger and the store's mark."""
    return _plan(root, _read(root), profile, experiments)[0]


def apply(root: Path, profile: str, experiments: tuple[str, ...] = ()) -> dict[str, Any]:
    text = _read(root)
    plan, step = _plan(root, text, profile, experiments)
    if plan["problems"]:
        raise MigrationRefused("; ".join(problem["message"] for problem in plan["problems"]))
    if step is None:
        return {**plan, "applied": False}
    record = root / ".ncp" / RECORD
    # First the way back. If this ends between the two, the step is one that never happened: see rollback.
    _keep(record, [*_steps(record, text), step])
    write_config(root, text, _spliced(text, step["at"], step["before"], step["after"]))
    return {**plan, "applied": True}


def rollback(root: Path) -> dict[str, Any]:
    """Undo the last step that was applied."""
    text, record = _read(root), root / ".ncp" / RECORD
    steps = _steps(record, text)
    if not steps:
        raise MigrationRefused("no migration was applied here")
    step = steps[-1]
    exact = _sha(text) == step["sha256_after"]
    at = step["at"] if exact else text.find(step["after"])
    if not exact and (at < 0 or text.count(step["after"]) != 1):
        raise MigrationRefused("[experience] was edited since; change it by hand")
    restored = _spliced(text, at, step["after"], step["before"])
    _require_only_experience(text, restored)
    now, then = _load(root, text), _load(root, restored)
    write_config(root, text, restored)
    if steps[:-1]:
        _keep(record, steps[:-1])
    else:
        record.unlink(missing_ok=True)
    return {"from": now.experience.profile, "to": then.experience.profile, "restored": "file" if exact else "table",
            "changes": _changes(now, then)}


def write_config(root: Path, before: str, text: str) -> None:
    """Replace the configuration in one step. ``before`` is what it has to be still; "" if there was none."""
    path = (root / ".ncp" / "config.toml").resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    mode = path.stat().st_mode & 0o777 if path.exists() else None
    candidate = path.with_name("config.toml.new")
    try:
        _write(candidate, text)
        # A new file gets the rights a file gets here; an existing one keeps its own.
        umask = os.umask(0)
        os.umask(umask)
        candidate.chmod(mode if mode is not None else 0o666 & ~umask)
        if (read_text(path) if path.exists() else "") != before:
            raise MigrationRefused("the configuration was changed by somebody else at the same time")
        os.replace(candidate, path)
    finally:
        candidate.unlink(missing_ok=True)


def read_text(path: Path) -> str:
    """Without a change of the line ends, so that the same bytes can go back."""
    with path.open(encoding="utf-8", newline="") as handle:
        return handle.read()


# -- helpers --------------------------------------------------------------


def _plan(root: Path, text: str, profile: str, experiments: tuple[str, ...]) -> tuple[dict[str, Any], dict[str, Any] | None]:
    block = f'[experience]\nprofile = "{profile}"\n'
    if experiments:
        block += f"experiments = [{', '.join(json.dumps(name) for name in dict.fromkeys(experiments))}]\n"
    at, old = _table(text)
    if old is None:
        new = ("" if not text else "\n" if text.endswith("\n") else "\n\n") + block
        old = ""
    else:
        new = block
    after = _spliced(text, at, old, new)
    _require_only_experience(text, after)
    now, then = _load(root, text), _load(root, after)
    same = now.experience == then.experience and "experience" in now.values
    problems = _problems(now, then)
    kept = [
        {key: entry[key] for key in ("name", "value", "reason")} for entry in effective_settings(then)["settings"]
        if entry["source"] in ("file", "environment")]
    plan = {
        "from": now.experience.profile, "from_source": effective_settings(now)["profile_source"], "to": profile,
        "changes": _changes(now, then), "kept": kept, "problems": problems,
        "edit": None if same else {"file": ".ncp/config.toml", "remove": old.strip(), "add": new.strip()},
        "applied": False,
    }
    step = None if same else {
        "at": at, "before": old, "after": new, "sha256_before": _sha(text), "sha256_after": _sha(after)}
    return plan, step


def _problems(now: NCPConfig, then: NCPConfig) -> list[dict[str, str]]:
    found = []
    if then.experience.profile != "legacy":
        if code := _unbound(then):
            found.append({"code": code, "message": "the project has no valid binding: run `ncp lifecycle setup` first"
                          if code != "no_identity" else "[principals] is empty: nobody could be told from anybody"})
        # An opt-in is not taken away silently.
        for name in EXPERIMENTS:
            if _value(now, name) and not _value(then, name):
                found.append({"code": "experiment_in_use", "message": (
                    f"{name} is switched on and would stop: use --profile advanced --experiment {name}, or remove it")})
    return found


def _unbound(config: NCPConfig) -> str | None:
    """Why the binding is not valid. Creates neither a ledger nor a store."""
    ledger = config.project_root / config.lifecycle.ledger
    if not config.lifecycle.repository_id or not ledger.exists() or (
            config.store_type == "sqlite" and not config.store_path.exists()):
        return "repository_unbound"
    try:
        require_binding(Ledger(ledger, look_only=True), config, create_store(config))
    except LifecycleError as exc:
        return exc.code
    except Exception as exc:
        if not is_outage(exc):
            raise
        return "memory_unavailable"
    return None if load_principals(config.principals_config) is not None else "no_identity"


def _value(config: NCPConfig, name: str) -> Any:
    return next(entry["value"] for entry in effective_settings(config)["settings"] if entry["name"] == name)


def _changes(now: NCPConfig, then: NCPConfig) -> list[dict[str, Any]]:
    before = {entry["name"]: entry["value"] for entry in effective_settings(now)["settings"]}
    return [{"name": entry["name"], "before": before[entry["name"]], "after": entry["value"], "reason": entry["reason"]}
            for entry in effective_settings(then)["settings"] if entry["value"] != before[entry["name"]]]


def _table(text: str) -> tuple[int, str | None]:
    """Where ``[experience]`` is and what it says, or the end of the file and None."""
    lines = text.splitlines(keepends=True)
    for first, line in enumerate(lines):
        if _HEADER.fullmatch(line.rstrip("\r\n")):
            last = first + 1
            while last < len(lines) and not _ANY_HEADER.match(lines[last]):
                last += 1
            # Blank lines and comments above the next table belong to that one.
            while last > first + 1 and (not lines[last - 1].strip() or lines[last - 1].lstrip().startswith("#")):
                last -= 1
            return sum(map(len, lines[:first])), "".join(lines[first:last])
    return len(text), None


def _spliced(text: str, at: int, old: str, new: str) -> str:
    assert text[at:at + len(old)] == old
    return text[:at] + new + text[at + len(old):]


def _require_only_experience(before: str, after: str) -> None:
    """The edit is made in the text, to keep comments. This is what makes that safe."""
    def rest(text: str) -> dict[str, Any]:
        return {name: value for name, value in tomllib.loads(text).items() if name != "experience"}

    try:
        same = rest(before) == rest(after)
    except tomllib.TOMLDecodeError:
        same = False
    if not same:
        raise MigrationRefused("[experience] is written in a way that is not edited here; change it by hand")


def _load(root: Path, text: str) -> NCPConfig:
    return config_from_values(tomllib.loads(text), project_root=root)


def _read(root: Path) -> str:
    path = root / ".ncp" / "config.toml"
    if not path.is_file():
        raise MigrationRefused("there is no .ncp/config.toml, so there is nothing to migrate")
    return read_text(path)


def _steps(record: Path, text: str) -> list[dict[str, Any]]:
    """The steps that were applied. One that was written down but never made is left out."""
    if not record.is_file():
        return []
    steps: list[dict[str, Any]] = json.loads(record.read_text(encoding="utf-8"))["steps"]
    return steps[:-1] if steps and steps[-1]["sha256_before"] == _sha(text) else steps


def _keep(record: Path, steps: list[dict[str, Any]]) -> None:
    candidate = record.with_name(record.name + ".new")
    _write(candidate, json.dumps({"steps": steps}, indent=2) + "\n")
    os.replace(candidate, record)


def _write(path: Path, text: str) -> None:
    """For the owner only: the configuration can have a token or an address in it."""
    path.unlink(missing_ok=True)
    descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as handle:
        handle.write(text)


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()
