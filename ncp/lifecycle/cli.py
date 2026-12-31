"""``ncp lifecycle``: set-up, the stdio server, diagnostics, and the decisions of a reviewer."""

from __future__ import annotations

import json
import os
import secrets
import sys
import tomllib
from collections.abc import Callable
from pathlib import Path
from typing import Any

import click

from ncp.config import NCPConfig, find_project_root, load_config
from ncp.consistency.errors import ConsistencyError
from ncp.lifecycle.contract import published
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.review import Review, ReviewRefused
from ncp.lifecycle.service import LifecycleService, log_to_stderr
from ncp.principals import hash_token
from ncp.stores.base import NCPStoreError
from ncp.stores.factory import create_store

TOKEN_VARIABLE = "NCP_REVIEWER_TOKEN"


@click.group("lifecycle")
def lifecycle_group() -> None:
    """Repository memory across harnesses (experimental, opt-in with [lifecycle])."""


def _cwd(command: Any) -> Any:
    return click.option("--cwd", type=click.Path(path_type=Path, file_okay=False, exists=True), default=None,
                        help="Project directory (default: current).")(command)


def _run(work: Callable[[], Any]) -> Any:
    """Refusals as JSON with exit status 2. A store error is named by its kind: its text can have a DSN in it."""
    try:
        return work()
    except (LifecycleError, ReviewRefused, ConsistencyError) as exc:
        code = getattr(exc, "code", "refused")
        click.echo(json.dumps({"error": code, "message": str(exc)}, indent=2))
    except NCPStoreError as exc:
        click.echo(json.dumps({"error": "memory_unavailable", "message": type(exc).__name__}, indent=2))
    except (OSError, ValueError) as exc:
        raise click.UsageError(str(exc)) from exc
    raise SystemExit(2)


def _echo(value: Any) -> None:
    click.echo(json.dumps(value, indent=2, ensure_ascii=False))


def _config(cwd: Path | None) -> NCPConfig:
    return load_config(cwd=cwd or Path.cwd())


def _service(cwd: Path | None, principal: str | None = None) -> LifecycleService:
    config = _config(cwd)
    if not config.lifecycle.enabled:
        raise LifecycleError("lifecycle_disabled", "run `ncp lifecycle setup` first")
    return LifecycleService(config, create_store(config), principal=principal)


# -- set-up ---------------------------------------------------------------


@lifecycle_group.command("setup")
@_cwd
@click.option("--repository", required=True, help="A stable name for the repository, such as 'payments'.")
@click.option("--harness", "harnesses", multiple=True, help="A harness that will use it. Repeatable; the first one is "
                                                            "who a local process acts as.")
@click.option("--reviewer", default="reviewer", show_default=True, help="Who verifies facts.")
@click.option("--replace", is_flag=True, help="Bind again after the project or the store was moved.")
def setup_command(cwd: Path | None, repository: str, harnesses: tuple[str, ...], reviewer: str, replace: bool) -> None:
    """Bind this project, its store and a ledger to one repository. Repeating it changes nothing.

    Adds [lifecycle] and, if there are none, [principals] to .ncp/config.toml.
    New tokens are shown once.
    """
    from ncp.lifecycle.setup import set_up

    def work() -> dict[str, Any]:
        tokens = _configure(cwd or Path.cwd(), repository, harnesses or ("harness",), reviewer)
        config = _config(cwd)
        if config.lifecycle.repository_id != repository:
            raise ReviewRefused(f"[lifecycle] names another repository already: {config.lifecycle.repository_id}")
        wrote = set_up(config, create_store(config), reviewer=reviewer, replace=replace)
        return {"repository_id": repository, "principal": config.lifecycle.principal, "written": wrote,
                **({"tokens": tokens, "note": f"Shown once. The reviewer's goes in {TOKEN_VARIABLE} or a password "
                                              "manager; a harness needs its own only over HTTP."} if tokens else {})}

    _echo(_run(work))


def _configure(cwd: Path, repository: str, harnesses: tuple[str, ...], reviewer: str) -> dict[str, str]:
    """Add the missing tables at the end of the project's configuration. Returns new tokens, which are not stored."""
    path = find_project_root(cwd) / ".ncp" / "config.toml"
    text = path.read_text(encoding="utf-8") if path.exists() else ""
    present = tomllib.loads(text)
    added, tokens = [], {}
    if "lifecycle" not in present:
        added.append(f"[lifecycle]\nenabled = true\nrepository_id = {json.dumps(repository)}\n"
                     f"principal = {json.dumps(harnesses[0])}\n")
    if not present.get("principals"):
        for name in dict.fromkeys([*harnesses, reviewer]):
            tokens[name] = secrets.token_urlsafe(32)
            more = 'capabilities = ["verify"]\n' if name == reviewer else ""
            added.append(f"[principals.{json.dumps(name)}]\nagent_id = {json.dumps(name)}\n"
                         f'token_sha256 = "{hash_token(tokens[name])}"\n{more}')
    if added:
        merged = "\n".join([text.rstrip("\n"), *added] if text.strip() else added)
        # Checked as a whole before the file is touched.
        candidate = path.with_name("config.toml.new")
        path.parent.mkdir(parents=True, exist_ok=True)
        candidate.write_text(merged, encoding="utf-8")
        try:
            read = load_config(candidate, cwd=cwd)
            read.lifecycle
            from ncp.principals import load_principals

            load_principals(read.principals_config)
            if path.exists():
                candidate.chmod(path.stat().st_mode & 0o777)
            os.replace(candidate, path)
        finally:
            candidate.unlink(missing_ok=True)
    return tokens


# -- running --------------------------------------------------------------


@lifecycle_group.command("serve")
@_cwd
@click.option("--stdio", is_flag=True, required=True, help="Requests on stdin, responses on stdout, logs on stderr.")
@click.option("--principal", default=None, help="Who the host acts as (default: [lifecycle].principal).")
def serve_command(cwd: Path | None, stdio: bool, principal: str | None) -> None:
    """Speak version 1 of the contract with one host: a JSON object on each line."""
    from ncp.lifecycle.stdio import Handle, disabled, serve

    responses = sys.stdout.buffer
    sys.stdout = sys.stderr  # nothing but responses may get between the lines
    log_to_stderr()
    try:
        config = _config(cwd)
        handle: Handle = disabled if not config.lifecycle.enabled else _service(cwd, principal).handle
    except (LifecycleError, ConsistencyError, NCPStoreError, OSError, ValueError) as exc:
        click.echo(f"ncp lifecycle: {exc if not isinstance(exc, NCPStoreError) else type(exc).__name__}", err=True)
        raise SystemExit(2) from None
    try:
        serve(handle, sys.stdin.buffer, responses)
    except KeyboardInterrupt:
        pass


@lifecycle_group.command("status")
@_cwd
@click.option("--principal", default=None, help="Check for this principal (default: [lifecycle].principal).")
def status_command(cwd: Path | None, principal: str | None) -> None:
    """Whether repository memory can be used, and why not. Counts only, no ids and no text. Exit 1 if it cannot."""
    from ncp.lifecycle.diagnostics import diagnose

    report = _run(lambda: diagnose(_config(cwd), principal))
    _echo(report)
    if not report["ok"]:
        raise SystemExit(1)


@lifecycle_group.command("change")
@_cwd
@click.option("--from", "old", required=True, help="The revision before, as a full SHA.")
@click.option("--to", "new", required=True, help="The revision after, as a full SHA.")
@click.option("--path", "paths", multiple=True, help="A path that differs. Repeatable. Left out: git is asked.")
@click.option("--kind", type=click.Choice(["merge", "revision"]), default="merge", show_default=True)
@click.option("--principal", default=None, help="One of [lifecycle].change_principals. Left out: a reviewer's token.")
def change_command(cwd: Path | None, old: str, new: str, paths: tuple[str, ...], kind: str,
                   principal: str | None) -> None:
    """Report a merge, for example from CI. Facts that rest on a changed file wait for a reviewer."""
    def work() -> dict[str, Any]:
        service = _service(cwd)
        caller = principal or _reviewer(service)
        payload = {"repository_id": service.settings.repository_id, "old_revision": old, "new_revision": new,
                   "affected_paths": list(paths) or None, "kind": kind}
        # The same report twice, by two jobs or a retry, is one report.
        name = "-".join([kind, old[:40], new[:40], hash_token(json.dumps(sorted(paths)))[:16]])
        return service.call("on_repository_change", f"cli-{name}", payload, principal=caller)[0]

    _echo(_run(work))


@lifecycle_group.command("schema")
@click.option("--examples", is_flag=True, help="Example requests and responses instead.")
def schema_command(examples: bool) -> None:
    """Print the JSON Schema of the contract."""
    _echo(published("examples.v1.json" if examples else "v1.json"))


# -- reviewing ------------------------------------------------------------


@lifecycle_group.group("review")
def review_group() -> None:
    """Decide what becomes a fact of the repository. Needs a reviewer's token."""


def _reviewer(service: LifecycleService) -> str:
    """The principal whose token this is. It comes from the environment or a hidden prompt, not from an argument."""
    from ncp.principals import load_principals

    token = os.environ.get(TOKEN_VARIABLE) or click.prompt("Reviewer token", hide_input=True, err=True)
    registry = load_principals(service.config.principals_config)
    found = None if registry is None else registry.resolve_token(str(token).strip())
    if found is None:
        raise LifecycleError("access_denied")
    return found.name


def _review(cwd: Path | None) -> Review:
    service = _service(cwd)
    return service.review(_reviewer(service))


@review_group.command("list")
@_cwd
def review_list_command(cwd: Path | None) -> None:
    """What waits for a decision, oldest first."""
    _echo(_run(lambda: _review(cwd).waiting()))


@review_group.command("show")
@_cwd
@click.argument("candidate_id")
def review_show_command(cwd: Path | None, candidate_id: str) -> None:
    """One finding, its evidence, and whether git has that evidence."""
    _echo(_run(lambda: _review(cwd).show(candidate_id)))


@review_group.command("facts")
@_cwd
def review_facts_command(cwd: Path | None) -> None:
    """Every fact that was published, and whether it still holds."""
    _echo(_run(lambda: _review(cwd).facts()))


@review_group.command("publish")
@_cwd
@click.argument("candidate_id")
@click.option("--revision", required=True, help="The merged revision it was verified against, as a full SHA.")
@click.option("--statement", default=None, help="What everybody in the repository may read.")
@click.option("--as-written", is_flag=True, help="Use the text of the finding: you have read it and it may be shared.")
@click.option("--mandatory", is_flag=True, help="A call it applies to is blocked if it cannot be shown.")
@click.option("--supersedes", default=None, metavar="FACT", help="The fact this one replaces.")
@click.option("--distinct-from", multiple=True, metavar="FACT", help="A similar fact that is true as well.")
@click.option("--valid-days", type=float, default=None, help="Withhold it after this many days.")
@click.option("--attest", is_flag=True, help="Vouch for the evidence yourself where git cannot answer.")
def review_publish_command(
    cwd: Path | None, candidate_id: str, revision: str, statement: str | None, as_written: bool, mandatory: bool,
    supersedes: str | None, distinct_from: tuple[str, ...], valid_days: float | None, attest: bool,
) -> None:
    """Publish a statement as a verified fact of the repository. The private finding stays private."""
    if (statement is None) != as_written:
        raise click.UsageError("give a --statement, or say --as-written")

    def work() -> dict[str, Any]:
        review = _review(cwd)
        shown = review.show(candidate_id)
        files = {e["ref"].partition("::" if e["kind"] == "test" else "#")[0] for e in shown["evidence"]}
        return review.publish(
            statement or shown["text"], candidate_id=candidate_id, revision=revision, symbols=shown["symbols"],
            evidence=[{"kind": e["kind"], "ref": e["ref"]} for e in shown["evidence"]],
            paths=[p for p in shown["paths"] if p not in files] or shown["paths"], mandatory=mandatory,
            supersedes=supersedes, distinct_from=distinct_from, valid_days=valid_days, attest=attest)

    _echo(_run(work))


@review_group.command("reject")
@_cwd
@click.argument("candidate_id")
def review_reject_command(cwd: Path | None, candidate_id: str) -> None:
    """Take a candidate out of the queue. Nothing is published."""
    _run(lambda: _review(cwd).reject(candidate_id))
    _echo({"candidate_id": candidate_id, "state": "rejected"})


@review_group.command("revoke")
@_cwd
@click.argument("fact_id")
def review_revoke_command(cwd: Path | None, fact_id: str) -> None:
    """Withdraw a fact for good, with everything that was made from it."""
    _run(lambda: _review(cwd).revoke(fact_id))
    _echo({"item_id": fact_id, "state": "revoked"})


@review_group.command("revalidate")
@_cwd
@click.argument("fact_id")
@click.option("--revision", required=True, help="The revision its evidence was checked against, as a full SHA.")
@click.option("--statement", default=None, help="The new wording, if it changed.")
@click.option("--attest", is_flag=True, help="Vouch for the evidence yourself where git cannot answer.")
def review_revalidate_command(cwd: Path | None, fact_id: str, revision: str, statement: str | None,
                              attest: bool) -> None:
    """Publish a fact again after what it rests on has changed."""
    _echo(_run(lambda: _review(cwd).revalidate(fact_id, revision=revision, statement=statement, attest=attest)))


@review_group.command("load")
@_cwd
@click.argument("manifest", type=click.File("r", encoding="utf-8"))
@click.option("--reviewed", default=None, metavar="DIGEST", help="The digest of the plan you have read. Without it, "
                                                                 "only the plan is shown.")
@click.option("--attest", is_flag=True, help="Vouch for the evidence yourself where git cannot answer.")
def review_load_command(cwd: Path | None, manifest: Any, reviewed: str | None, attest: bool) -> None:
    """Start a repository with facts from a JSON file: first look at the plan, then load exactly that."""
    def work() -> Any:
        given = json.loads(manifest.read())
        review = _review(cwd)
        return review.plan(given, attest=attest) if reviewed is None else review.load(given, reviewed, attest=attest)

    _echo(_run(work))
