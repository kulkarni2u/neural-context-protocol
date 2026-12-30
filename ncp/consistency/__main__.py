"""``python -m ncp.consistency``: demo, maintenance and operator commands.

Every command prints JSON. Exit status: 0 done, 1 not done (see ``status`` or
``checks``), 2 refused or bad input.
"""

from __future__ import annotations

import json
import signal
import threading
from pathlib import Path
from typing import Any

import click

from ncp.config import load_config
from ncp.consistency.access import ConfigDirectory, PrincipalDirectory, Scope, StaticDirectory
from ncp.consistency.demo import run_demo
from ncp.consistency.errors import ConsistencyError, InvalidInput, NotFound, StateError
from ncp.consistency.maintenance import Lease, MaintenanceLimits, MaintenanceReport
from ncp.consistency.risks import RiskPolicy
from ncp.consistency.state import Sidecar
from ncp.consistency.witness import Witness, configured_witness
from ncp.consistency.wrapper import Consistency
from ncp.principals import CAP_ADMIN, Principal
from ncp.stores.factory import create_store

_MAX_SCOPES = 100
_MAX_EXPORT = 10_000


def _operator(principal_scope: str) -> StaticDirectory:
    """Whoever can open the 0600 sidecar is its operator; the file mode is the access check."""
    directory = StaticDirectory()
    directory.grant(principal_scope, Principal("operator", "operator", None, frozenset({CAP_ADMIN})))
    return directory


def _open(
    state: Sidecar, scope: Scope, directory: PrincipalDirectory, store: Any = None, witness: Witness | None = None,
    risks: RiskPolicy | None = None,
) -> Consistency:
    return Consistency(state, store=store, directory=directory, scope=scope, witness=witness, risks=risks)


def _print(value: object) -> None:
    click.echo(json.dumps(value, sort_keys=True, default=str))


def _scopes(state: Sidecar, principal_scope: str | None, pipeline: str | None) -> list[tuple[str, str]]:
    with state.read() as connection:
        rows = connection.execute(
            "SELECT principal_scope, pipeline_id FROM contracts UNION SELECT principal_scope, pipeline_id"
            " FROM sources UNION SELECT principal_scope, pipeline_id FROM impacts UNION"
            " SELECT principal_scope, pipeline_id FROM subscriptions UNION SELECT principal_scope, pipeline_id"
            " FROM jobs ORDER BY 1, 2"
        ).fetchall()
    return [(row[0], row[1]) for row in rows
            if principal_scope in (None, row[0]) and pipeline in (None, row[1])]


def _filtered(state: Sidecar, principal_scope: str, pipeline: str) -> list[str]:
    """Principals who registered or subscribed under an access filter."""
    with state.read() as connection:
        return [row[0] for row in connection.execute(
            "SELECT DISTINCT actor FROM audit WHERE principal_scope=? AND pipeline_id=? AND action IN"
            " ('contract_registered', 'subscribed') AND json_extract(detail_json, '$.access_filtered')"
            " ORDER BY actor", (principal_scope, pipeline))]


class _Group(click.Group):
    def invoke(self, ctx: click.Context) -> Any:
        try:
            return super().invoke(ctx)
        except ConsistencyError as exc:
            _print({"error": exc.code, "message": str(exc)})
            ctx.exit(2)


_state = click.option("--state", "state_path", type=click.Path(path_type=Path), required=True,
                      help="The consistency sidecar.")
_scope = click.option("--scope", "principal_scope", required=True, help="Principal scope (team or tenant).")
_pipeline = click.option("--pipeline", required=True, help="NCP pipeline id.")
_project = click.option("--project", type=click.Path(path_type=Path, exists=True, file_okay=False),
                        help="NCP project of the sidecar; needed once it is enrolled with a witness.")


@click.group(cls=_Group, help="Opt-in consistency overlay for NCP. Starts nothing on its own.")
def main() -> None:
    pass


@main.command()
@click.option("--temporary-store", is_flag=True, required=True,
              help="Confirm that the demo uses a throwaway NCP store. It has no other mode.")
@click.option("--format", "output", type=click.Choice(["json"]), default="json")
@click.option("--state", "state_path", type=click.Path(path_type=Path), default=Path("demo.db"),
              show_default=True, help="Sidecar to write. It is kept, so `maintain --dry-run` can look at it.")
def demo(temporary_store: bool, output: str, state_path: Path) -> None:
    """Run a self-checking scenario on synthetic data."""
    if not temporary_store:
        raise click.UsageError("the demo only runs with --temporary-store")
    report = run_demo(state_path)
    click.echo(json.dumps(report, indent=2, sort_keys=True))
    if not report["ok"]:
        raise SystemExit(1)


@main.command()
@_state
@click.option("--dry-run/--apply", default=True, help="Default: report only, change nothing.")
@click.option("--scope", "principal_scope", help="Principal scope; needed with --apply.")
@click.option("--pipeline", help="NCP pipeline id; needed with --apply.")
@click.option("--project", type=click.Path(path_type=Path, exists=True, file_okay=False),
              help="NCP project with the store and [principals] to use; needed with --apply.")
@click.option("--principal", help="Principal to act as; needed with --apply.")
@click.option("--access-policy", type=click.Path(path_type=Path, exists=True, dir_okay=False),
              help="TOML file with every principal's access filter. This or --no-access-filters with --apply.")
@click.option("--no-access-filters", is_flag=True,
              help="Confirm that no principal of this sidecar is used with an access filter.")
@click.option("--every", type=click.FloatRange(min=0.1), help="Keep running with this many seconds in between.")
@click.option("--lease-seconds", type=click.FloatRange(min=1), default=60.0, show_default=True)
@click.option("--max-rows", type=click.IntRange(min=1), default=500, show_default=True)
@click.option("--max-notifications", type=click.IntRange(min=0), default=50, show_default=True)
@click.option("--max-seconds", type=click.FloatRange(min=0.1), default=30.0, show_default=True)
def maintain(
    state_path: Path, dry_run: bool, principal_scope: str | None, pipeline: str | None, project: Path | None,
    principal: str | None, access_policy: Path | None, no_access_filters: bool, every: float | None,
    lease_seconds: float, max_rows: int, max_notifications: int, max_seconds: float,
) -> None:
    """Report due maintenance, or carry it out with --apply.

    A dry run opens only the sidecar, read-only: watched sources are counted
    as unchecked, not compared with the store.
    """
    limits = MaintenanceLimits(max_rows, max_notifications, max_seconds)
    if dry_run:
        if every is not None:
            raise click.UsageError("--every needs --apply")
        state = Sidecar(state_path, read_only=True)
        found = _scopes(state, principal_scope, pipeline)
        _print({"dry_run": True, "state": str(state.path), "scopes_omitted": max(0, len(found) - _MAX_SCOPES),
                "scopes": [
                    {"scope": team, "pipeline": pipe,
                     **_open(state, Scope(team, pipe, "operator"), _operator(team)).plan(limits=limits).to_dict()}
                    for team, pipe in found[:_MAX_SCOPES]]})
        return
    if not (principal_scope and pipeline and project and principal):
        raise click.UsageError("--apply needs --scope, --pipeline, --project and --principal")
    if (access_policy is None) is not no_access_filters:
        # [principals] cannot hold access filters. Guessing "none" would warn people
        # about sources they may not read.
        raise click.UsageError("--apply needs either --access-policy FILE or --no-access-filters")
    if not state_path.exists():
        raise StateError(f"no sidecar at {state_path}")
    directory = ConfigDirectory(project, principal_scope, access_policy)
    directory.check()
    state = Sidecar(state_path)
    if no_access_filters and (filtered := _filtered(state, principal_scope, pipeline)):
        raise InvalidInput(f"these principals used an access filter, so --access-policy is needed: {filtered}")
    from ncp.integration.changes import risk_policy

    config = load_config(cwd=project)
    store = create_store(config)
    witness = configured_witness(config, store)
    guarded = _open(state, Scope(principal_scope, pipeline, principal), directory, store, witness,
                    risk_policy(config, store, state.path, directory=directory, witness=witness))
    stop = threading.Event()
    for number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(number, lambda *_: stop.set())
    lease = Lease(principal, lease_seconds)

    def show(report: MaintenanceReport) -> None:
        _print(report.to_dict())

    if every is None:
        report = guarded.run_once(dry_run=False, limits=limits, lease=lease, stop_token=stop)
        show(report)
        raise SystemExit(0 if report.status in ("completed", "budget_exhausted") else 1)
    result = guarded.worker(every, lease, stop, dry_run=False, limits=limits, on_report=show)
    _print({"ended": result.ended, "passes": result.passes, "checkpoint": result.checkpoint,
            "backlog": result.backlog})
    raise SystemExit(0 if result.ended == "stopped" else 1)


@main.command()
@_state
@click.option("--scope", "principal_scope")
@click.option("--pipeline")
def status(state_path: Path, principal_scope: str | None, pipeline: str | None) -> None:
    """Lease, position and backlog per pipeline."""
    state = Sidecar(state_path, read_only=True)
    _print([{"scope": team, "pipeline": pipe,
             **_open(state, Scope(team, pipe, "operator"), _operator(team)).maintenance_status()}
            for team, pipe in _scopes(state, principal_scope, pipeline)[:_MAX_SCOPES]])


def _pausing(
    state_path: Path, principal_scope: str, pipeline: str, reason: str, project: Path | None, paused: bool,
) -> None:
    if not state_path.exists():
        raise StateError(f"no sidecar at {state_path}")
    state = Sidecar(state_path)
    if not _scopes(state, principal_scope, pipeline):
        raise NotFound("the sidecar holds nothing for this scope and pipeline; check the spelling")
    witness = None
    if project is not None:
        config = load_config(cwd=project)
        witness = configured_witness(config, create_store(config))
    guarded = _open(state, Scope(principal_scope, pipeline, "operator"), _operator(principal_scope), witness=witness)
    (guarded.pause_maintenance if paused else guarded.unpause_maintenance)(reason)
    _print(guarded.maintenance_status())


@main.command()
@_state
@_scope
@_pipeline
@click.option("--reason", required=True)
@_project
def pause(state_path: Path, principal_scope: str, pipeline: str, reason: str, project: Path | None) -> None:
    """Stop workers of a pipeline at their next step. Holds stay in force."""
    _pausing(state_path, principal_scope, pipeline, reason, project, True)


@main.command()
@_state
@_scope
@_pipeline
@click.option("--reason", required=True)
@_project
def resume(state_path: Path, principal_scope: str, pipeline: str, reason: str, project: Path | None) -> None:
    """Let workers run again. They continue from the saved position."""
    _pausing(state_path, principal_scope, pipeline, reason, project, False)


@main.command()
@_state
@click.option("--to", "target", type=click.Path(path_type=Path), required=True)
def backup(state_path: Path, target: Path) -> None:
    """Copy a consistent snapshot to a new file."""
    _print({"backup": str(Sidecar(state_path, read_only=True).backup(target))})


@main.command()
@click.option("--from", "source", type=click.Path(path_type=Path), required=True)
@click.option("--to", "target", type=click.Path(path_type=Path), required=True)
def restore(source: Path, target: Path) -> None:
    """Restore a backup to a new path. Protected reads stay paused until `ncp knowledge reopen`."""
    _print({"restored": str(Sidecar.restore(source, target).path)})


@main.command("export-pending")
@_state
def export_pending(state_path: Path) -> None:
    """Print undelivered warnings, unfinished walks, merges and open holds, e.g. before a rollback."""
    state = Sidecar(state_path, read_only=True)
    queries = {
        "warnings": "SELECT principal_scope, pipeline_id, event_id, recipient, affected_revision, whisper_id,"
                    " impact_ref, status, attempts, expires_at FROM outbox"
                    " WHERE status IN ('pending', 'deferred', 'inflight') ORDER BY seq",
        "unfinished_walks": "SELECT principal_scope, pipeline_id, change_id, source_id, old_revision,"
                            " new_revision FROM impacts WHERE status='incomplete' ORDER BY seq",
        "unfinished_merges": "SELECT principal_scope, pipeline_id, proposal_id, request_id, status FROM proposals"
                             " WHERE status IN ('applying', 'partial') ORDER BY created_at",
        "open_holds": "SELECT principal_scope, pipeline_id, contract_id, source_id, required_revision, created_at"
                      " FROM holds WHERE status='open' ORDER BY created_at",
        "held_items": "SELECT principal_scope, pipeline_id, item_id, state, revision, reason FROM quarantines"
                      " WHERE state IN ('quarantined', 'retired') ORDER BY item_id",
    }
    out: dict[str, Any] = {"truncated": []}
    with state.read() as connection:
        for name, sql in queries.items():
            rows = connection.execute(f"{sql} LIMIT ?", (_MAX_EXPORT + 1,)).fetchall()
            out[name] = [dict(row) for row in rows[:_MAX_EXPORT]]
            if len(rows) > _MAX_EXPORT:
                out["truncated"].append(name)
    _print(out)


if __name__ == "__main__":
    main(prog_name="python -m ncp.consistency")
