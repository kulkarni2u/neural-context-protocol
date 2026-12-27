"""What a caller may know about open work in the consistency sidecar, for the debt report.

A reviewer sees open holds. Everybody else sees only that a task of their own
rests on something that changed, and the change's source only if they may read
it. Nothing here counts or names what was left out.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from ncp.consistency.access import authorize

if TYPE_CHECKING:
    from ncp.integration.visibility import ReadGuard

FindingKind = Literal["open_hold", "unresolved_impact"]


@dataclass(frozen=True, slots=True)
class Finding:
    """One cause and the distinct tasks it affects. ``cause_id`` is a chunk id or ``task:<task id>``."""

    kind: FindingKind
    cause_id: str
    task_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Findings:
    """What one principal may know in one pipeline. Not for a report to anybody else."""

    pipeline_id: str
    principal: str
    items: tuple[Finding, ...] = ()
    walks_complete: bool = True


def load_findings(guard: ReadGuard) -> Findings:
    """Open holds, unresolved impacts and whether every impact walk is finished, for this guard."""
    visibility, scope, narrowed = guard.visibility, guard.scope, guard.access_filter
    grant = authorize(visibility.directory, scope)
    with visibility.reading(scope) as connection:
        held = {
            str(row["item_id"]): set(json.loads(row["covered_json"]))
            for row in connection.execute(
                "SELECT item_id, covered_json FROM quarantines WHERE principal_scope=? AND pipeline_id=?"
                " AND state='quarantined'", scope.key)
        }
        impacts = [
            (str(row["source_id"]), str(row["task"]))
            for row in connection.execute(
                "SELECT DISTINCT h.source_id, c.task FROM holds h JOIN contracts c USING"
                " (principal_scope, pipeline_id, contract_id) WHERE h.principal_scope=? AND h.pipeline_id=?"
                " AND h.status='open' AND c.status='active' AND (? OR c.principal=?)",
                (*scope.key, grant.is_reviewer, scope.principal))
        ]
        dependents = [
            (str(row["source_id"]), str(row["task"]))
            for row in connection.execute(
                "SELECT DISTINCT a.source_id, c.task FROM assumptions a JOIN contracts c USING"
                " (principal_scope, pipeline_id, contract_id) WHERE a.principal_scope=? AND a.pipeline_id=?"
                " AND c.status='active' AND (? OR c.principal=?)",
                (*scope.key, grant.is_reviewer, scope.principal))
        ]
        walks_complete = connection.execute(
            "SELECT 1 FROM impacts WHERE principal_scope=? AND pipeline_id=? AND status='incomplete' LIMIT 1", scope.key,
        ).fetchone() is None

    causes: dict[tuple[FindingKind, str], set[str]] = {}
    held_by: dict[str, str] = {}
    if grant.is_reviewer:
        for item_id, record in visibility.sources.records(sorted(held)).items():
            chunk: object = record.get("chunk")
            if chunk is None or not grant.can_see(record["chunk"], scope.pipeline_id):
                continue
            if narrowed is not None and not narrowed.allows_chunk(record["chunk"]):
                continue
            causes[("open_hold", item_id)] = set()
            held_by.update(dict.fromkeys(held[item_id], item_id))
        for source_id, task in dependents:
            if source_id in held_by:
                causes[("open_hold", held_by[source_id])].add(task)
    readable = guard.resolve([source_id for source_id, _ in impacts])
    for source_id, task in impacts:
        if source_id in held_by:
            causes[("open_hold", held_by[source_id])].add(task)  # one cause, reported once
        else:
            cause = source_id if source_id in readable else f"task:{task}"
            causes.setdefault(("unresolved_impact", cause), set()).add(task)
    return Findings(scope.pipeline_id, scope.principal, _sorted(causes), walks_complete)


def _sorted(causes: Mapping[tuple[FindingKind, str], set[str]]) -> tuple[Finding, ...]:
    return tuple(Finding(kind, cause, tuple(sorted(tasks))) for (kind, cause), tasks in sorted(causes.items()))
