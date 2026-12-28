"""Knowledge reports: the one implementation behind Python, ``ncp knowledge`` and the MCP tools.

:func:`status`, :func:`coverage` and :func:`debt` take a guard and return plain
JSON values in a fixed order. They read only. Quarantine, release and merge
decisions are not here: they belong to :class:`ncp.consistency.Consistency`.

:class:`KnowledgeService` builds the guards from ``[knowledge]`` in the
project's configuration.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any, TypeVar

from pydantic import ValidationError

from ncp.config import NCPConfig
from ncp.consistency.access import ConfigDirectory, PrincipalDirectory, Scope, authorize, require_token
from ncp.consistency.clock import Clock
from ncp.consistency.errors import AccessDenied, InvalidInput
from ncp.consistency.state import Sidecar
from ncp.consistency.witness import configured_witness
from ncp.insights.coverage import Checklist, RequirementSpec
from ncp.insights.coverage import coverage as assess_coverage
from ncp.insights.debt import rank_issues
from ncp.integration.analysis import analyze
from ncp.integration.binding import bind_sidecar
from ncp.integration.findings import Findings
from ncp.integration.reads import ReadInterrupted
from ncp.integration.visibility import ReadGuard, Visibility, VisibilityUnavailable

_T = TypeVar("_T")

MAX_REQUIREMENTS = 100
MAX_ISSUES = 100
# Readable chunks one report looks at. If there are more, the report says it is not complete.
MAX_CHUNKS = 1000
MAX_BYTES = 16_384
_MAX_IDS = 10
_MAX_WARNINGS = 20
_NO_FILTERS = "none"


# -- the reports ----------------------------------------------------------


def status(*, guard: ReadGuard, task_id: str | None = None) -> dict[str, Any]:
    """What is unresolved in the guard's scope, and whether one task's assumptions still hold.

    Open holds are counted for reviewers only; for anybody else the key is
    missing, whether or not there are any.
    """
    grant = authorize(guard.visibility.directory, guard.scope)
    # A report changes nothing: what it finds changed is recorded when the change is ingested or the task runs.
    validation = None if task_id is None else guard.validate(task_id, record=False)
    findings = guard.findings()
    kinds = [item.kind for item in findings.items]
    report: dict[str, Any] = {
        "pipeline_id": guard.scope.pipeline_id,
        "as_of": _iso(guard.visibility.clock.now()),
        "complete": findings.walks_complete,
        "truncated": False,
        "unresolved_impacts": kinds.count("unresolved_impact"),
        "requires_revalidation": False,
    }
    if grant.is_reviewer:
        report["open_holds"] = kinds.count("open_hold")
    if validation is not None:
        task = validation.to_dict()
        report["task"] = {
            **task, "checked_at": _iso(validation.checked_at),
            "warning_count": len(task["warnings"]), "warnings": task["warnings"][:_MAX_WARNINGS],
        }
        report["truncated"] = len(task["warnings"]) > _MAX_WARNINGS
        report["requires_revalidation"] = validation.requires_revalidation
    return report


def coverage(
    requirements: Sequence[Mapping[str, Any]], *, guard: ReadGuard, checklist_id: str = "explicit",
    checklist_version: str = "1",
) -> dict[str, Any]:
    """Which of these requirements the readable evidence supports. See :mod:`ncp.insights.coverage`."""
    pipeline_id = guard.scope.pipeline_id
    if isinstance(requirements, (str, bytes)) or not isinstance(requirements, Sequence) or not (
            0 < len(requirements) <= MAX_REQUIREMENTS):
        raise InvalidInput(f"requirements must be a list of 1 to {MAX_REQUIREMENTS} items")
    try:
        checklist = Checklist(
            checklist_id=checklist_id, version=checklist_version,
            requirements=tuple(RequirementSpec(**{"scope_id": pipeline_id, **item}) for item in requirements),
        )
    except (TypeError, ValidationError) as exc:
        raise InvalidInput(f"invalid requirements: {_first_error(exc)}") from exc
    findings, found = _with_findings(guard, lambda _: analyze(
        guard, lambda snapshot: assess_coverage(checklist, snapshot, snapshot.as_of), limit=MAX_CHUNKS))
    raw = found.to_dict()
    groups = ("verified", "contested", "stale", "unverified", "missing", "unknown")
    items = [_short(item, "root_ids", "evidence_ids") for group in groups for item in raw[group]]
    items.sort(key=lambda item: (item["scope_id"], item["key"]))
    return _bounded({
        "pipeline_id": pipeline_id, "as_of": raw["as_of"], 
        "complete": raw["search_complete"] and findings.walks_complete,
        "checklist_id": raw["checklist_id"], "checklist_version": raw["checklist_version"],
        "assessed": raw["assessed"], "coverage_ratio": raw["coverage_ratio"], "reasons": raw["reasons"],
        "counts": {group: len(raw[group]) for group in groups}, "requirements": items,
    }, "requirements")


def debt(*, guard: ReadGuard, limit: int = 20) -> dict[str, Any]:
    """Ranked context debt: conflicts, stale and weak sources, and unresolved consistency findings."""
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= MAX_ISSUES:
        raise InvalidInput(f"limit must be an integer from 1 to {MAX_ISSUES}")
    findings, (complete, found) = _with_findings(guard, lambda current: analyze(
        guard, lambda snapshot: (
            snapshot.search_complete and snapshot.task_list_complete, rank_issues(snapshot, findings=current)),
        limit=MAX_CHUNKS))
    raw = found.to_dict()
    gaps, unknown = raw["incomplete_coverage"], raw["unknown_utility_ids"]
    return _bounded({
        "pipeline_id": guard.scope.pipeline_id, "as_of": raw["as_of"],
        "complete": complete and findings.walks_complete, "issue_count": len(raw["issues"]),
        "issues": [_short(item, "affected_tasks") for item in raw["issues"][:limit]],
        "incomplete_coverage_count": len(gaps), "incomplete_coverage": gaps[:limit],
        "unknown_utility_count": len(unknown), "unknown_utility_ids": unknown[:limit],
        "truncated": max(len(raw["issues"]), len(gaps), len(unknown)) > limit,
    }, "unknown_utility_ids", "incomplete_coverage", "issues")


def _with_findings(guard: ReadGuard, analysis: Callable[[Findings], _T]) -> tuple[Findings, _T]:
    """An analysis with the findings that applied throughout it."""
    for _ in range(2):
        findings = guard.findings()
        result = analysis(findings)
        if guard.findings() == findings:
            return findings, result
    raise ReadInterrupted()


def answer(report: Callable[[], dict[str, Any]]) -> dict[str, Any]:
    """``{"available": true, ...}``, or a fixed refusal that says nothing about what is protected."""
    try:
        return {"available": True, **report()}
    except (AccessDenied, ReadInterrupted, VisibilityUnavailable) as exc:
        return {"available": False, "error": exc.code}


# -- building guards --------------------------------------------------------


class KnowledgeService:
    """The guards of one project, as ``[knowledge]`` describes them.

    Nothing is opened before the first read, and a sidecar or policy file that
    is repaired or changed later takes effect on the next one.
    """

    def __init__(self, config: NCPConfig, store: Any, *, directory: PrincipalDirectory | None = None,
                 clock: Clock | None = None) -> None:
        settings = config.knowledge
        if not settings.enabled:
            raise InvalidInput("[knowledge] is not enabled")
        if directory is None and not config.principals_config:
            # Over HTTP nobody would be authenticated, and everybody would read as the configured principal.
            raise InvalidInput("[knowledge] needs [principals]")
        self.principal_scope = str(settings.principal_scope)
        self._principal = settings.principal
        self._visibility = Visibility(
            config.project_root / settings.sidecar, store=store, project=config.project_root,
            directory=directory or knowledge_directory(config), config=config, clock=clock,
            strict=settings.strict_checks, witness=configured_witness(config, store),
        )

    def guard(self, pipeline_id: object, principal: str | None = None) -> ReadGuard:
        """The guard for one pipeline. ``principal`` is an authenticated name, never a caller's claim."""
        name = principal or self._principal
        if name is None:
            raise AccessDenied("no authenticated principal")
        if not isinstance(pipeline_id, str) or not pipeline_id:
            raise InvalidInput("pipeline_id is required while [knowledge] is enabled")
        return self._visibility.guard(
            Scope(self.principal_scope, require_token(pipeline_id, "pipeline_id"), name))


def knowledge_directory(config: NCPConfig) -> ConfigDirectory:
    settings = config.knowledge
    policy = None if settings.access_policy == _NO_FILTERS else config.project_root / str(settings.access_policy)
    return ConfigDirectory(config.project_root, str(settings.principal_scope), policy)


def bind(config: NCPConfig, store: Any, *, pipeline_id: str, principal: str, create: bool = False,
         replace: bool = False) -> bool:
    """Operator set-up: bind the configured sidecar to this project and store, for all pipelines.

    ``principal`` has to be a reviewer in ``pipeline_id``.

    Only ``create`` makes a new, empty sidecar. Use it once: if the file went
    missing later, bring it back from a backup, because an empty one holds nothing.
    """
    settings = config.knowledge
    path = config.project_root / settings.sidecar
    if create and path.exists():
        raise InvalidInput("the sidecar exists already; bind it without creating it")
    return bind_sidecar(
        Sidecar(path, create=create, witness=configured_witness(config, store)), store=store, project=config.project_root,
        directory=knowledge_directory(config), scope=Scope(str(settings.principal_scope), pipeline_id, principal),
        replace=replace,
    )


# -- output ---------------------------------------------------------------


def _iso(at: float) -> str:
    return datetime.fromtimestamp(at, timezone.utc).isoformat()


def _short(item: dict[str, Any], *keys: str) -> dict[str, Any]:
    """Long id lists cut, with their full length next to them."""
    out = dict(item)
    for key in keys:
        out[f"{key.removesuffix('s')}_count"] = len(item[key])
        out[key] = item[key][:_MAX_IDS]
    return out


def _bounded(report: dict[str, Any], *lists: str) -> dict[str, Any]:
    """At most MAX_BYTES of JSON: entries are dropped from the end of ``lists``, the first list first."""
    out = {"truncated": False, **report}
    size = len(json.dumps(out))
    for key in lists:
        while size > MAX_BYTES and out[key]:
            size -= len(json.dumps(out[key][-1])) + 2
            out[key] = out[key][:-1]
            out["truncated"] = True
    return out


def _first_error(exc: Exception) -> str:
    if isinstance(exc, ValidationError):
        found = exc.errors(include_input=False, include_url=False)[0]
        return f"{'.'.join(str(part) for part in found['loc'])}: {found['msg']}"
    return "every item must be an object"
