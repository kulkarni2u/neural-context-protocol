"""Run an insights analysis on a guarded snapshot and return it only if its input still holds."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any, TypeVar

from ncp.insights.models import Snapshot
from ncp.insights.snapshot import capture_snapshot_async, capture_snapshot_sync
from ncp.integration.reads import ReadInterrupted, RevalidationRequired
from ncp.integration.visibility import AsyncReadGuard, ReadGuard, TaskValidation

Result = TypeVar("Result")
_ATTEMPTS = 2


def analyze(guard: ReadGuard, function: Callable[[Snapshot], Result], *, task_id: str | None = None,
            **capture: Any) -> Result:
    """``function(snapshot)``, for a guarded snapshot captured with ``capture``.

    The snapshot is captured again afterwards. If it differs, the result is
    thrown away and made once more; if it differs again, ``ReadInterrupted``
    is raised. The same if an item expired meanwhile, unless ``capture`` names
    the ``as_of`` to judge at. With ``task_id``, that task's contract has to be VALID before
    and after, otherwise ``RevalidationRequired`` is raised. This checks; it
    does not lock: the next change can come right after the result.
    """
    for _ in range(_ATTEMPTS):
        options = _options(guard.scope.pipeline_id, capture)
        if task_id is not None:
            _require_valid(guard.validate(task_id))
        snapshot = capture_snapshot_sync(guard.own_store, guard=guard, **options)
        result = function(snapshot)
        if capture_snapshot_sync(guard.own_store, guard=guard, **options) == snapshot and (
                "as_of" in capture or not _lapsed(snapshot, options["as_of"])):
            if task_id is not None:
                _require_valid(guard.validate(task_id))
            return result
    raise ReadInterrupted()


async def analyze_async(guard: AsyncReadGuard, function: Callable[[Snapshot], Result], *,
                        task_id: str | None = None, **capture: Any) -> Result:
    """:func:`analyze` for an async store. ``function`` runs on the event loop."""
    for _ in range(_ATTEMPTS):
        options = _options(guard.scope.pipeline_id, capture)
        if task_id is not None:
            _require_valid(await guard.validate(task_id))
        snapshot = await capture_snapshot_async(guard.own_store, guard=guard, **options)
        result = function(snapshot)
        if await capture_snapshot_async(guard.own_store, guard=guard, **options) == snapshot and (
                "as_of" in capture or not _lapsed(snapshot, options["as_of"])):
            if task_id is not None:
                _require_valid(await guard.validate(task_id))
            return result
    raise ReadInterrupted()


def _options(pipeline_id: str, capture: dict[str, Any]) -> dict[str, Any]:
    return {"scope_id": pipeline_id, "policy_revision": "guarded", "as_of": datetime.now(timezone.utc), **capture}


def _lapsed(snapshot: Snapshot, since: datetime) -> bool:
    """Whether an item began or ceased to apply since then. Nobody writes that, so a comparison does not show it."""
    now = datetime.now(timezone.utc)
    return any(at is not None and since < at <= now
               for item in snapshot.observations for at in (item.expiry, item.valid_to, item.valid_from))


def _require_valid(validation: TaskValidation) -> None:
    if validation.requires_revalidation:
        raise RevalidationRequired(validation)
