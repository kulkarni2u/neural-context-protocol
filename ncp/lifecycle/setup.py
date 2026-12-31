"""Binding a project once: its sidecar, its ledger and its store to one repository. Repeating it changes nothing."""

from __future__ import annotations

from typing import Any

from ncp.config import NCPConfig
from ncp.integration.service import bind
from ncp.lifecycle.binding import bind_repository
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.knowledge import GuardedKnowledge, refusals
from ncp.lifecycle.ledger import Ledger


def set_up(config: NCPConfig, store: Any, *, reviewer: str, replace: bool = False) -> dict[str, bool]:
    """``{what: whether it was written}``. ``reviewer`` is an authenticated principal with ``verify``.

    Files are only created by the first set-up. A sidecar or ledger that went
    missing later has to come back from a backup: a new one would not know what
    was held, revoked or withdrawn.
    """
    settings = config.lifecycle
    if not settings.enabled:
        raise LifecycleError("lifecycle_disabled")
    path = config.project_root / settings.ledger
    first = not path.exists()
    if first and not replace and store.get_sidecar_witness("lifecycle-repository") is not None:
        raise LifecycleError("ambiguous_binding", "the store has a ledger already; restore that file")
    knowledge = GuardedKnowledge(config, store, Ledger(path))
    knowledge.reviewer(reviewer)
    sidecar = config.project_root / str(knowledge.config.knowledge.sidecar)
    if not sidecar.exists() and not first:
        raise LifecycleError("memory_unavailable", "the sidecar is missing; restore it from a backup")
    with refusals():
        bound = bind(knowledge.config, store, pipeline_id=knowledge.shared_pipeline, principal=reviewer,
                     create=not sidecar.exists(), replace=replace)
    ledger = Ledger(path, create=True)
    return {"sidecar": bound, "ledger": first, "binding": bind_repository(
        ledger, config, store, by=reviewer, replace=replace)}
