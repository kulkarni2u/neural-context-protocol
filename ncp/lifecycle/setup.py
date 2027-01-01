"""Binding a project once: its sidecar, its ledger and its store to one repository. Repeating it changes nothing."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from ncp.config import IntelligenceConfig, LifecycleConfig, NCPConfig
from ncp.integration.service import bind
from ncp.lifecycle.binding import MARK, bind_repository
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
    if first and not replace and store.get_sidecar_witness(MARK) is not None:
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


def check_first(config: NCPConfig, given: Mapping[str, Any], store: Any, *, repository_id: str, replace: bool) -> bool:
    """Whether this is the first set-up of a new project. Only that one gets the profile ``standard``.

    Called before anything is written. ``given`` is the configuration file.
    Anything that NCP has kept here, or a table that says how it is used, makes
    it an existing project: that one stays as it is until it is migrated.
    """
    raw = store.get_sidecar_witness(MARK) if hasattr(store, "get_sidecar_witness") else None
    if raw is not None and "lifecycle" not in given:
        if json.loads(raw)["repository_id"] != repository_id:
            raise LifecycleError("ambiguous_binding", "the store belongs to another repository")
        if not (config.project_root / LifecycleConfig().ledger).exists() and not replace:
            raise LifecycleError("ambiguous_binding", "the store has a ledger already; restore that file")
    if raw is not None or {"experience", "lifecycle", "knowledge", "intelligence"} & set(given):
        return False
    files = (LifecycleConfig().ledger, LifecycleConfig().sidecar, IntelligenceConfig().ledger)
    if any((config.project_root / name).exists() for name in files):
        return False
    return not store.list_chunks(limit=1)["chunks"] and not store.list_turns(limit=1)
