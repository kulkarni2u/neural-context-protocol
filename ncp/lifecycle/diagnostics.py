"""Whether repository memory can be used here. Counts and codes; no id of an item, no text, no path of the user."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from ncp.config import NCPConfig
from ncp.experience import effective_settings
from ncp.lifecycle.binding import require_binding
from ncp.lifecycle.contract import VERSION
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.service import LifecycleService, is_outage
from ncp.stores.factory import create_store

_FIXES = {
    "lifecycle_disabled": "run `ncp lifecycle setup --repository NAME`",
    "repository_unbound": "run `ncp lifecycle setup --repository NAME`",
    "ambiguous_binding": "if the project or the store was moved, run the set-up again with --replace",
    "access_denied": "set [lifecycle] principal to one of [principals], or widen its pipelines",
    "memory_unavailable": "run `ncp doctor`; restore a missing .ncp/lifecycle.db or sidecar from a backup",
}


def diagnose(config: NCPConfig, principal: str | None = None) -> dict[str, Any]:
    report: dict[str, Any] = {"ok": False, "contract": VERSION, "checks": [],
                              "experience": effective_settings(config)}

    def check(name: str, work: Callable[[], Any]) -> Any:
        try:
            found = work()
        except Exception as exc:
            code = exc.code if isinstance(exc, LifecycleError) else "memory_unavailable" if is_outage(exc) else str(
                getattr(exc, "code", "internal_error"))
            report["checks"].append({"name": name, "ok": False, "code": code, **(
                {"fix": _FIXES[code]} if code in _FIXES else {"message": type(exc).__name__})})
            return None
        report["checks"].append({"name": name, "ok": True})
        return found

    def enabled() -> bool:
        if not config.lifecycle.enabled:
            raise LifecycleError("lifecycle_disabled")
        return True

    if not check("enabled", enabled):
        return report
    service: LifecycleService | None = check(
        "store", lambda: LifecycleService(config, create_store(config), principal=principal))
    if service is None:
        return report
    report["repository_id"] = config.lifecycle.repository_id
    check("binding", lambda: service.bounded(lambda: require_binding(service.ledger, config, service.store)))
    caller = principal or config.lifecycle.principal

    def access() -> bool:
        if caller is None:
            raise LifecycleError("access_denied", "no principal")
        service.bounded(lambda: service.knowledge.authorize(caller, service.knowledge.pipeline("status")))
        return True

    check("access", access)
    report["counts"] = check("ledger", service.ledger.counts)
    if caller is not None and all(entry["ok"] for entry in report["checks"]):
        report["may_report_changes"] = service.knowledge.may_report_changes(caller)
    report["git"] = service.knowledge.git.head() is not None if hasattr(service.knowledge, "git") else False
    report["ok"] = all(entry["ok"] for entry in report["checks"])
    return report
