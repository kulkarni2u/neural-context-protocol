"""What the lifecycle says now about the findings and facts that an incident rests on."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import TYPE_CHECKING

from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.ledger import Task

if TYPE_CHECKING:
    from ncp.lifecycle.service import LifecycleService

# The state of each reference it knows; ``current`` is the only one that counts. Others it leaves out.
Evidence = Callable[[Iterable[str]], Mapping[str, str]]
_OURS = ("fact_", "find_")


def lifecycle_evidence(service: LifecycleService, principal: str, revision: Callable[[], str]) -> Evidence:
    """Look up findings and facts as ``principal``, at the commit that ``revision`` names then.

    One that was withdrawn, or that ``principal`` may not see, is ``unavailable``; otherwise it is stale, superseded,
    expired, uncertain or unresolved, as ``resolve_finding`` would say.
    """
    def states(refs: Iterable[str]) -> dict[str, str]:
        mine = [ref for ref in refs if ref.startswith(_OURS)]
        if not mine:
            return {}
        findings = getattr(service.knowledge, "findings", None)
        if findings is None:
            raise LifecycleError("capability_unavailable", "[lifecycle] verified_findings is off")
        pipeline = service.knowledge.pipeline("policy")
        look = findings.look(
            Task("policy", principal, "policy", pipeline, revision(), "ncp.policy", "manual", False, "policy"))
        found = {ref: look.available(ref) for ref in mine}
        return {ref: "unavailable" if item is None else look.state(item).status for ref, item in found.items()}

    return states
