"""The contract as one MCP tool. It is the same service, but it never promises automatic delivery.

The server cannot see whether a caller is a host that builds the request or a
model that asked for a tool. So every task that is started here is ``manual``,
whatever the caller says about itself. A host that wraps the model call uses
the SDK or stdio.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, Protocol

from ncp.config import NCPConfig
from ncp.lifecycle import contract
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.service import LifecycleService, is_outage


class _Named(Protocol):
    @property
    def name(self) -> str: ...


def lifecycle_handler(
    config: NCPConfig, store: Any, caller: Callable[[], _Named | None],
) -> Callable[[dict[str, object]], object]:
    """The handler of ``ncp_lifecycle``. ``caller`` is who the transport has authenticated, or None on stdio."""
    service: list[LifecycleService] = []

    def handle(arguments: dict[str, object]) -> object:
        request_id = arguments.get("request_id")
        try:
            if not service:
                service.append(LifecycleService(config, store))
        except Exception as exc:
            if not isinstance(exc, LifecycleError) and not is_outage(exc):
                raise
            return contract.answer(request_id, error=exc if isinstance(exc, LifecycleError) else LifecycleError(
                "memory_unavailable"))
        found = caller()
        return service[0].handle(_manual(arguments), principal=None if found is None else found.name)

    return handle


def _manual(request: Mapping[str, object]) -> dict[str, object]:
    """The same request, without the claim that the host changes its input. Anything malformed is left for the service."""
    out = dict(request)
    payload = out.get("payload")
    if out.get("event") != "on_task_start" or not isinstance(payload, Mapping):
        return out
    host = payload.get("host")
    capabilities = host.get("capabilities") if isinstance(host, Mapping) else None
    if isinstance(host, Mapping) and isinstance(capabilities, Mapping) and capabilities.get("modify_input") is True:
        out["payload"] = {**payload, "host": {**host, "capabilities": {**capabilities, "modify_input": False}}}
    return out
