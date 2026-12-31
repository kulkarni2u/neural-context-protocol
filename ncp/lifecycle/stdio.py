"""The contract for hosts in any language: one JSON request on each line of stdin, one response on a line of stdout.

UTF-8, answered in the order they come. Everything else that this process has
to say goes to stderr. Who the host acts as is decided by how the process was
started, never by a request.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import IO, Any

from ncp.lifecycle import contract
from ncp.lifecycle.errors import LifecycleError

MAX_LINE = 4 * 1024 * 1024
# Usually LifecycleService.handle.
Handle = Callable[[object], dict[str, Any]]


def disabled(request: object) -> dict[str, Any]:
    """For a project without [lifecycle]: the host hears it as an answer and goes on without memory."""
    request_id = request.get("request_id") if isinstance(request, dict) else None
    return contract.answer(request_id, error=LifecycleError("lifecycle_disabled"))


def serve(handle: Handle, requests: IO[bytes], responses: IO[bytes]) -> None:
    """Answer until stdin ends or nobody reads the answers any more."""
    while line := requests.readline(MAX_LINE + 1):
        if len(line) > MAX_LINE:
            while line and not line.endswith(b"\n"):  # the rest of it is not a request of its own
                line = requests.readline(MAX_LINE)
            response = contract.answer(None, error=LifecycleError("invalid_request", "the line is too long"))
        elif not line.strip():
            continue
        else:
            response = respond(handle, line)
        try:
            responses.write(json.dumps(response, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n")
            responses.flush()
        except BrokenPipeError:
            return


def respond(handle: Handle, line: bytes) -> dict[str, Any]:
    try:
        request = json.loads(line.decode("utf-8"), object_pairs_hook=_unique, parse_constant=_no_constant)
    except (UnicodeDecodeError, ValueError, RecursionError):
        return contract.answer(None, error=LifecycleError("invalid_request", "the line is not one JSON object in UTF-8"))
    return handle(request)


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    found = dict(pairs)
    if len(found) != len(pairs):
        raise ValueError("a name is there twice")  # two readers could take different ones
    return found


def _no_constant(name: str) -> None:
    raise ValueError(f"{name} is not JSON")
