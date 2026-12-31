"""A fake provider: it answers without a model or a network, and ends a call badly if it was told to."""

from __future__ import annotations

import json
from typing import Any


class Cancelled(KeyboardInterrupt):
    """The user stopped the call."""


ENDINGS = {"timeout": TimeoutError, "error": RuntimeError, "cancel": Cancelled}


class FakeProvider:
    def __init__(self, ending: str = "ok") -> None:
        self.ending = ending
        # The body of every request, as it went over the wire.
        self.sent: list[str] = []

    def send(self, messages: list[dict[str, Any]], tools: list[Any]) -> str:
        self.sent.append(json.dumps({"model": "fake", "messages": messages, "tools": tools}, ensure_ascii=False))
        ending, self.ending = self.ending, "ok"  # only the first call
        if ending in ENDINGS:
            raise ENDINGS[ending]("the fake provider was told to")
        return "Done."
