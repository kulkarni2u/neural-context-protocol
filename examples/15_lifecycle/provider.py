"""A fake provider: it answers without a model or a network, and says how the call ended if it was told to."""

from __future__ import annotations

import json
from typing import Any


class FakeProvider:
    def __init__(self, ending: str = "ok") -> None:
        self.ending = ending
        # The body of every request, as it went over the wire.
        self.sent: list[str] = []

    def send(self, messages: list[dict[str, Any]], tools: list[Any]) -> str:
        self.sent.append(json.dumps({"model": "fake", "messages": messages, "tools": tools}, ensure_ascii=False))
        if self.ending == "timeout":
            raise TimeoutError("the fake provider is late")
        if self.ending == "error":
            raise RuntimeError("the fake provider has failed")
        return "Done."
