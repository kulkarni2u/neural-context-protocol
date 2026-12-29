"""What a client of ``ncp_knowledge_changes`` does with a page. It knows nothing but the contract.

Phase 6B builds the real one in Sarathi; this one shows that the contract is
enough, and the compatibility fixtures are read with it.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ncp.consistency.changes import parse_page
from ncp.consistency.errors import ConsistencyError, PageRejected

FIXTURES = Path(__file__).parents[1] / "fixtures" / "knowledge_changes_v1"
Fetch = Callable[[dict[str, Any]], Any]


def fixture(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / f"{name}.json").read_text())


@dataclass
class FeedClient:
    fetch: Fetch
    pipeline_id: str
    # Every tracked task against its live contract. True once all of them could be checked.
    check_all: Callable[[], bool] = lambda: True
    limit: int = 50
    # What would be on disk.
    cursor: str | None = None
    seen: set[str] = field(default_factory=set)
    recheck: list[str] = field(default_factory=list)
    advisory: list[str] = field(default_factory=list)
    full_checks: int = 0
    rejected: int = 0
    events: list[Any] = field(default_factory=list)

    def step(self, *, crash: bool = False) -> bool:
        """Ask for one page and handle it. True if there may be more. ``crash``: stop before the cursor is saved."""
        payload = self.fetch({"pipeline_id": self.pipeline_id, "cursor": self.cursor, "limit": self.limit})
        try:
            page = parse_page(payload, self.pipeline_id)
        except PageRejected:
            self.rejected += 1  # nothing is known, so nothing is marked as fine
            return False
        if page.resync_required:
            if not self.check_all():
                return False
            self.full_checks += 1
        for event in page.events:
            if event.event_id in self.seen:
                continue
            self.seen.add(event.event_id)
            self.events.append(event)
            tasks = self.recheck if event.signal == "recheck" else self.advisory
            if event.task_id not in tasks:
                tasks.append(event.task_id)
        if not crash:
            self.cursor = page.next_cursor
        return page.has_more

    def drain(self) -> None:
        while self.step():
            pass


def refusing(call: Callable[[], Any]) -> Any:
    try:
        return call()
    except ConsistencyError as exc:
        return {"available": False, "error": exc.code}
