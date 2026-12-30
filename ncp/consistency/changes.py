"""The change feed: which of a principal's tasks need another look, for a client that asks again and again.

A record is written in the transaction that makes the change, so neither exists
without the other. It names a task, never a source. Each principal has a stream
of its own per pipeline, about its own contracts.

Off until a reviewer turns it on for a sidecar. The switch is in the file: every
process that writes to it records changes from then on, whatever its
configuration says, so no writer can leave a gap that nobody notices.

A cursor is opaque. It is good for one project, principal, pipeline and
*generation*: turning the feed on or recovering the sidecar from a backup starts
a new one. A cursor that cannot be continued from without a gap is answered with
a fresh one and ``resync_required``, never with a partial page.
"""

from __future__ import annotations

import json
import math
import re
import secrets
import sqlite3
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from ncp.consistency.access import PrincipalDirectory, Scope, authorize
from ncp.consistency.clock import Clock
from ncp.consistency.errors import CursorRejected, FeedOff, InvalidInput, PageRejected
from ncp.consistency.state import Sidecar, digest, dumps, version_of
from ncp.consistency.witness import last_recovery, sidecar_scope

VERSION = 1
MAX_PAGE = 100
DEFAULT_PAGE = 50
Kind = Literal["source_changed", "hold_changed", "contract_changed", "expiry_risk", "drift_risk"]
# What a client has to do about it, and why. Only ``recheck`` may lead to a pause, and only by way of a check.
KINDS: dict[str, tuple[str, str]] = {
    "source_changed": ("recheck", "revision_changed"),
    "hold_changed": ("recheck", "hold_changed"),
    "contract_changed": ("recheck", "contract_changed"),
    "expiry_risk": ("advisory", "expiry_near"),
    "drift_risk": ("advisory", "drift_high"),
}
_SCHEMA_VERSION = 2
_STREAM = "principal_scope=? AND pipeline_id=? AND principal=?"
_CURSOR = re.compile(r"c1\.([0-9a-f]{16})\.([0-9a-f]{16})\.(ev_[0-9a-f]{32}|start)\.([0-9a-f]{8})")


@dataclass(frozen=True, slots=True)
class Retention:
    """How much of a stream is kept. Whoever falls further behind has to check all of its tasks."""

    max_events: int = 10_000
    max_age_seconds: float = 7 * 86400.0

    def __post_init__(self) -> None:
        if (isinstance(self.max_events, bool) or not isinstance(self.max_events, int)
                or not MAX_PAGE <= self.max_events <= 1_000_000):
            raise InvalidInput(f"max_events must be an integer from {MAX_PAGE} to 1000000")
        if not (math.isfinite(self.max_age_seconds) and self.max_age_seconds >= 60):
            raise InvalidInput("max_age_seconds must be at least 60")


# -- the switch -----------------------------------------------------------


class ChangeFeed:
    """Turning the feed of one sidecar on and off. Reviewers only."""

    def __init__(self, state: Sidecar, directory: PrincipalDirectory, clock: Clock) -> None:
        self.state = state
        self.directory = directory
        self.clock = clock

    def enable(self, scope: Scope, retention: Retention | None = None) -> None:
        """Record changes from now on, for every pipeline of this sidecar.

        Adds the feed's tables if they are missing; a package without them then
        refuses the file until :meth:`remove`. Every cursor from before is
        answered with ``resync_required``, because changes may have gone
        unrecorded.
        """
        authorize(self.directory, scope, reviewer=True)
        retention = retention or Retention()
        with self.state.transaction() as connection:
            self.state.add_optional(connection)
            connection.execute(
                "INSERT INTO change_feed VALUES (1,?,1,?,?,?) ON CONFLICT DO UPDATE SET feed_id=excluded.feed_id,"
                " enabled=1, max_events=excluded.max_events, max_age_seconds=excluded.max_age_seconds,"
                " updated_at=excluded.updated_at",
                (secrets.token_hex(16), retention.max_events, retention.max_age_seconds, self.clock.now()),
            )
            self._note(connection, scope, "on", max_events=retention.max_events,
                       max_age_seconds=retention.max_age_seconds)

    def disable(self, scope: Scope) -> bool:
        """Stop recording and answering. What was recorded is kept, and so are all holds. False if it was off."""
        authorize(self.directory, scope, reviewer=True)
        with self.state.transaction() as connection:
            if active_feed(connection) is None:
                return False
            self._off(connection, scope)
            return True

    def remove(self, scope: Scope) -> bool:
        """Turn the feed off and let an older package open the sidecar again. Its tables stay in the file."""
        authorize(self.directory, scope, reviewer=True)
        with self.state.transaction() as connection:
            if version_of(connection) < _SCHEMA_VERSION:
                return False
            self._off(connection, scope)
            self.state.drop_optional(connection)
            return True

    def _off(self, connection: sqlite3.Connection, scope: Scope) -> None:
        connection.execute("UPDATE change_feed SET enabled=0, updated_at=?", (self.clock.now(),))
        self._note(connection, scope, "off")

    def _note(self, connection: sqlite3.Connection, scope: Scope, to: str, **detail: Any) -> None:
        self.state.audit(connection, sidecar_scope(scope.principal), "changes_switched", "change_feed", "feed",
                         to_state=to, **detail)


def active_feed(connection: sqlite3.Connection) -> sqlite3.Row | None:
    """The feed's settings while it is on."""
    if version_of(connection) < _SCHEMA_VERSION:
        return None
    row: sqlite3.Row | None = connection.execute("SELECT * FROM change_feed WHERE enabled=1").fetchone()
    return row


def feed_generation(connection: sqlite3.Connection, feed: sqlite3.Row) -> str:
    return digest("generation", feed["feed_id"], last_recovery(connection))[:16]


# -- writing --------------------------------------------------------------


def record_changes(
    state: Sidecar, connection: sqlite3.Connection, scope: Scope, contract_ids: Iterable[str], kind: Kind,
    change: str, *, sources: Iterable[str] = (),
) -> None:
    """Tell the owners of these contracts, in the transaction that made ``change``.

    One event per task. Its id is made from scope, change, task and kind, so the
    same change recorded again is the same event, and nothing is added. The secret
    ``feed_id`` is in it too, so that nobody can confirm a guess at what changed.

    Kept with the event, for :func:`behind`: which of the task's contracts it is
    about, and what they rest on now. Contracts come and go, and gain links, so
    this cannot be told later. ``sources`` is what changed, if no other table keeps it.
    """
    ids = sorted(set(contract_ids))
    feed = active_feed(connection) if ids else None
    if feed is None:
        return
    generation = feed_generation(connection, feed)
    owners: dict[tuple[str, str], dict[str, list[str]]] = {}
    for principal, task, contract_id, source_id in connection.execute(
        "SELECT c.principal, c.task, c.contract_id, d.source_id FROM contracts c LEFT JOIN dependencies d ON"
        " d.principal_scope=c.principal_scope AND d.pipeline_id=c.pipeline_id AND d.dependent_kind='contract'"
        " AND d.dependent_id=c.contract_id WHERE c.principal_scope=? AND c.pipeline_id=?"
        " AND c.contract_id IN (SELECT value FROM json_each(?)) ORDER BY 1, 2, 3, 4", (*scope.key, dumps(ids)),
    ):
        links = owners.setdefault((principal, task), {}).setdefault(contract_id, [])
        if source_id is not None:
            links.append(source_id)
    changed = sorted(set(sources))
    for (principal, task), contracts in owners.items():
        stream = (*scope.key, principal)
        revision = connection.execute(
            f"SELECT revision FROM contracts WHERE {_STREAM} AND task=?"
            " ORDER BY status='active' DESC, created_at DESC, rowid DESC LIMIT 1", (*stream, task),
        ).fetchone()["revision"]
        added = connection.execute(
            "INSERT INTO change_events (principal_scope, pipeline_id, principal, seq, event_id, task, kind, revision,"
            f" change, observed_at) SELECT ?,?,?, (SELECT coalesce(max(seq), 0)+1 FROM change_events WHERE {_STREAM}),"
            " ?,?,?,?,?,? WHERE true ON CONFLICT (event_id) DO NOTHING RETURNING seq",
            (*stream, *stream, "ev_" + digest(feed["feed_id"], generation, *stream, task, kind, change)[:32], task, kind, revision,
             f"{change}\n{dumps({'contracts': contracts, 'sources': changed})}", state.clock.now()),
        ).fetchone()
        if added is not None:
            connection.execute(f"DELETE FROM change_events WHERE {_STREAM} AND seq<=?",
                               (*stream, added["seq"] - feed["max_events"]))


def behind(event: sqlite3.Row) -> tuple[str, dict[str, list[str]], list[str]] | None:
    """What :func:`record_changes` kept with an event: the change, its contracts with their links, and its sources.

    None for an event that was recorded without it. What its task rests on now is no substitute.
    """
    change, separator, kept = event["change"].rpartition("\n")  # there is no line break in the JSON
    if not separator:
        return None
    found = json.loads(kept)
    return change, found["contracts"], found["sources"]


def prune_changes(connection: sqlite3.Connection, scope: Scope, now: float) -> int:
    """Drop events that are too old, and return how many. Not the newest of a stream: cursors point at it."""
    feed = active_feed(connection)
    if feed is None:
        return 0
    dropped = 0
    streams = connection.execute(
        "SELECT principal, max(seq) AS newest FROM change_events WHERE principal_scope=? AND pipeline_id=?"
        " GROUP BY principal", scope.key,
    ).fetchall()
    for principal, newest in streams:
        stream = (*scope.key, principal)
        # The clock may have been set back in between, so only what is before the first event that is kept.
        kept = connection.execute(
            f"SELECT seq FROM change_events WHERE {_STREAM} AND observed_at>=? ORDER BY seq LIMIT 1",
            (*stream, now - feed["max_age_seconds"]),
        ).fetchone()
        dropped += connection.execute(
            f"DELETE FROM change_events WHERE {_STREAM} AND seq<?",
            (*stream, newest if kept is None else kept["seq"]),
        ).rowcount
    return dropped


# -- reading --------------------------------------------------------------


def require_limit(limit: object) -> None:
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= MAX_PAGE:
        raise InvalidInput(f"limit must be an integer from 1 to {MAX_PAGE}")


def changes_page(
    connection: sqlite3.Connection, scope: Scope, project: str, cursor: str | None, limit: int = DEFAULT_PAGE,
    *, complete: bool = True,
) -> dict[str, Any]:
    """One page of this principal's stream, oldest first. Changes nothing.

    ``complete=False`` says that some change of the pipeline is not followed up
    yet: then no page can be relied on, and the client has to look for itself.
    """
    require_limit(limit)
    feed = active_feed(connection)
    if feed is None:
        raise FeedOff("changes are not recorded for this sidecar")
    stream = (*scope.key, scope.principal)
    tag = digest("cursor", project, *stream)[:16]
    generation = feed_generation(connection, feed)
    after = _position(connection, stream, tag, generation, cursor)

    def fresh(rows: list[sqlite3.Row], *, more: bool = False, resync: bool = False) -> dict[str, Any]:
        head = rows[-1]["event_id"] if rows else "start"
        return {
            "version": VERSION, "pipeline_id": scope.pipeline_id,
            "events": [] if resync else [_event(row) for row in rows],
            "next_cursor": _token(tag, generation, head), "has_more": more, "resync_required": resync,
        }

    if after is None or not complete:
        return fresh(connection.execute(
            f"SELECT event_id FROM change_events WHERE {_STREAM} ORDER BY seq DESC LIMIT 1", stream).fetchall(),
            resync=True)
    rows = connection.execute(
        f"SELECT * FROM change_events WHERE {_STREAM} AND seq>? ORDER BY seq LIMIT ?", (*stream, after, limit + 1),
    ).fetchall()
    if not rows:
        assert cursor is not None
        return {**fresh([]), "next_cursor": cursor}
    return fresh(rows[:limit], more=len(rows) > limit)


def _position(
    connection: sqlite3.Connection, stream: tuple[str, str, str], tag: str, generation: str, cursor: str | None,
) -> int | None:
    """Where a cursor stands in the stream, or None if it cannot be continued from."""
    if cursor is None:
        return None
    found = _CURSOR.fullmatch(cursor) if isinstance(cursor, str) else None
    if found is None or cursor != _token(*found.group(1, 2, 3)) or found[1] != tag:
        raise CursorRejected("this cursor was not given to this principal for this pipeline")
    if found[2] != generation:
        return None
    if found[3] == "start":
        oldest = connection.execute(f"SELECT min(seq) FROM change_events WHERE {_STREAM}", stream).fetchone()[0]
        return 0 if oldest in (None, 1) else None
    row = connection.execute(
        f"SELECT seq FROM change_events WHERE {_STREAM} AND event_id=?", (*stream, found[3])).fetchone()
    return None if row is None else int(row["seq"])


def _token(tag: str, generation: str, at: str) -> str:
    return f"c1.{tag}.{generation}.{at}.{digest(tag, generation, at)[:8]}"


def _event(row: sqlite3.Row) -> dict[str, Any]:
    signal, reason = KINDS[row["kind"]]
    return {
        "event_id": row["event_id"], "task_id": row["task"], "kind": row["kind"], "signal": signal,
        "revision": row["revision"], "reason": reason,
        "observed_at": datetime.fromtimestamp(row["observed_at"], timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


# -- the page, for a client -------------------------------------------------


_Opaque = Annotated[str, Field(min_length=1, max_length=512)]


class ChangeEvent(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    event_id: _Opaque
    task_id: _Opaque
    kind: Kind
    signal: Literal["recheck", "advisory"]
    # The revision of the task's contract when this was observed. It may have moved on since.
    revision: Annotated[int, Field(ge=1)] | None
    reason: Literal["revision_changed", "hold_changed", "contract_changed", "expiry_near", "drift_high"]
    observed_at: Annotated[str, Field(pattern=r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")]

    @model_validator(mode="after")
    def _consistent(self) -> ChangeEvent:
        if (self.signal, self.reason) != KINDS[self.kind]:
            raise ValueError("signal and reason do not belong to this kind")
        datetime.fromisoformat(self.observed_at)
        return self


class ChangePage(BaseModel):
    """Version 1 of a page. Anything else is refused as a whole."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    version: Annotated[int, Field(ge=VERSION, le=VERSION)]
    pipeline_id: _Opaque
    events: Annotated[list[ChangeEvent], Field(max_length=MAX_PAGE)]
    next_cursor: _Opaque
    has_more: bool
    resync_required: bool

    @model_validator(mode="after")
    def _consistent(self) -> ChangePage:
        if self.resync_required and (self.events or self.has_more):
            raise ValueError("a page that asks for a resync carries nothing else")
        if self.has_more and not self.events:
            raise ValueError("an empty page has nothing after it")
        return self


def parse_page(payload: object, pipeline_id: str) -> ChangePage:
    """A page as a client may rely on it, or :class:`PageRejected`: then the saved cursor stays as it is."""
    try:
        page = ChangePage.model_validate(payload)
    except ValidationError as exc:
        raise PageRejected("this is not a version 1 page of changes") from exc
    if page.pipeline_id != pipeline_id:
        raise PageRejected("the page is about another pipeline")
    return page
