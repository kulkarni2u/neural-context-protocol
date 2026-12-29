"""What the clock alone does to a contract, and early warnings about it.

Nothing is written when a deadline passes, so somebody has to look. This part of
the maintenance worker does, once per contract, contract revision and deadline:

* a required piece of evidence or the contract itself has run out: ``contract_changed``;
* it will within the horizon: ``expiry_risk``, a warning;
* the turns done for the task keep drifting away from it, as ``ncp.drift`` measures it: ``drift_risk``, a warning.

A warning holds nothing and withdraws nothing. Whether a task may go on is
decided by checking its contract, with or without this feed.
"""

from __future__ import annotations

import logging
import math
import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from ncp.consistency.access import Scope, in_pipeline
from ncp.consistency.changes import Kind, active_feed, feed_generation, record_changes
from ncp.consistency.clock import Clock
from ncp.consistency.errors import InvalidInput
from ncp.consistency.sources import SourceState, Sources
from ncp.consistency.state import Sidecar

logger = logging.getLogger(__name__)

# Stores report an age, so the time a chunk was written comes out a little different on every read. A deadline
# that moved by less than this is the same one: rather a check too many than none, but no second warning.
_SAME_DEADLINE = {"contract_changed": 1.0, "expiry_risk": 60.0, "drift_risk": 1.0}
_JITTER = 1.0


class DriftProbe(Protocol):
    def __call__(self, owner: Scope, tasks: Sequence[str]) -> set[str]:
        """The tasks whose measured drift is high. One that cannot be measured is left out: it is unknown, not fine."""


@dataclass(frozen=True, slots=True)
class RiskPolicy:
    # How long before a deadline to warn. A worker that runs less often than this misses warnings, not expiries.
    expiry_horizon_seconds: float = 900.0
    # Without one, drift is not looked at.
    drift: DriftProbe | None = None

    def __post_init__(self) -> None:
        if not (math.isfinite(self.expiry_horizon_seconds) and self.expiry_horizon_seconds >= 0):
            raise InvalidInput("expiry_horizon_seconds must not be negative")


@dataclass(frozen=True, slots=True)
class Finding:
    contract_id: str
    revision: int
    kind: Kind
    # The deadline it is about; 0 for drift, which has none.
    at: float


class RiskSweep:
    def __init__(self, state: Sidecar, sources: Sources, clock: Clock, policy: RiskPolicy) -> None:
        self.state = state
        self.sources = sources
        self.clock = clock
        self.policy = policy

    def on(self) -> bool:
        with self.state.read() as connection:
            return active_feed(connection) is not None

    def contracts(self, scope: Scope, after: str, limit: int) -> list[sqlite3.Row]:
        """One page of active contracts, without those whose own end has been reported."""
        with self.state.read() as connection:
            feed = active_feed(connection)
            if feed is None:
                return []
            return connection.execute(
                "SELECT c.*, c.rowid=(SELECT n.rowid FROM contracts n WHERE n.principal_scope=c.principal_scope"
                "  AND n.pipeline_id=c.pipeline_id AND n.principal=c.principal AND n.task=c.task AND n.status='active'"
                "  ORDER BY n.created_at DESC, n.rowid DESC LIMIT 1) AS newest"
                " FROM contracts c WHERE c.principal_scope=? AND c.pipeline_id=? AND c.contract_id>? AND"
                " c.status='active' AND NOT EXISTS (SELECT 1 FROM change_marks m WHERE m.principal_scope=c.principal_scope"
                "  AND m.pipeline_id=c.pipeline_id AND m.contract_id=c.contract_id AND m.kind='contract_changed'"
                "  AND m.generation=? AND m.revision=c.revision AND m.at>=c.expires_at)"
                " ORDER BY c.contract_id LIMIT ?",
                (*scope.key, after, feed_generation(connection, feed), limit),
            ).fetchall()

    def look(self, scope: Scope, rows: Sequence[sqlite3.Row]) -> list[Finding]:
        """What there is to say about these contracts now. Reads only."""
        with self.state.read() as connection:
            required = {
                row["contract_id"]: connection.execute(
                    "SELECT source_id, max_age_seconds FROM assumptions WHERE principal_scope=? AND pipeline_id=?"
                    " AND contract_id=? AND required", (*scope.key, row["contract_id"])).fetchall()
                for row in rows
            }
        now = self.clock.now()
        states = self.sources.resolve_many(
            {item["source_id"] for items in required.values() for item in items},
            lambda chunk: in_pipeline(chunk, scope.pipeline_id), now=now)
        found: list[Finding] = []
        for row in rows:
            deadlines = [row["expires_at"]]
            for item in required[row["contract_id"]]:
                deadlines += _deadlines(states[item["source_id"]], item["max_age_seconds"])
            passed = [at for at in deadlines if at <= now]
            if passed:
                found.append(Finding(row["contract_id"], row["revision"], "contract_changed", max(passed)))
            elif min(deadlines) - now <= self.policy.expiry_horizon_seconds:
                found.append(Finding(row["contract_id"], row["revision"], "expiry_risk", min(deadlines)))
        return found + self._drifting(scope, [row for row in rows if row["newest"] and row["expires_at"] > now])

    def _drifting(self, scope: Scope, rows: Sequence[sqlite3.Row]) -> list[Finding]:
        if self.policy.drift is None:
            return []
        found: list[Finding] = []
        for principal in sorted({row["principal"] for row in rows}):
            own = {row["task"]: row for row in rows if row["principal"] == principal}
            try:
                high = self.policy.drift(Scope(*scope.key, principal), sorted(own))
            except Exception as exc:  # a warning less; e.g. this owner has lost access
                logger.warning("the drift of a principal's tasks is unknown (%s)", type(exc).__name__)
                continue
            for task in sorted(high & own.keys()):
                found.append(Finding(own[task]["contract_id"], own[task]["revision"], "drift_risk", 0.0))
        return found

    def record(self, connection: sqlite3.Connection, scope: Scope, findings: Sequence[Finding]) -> dict[str, int]:
        """Report what has not been reported yet, and count it by kind.

        Whoever changed a contract since :meth:`look` has reported that; the next pass looks at it again.
        """
        feed = active_feed(connection)
        if feed is None:
            return {}
        generation = feed_generation(connection, feed)
        counts: dict[str, Any] = {}
        for item in findings:
            key = (*scope.key, item.contract_id, item.kind)
            current = connection.execute(
                "SELECT revision FROM contracts WHERE principal_scope=? AND pipeline_id=? AND contract_id=?"
                " AND status='active'", key[:3]).fetchone()
            marked = connection.execute(
                "SELECT generation, revision, at FROM change_marks WHERE principal_scope=? AND pipeline_id=?"
                " AND contract_id=? AND kind=?", key).fetchone()
            if current is None or current["revision"] != item.revision or (
                    marked is not None and (marked["generation"], marked["revision"]) == (generation, item.revision)
                    and abs(marked["at"] - item.at) < _SAME_DEADLINE[item.kind]):
                continue
            connection.execute("INSERT OR REPLACE INTO change_marks VALUES (?,?,?,?,?,?,?)",
                               (*key, generation, item.revision, item.at))
            record_changes(self.state, connection, scope, [item.contract_id], item.kind,
                           f"due:{item.contract_id}:{item.revision}:{int(item.at)}")
            counts[item.kind] = counts.get(item.kind, 0) + 1
        if counts:
            self.state.audit(connection, scope, "risks_reported", "job", "maintenance", **counts)
        return counts

    def forget(self, connection: sqlite3.Connection, scope: Scope) -> None:
        """Drop the marks of contracts that have ended."""
        if active_feed(connection) is not None:
            connection.execute(
                "DELETE FROM change_marks WHERE principal_scope=? AND pipeline_id=? AND NOT EXISTS"
                " (SELECT 1 FROM contracts c WHERE c.principal_scope=change_marks.principal_scope"
                " AND c.pipeline_id=change_marks.pipeline_id AND c.contract_id=change_marks.contract_id"
                " AND c.status='active')", scope.key)


def _deadlines(current: SourceState, max_age_seconds: float | None) -> list[float]:
    """When a source stops counting. One that cannot be read has stopped already; polling reports that."""
    chunk: Any = current.chunk
    if chunk is None:
        return []
    # Not a moment before a check of the contract says so too.
    aged = None if max_age_seconds is None else current.created_at + max_age_seconds + _JITTER
    return [at for at in (chunk.expiry, chunk.valid_to, aged) if at is not None]
