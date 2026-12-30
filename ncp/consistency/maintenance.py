"""Feature 12: background maintenance.

Every pass first finishes truncated impact walks, because those keep a whole
pipeline ``UNKNOWN``. Then, from the saved position: poll watched sources,
report contracts that ran out or are about to (with the change feed on), expire
subscriptions, deliver queued warnings, recommend revalidation,
recommend consolidation. Work is done in small units and the position is saved
after each, so a killed pass continues where it stopped.

Nothing runs unless it is called, and ``dry_run`` is the default. A real pass
needs the pipeline's lease, which every sidecar write it makes checks again.
Maintenance never promotes, purges, calls a model or decides a review: it
opens holds, delivers warnings and leaves recommendations.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any, Literal, Protocol
from uuid import uuid4

from ncp.consistency.access import PrincipalDirectory, Scope, authorize, in_pipeline, require_text
from ncp.consistency.changes import prune_changes
from ncp.consistency.clock import Clock
from ncp.consistency.errors import AccessDenied, ConsistencyError, InvalidInput, LeaseLost, StateBusy
from ncp.consistency.impact import ImpactEngine
from ncp.consistency.notify import Notifier
from ncp.consistency.risks import RiskPolicy, RiskSweep
from ncp.consistency.sources import SourceState, Sources, is_held
from ncp.consistency.state import Sidecar, digest, dumps, fenced

logger = logging.getLogger(__name__)

JOB = "maintenance"
STAGES = ("sources", "subscriptions", "warnings", "revalidation", "consolidation")
_PAGE = 50
# Content fingerprints remembered during the consolidation stage of one pass.
_MAX_FINGERPRINTS = 500
_MAX_REPORTS = 100
_DUE = (
    "SELECT 1 FROM outbox WHERE principal_scope=? AND pipeline_id=? AND expires_at>? AND"
    " ((status IN ('pending', 'deferred') AND next_attempt_at<=?)"
    "  OR (status='inflight' AND claim_expires_at<=?))"
)

Status = Literal[
    "planned", "completed", "budget_exhausted", "stopped", "paused", "lease_unavailable", "lease_lost", "error"
]


@dataclass(frozen=True, slots=True)
class MaintenanceLimits:
    """Bounds for one pass."""

    max_rows: int = 500
    max_notifications: int = 50
    max_seconds: float = 30.0

    def __post_init__(self) -> None:
        if self.max_rows < 1 or self.max_notifications < 0 or not self.max_seconds > 0:
            raise InvalidInput("maintenance limits must be positive")


@dataclass(frozen=True, slots=True)
class Lease:
    """How a worker asks for the lease. ``label`` shows up in ``status``."""

    label: str = "worker"
    ttl_seconds: float = 60.0

    def __post_init__(self) -> None:
        require_text(self.label, "label", limit=100)
        if not self.ttl_seconds > 0:
            raise InvalidInput("ttl_seconds must be positive")


class StopToken(Protocol):
    """``threading.Event`` fits."""

    def is_set(self) -> bool: ...
    def wait(self, timeout: float | None = None) -> bool: ...


@dataclass(frozen=True, slots=True)
class MaintenanceReport:
    """What a pass did or, for a dry run, would do."""

    status: Status
    dry_run: bool
    checkpoint: int
    # Counts only: details may concern chunks and contracts the caller cannot see.
    actions: dict[str, int] = field(default_factory=dict)
    backlog: dict[str, int] = field(default_factory=dict)
    # Where the next pass starts.
    next_stage: str = STAGES[0]
    errors: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {name: getattr(self, name) for name in self.__slots__} | {"errors": list(self.errors)}


@dataclass(frozen=True, slots=True)
class WorkerReport:
    checkpoint: int
    # The last passes, oldest first. The sidecar's audit table has all of them.
    audit: tuple[MaintenanceReport, ...]
    backlog: dict[str, int]
    passes: int
    ended: Literal["stopped", "access_denied", "max_passes"]


class _Halt(Exception):
    """End the pass here and keep the position."""

    def __init__(self, status: Status) -> None:
        super().__init__(status)
        self.status: Status = status


class Maintenance:
    def __init__(
        self, state: Sidecar, sources: Sources, directory: PrincipalDirectory, clock: Clock,
        impacts: ImpactEngine, notifier: Notifier, *, timer: Callable[[], float] = time.monotonic,
        risks: RiskPolicy | None = None,
    ) -> None:
        self.state = state
        self.sources = sources
        self.directory = directory
        self.clock = clock
        self.impacts = impacts
        self.notifier = notifier
        self.timer = timer
        self.risks = RiskSweep(state, sources, clock, risks or RiskPolicy())

    # -- plan ------------------------------------------------------------

    def plan(self, now: float, limits: MaintenanceLimits | None, scope: Scope) -> MaintenanceReport:
        """What a pass would find now. Reads only, also on a sidecar opened read-only.

        Without a store, watched sources are counted as ``sources_unchecked``.
        A count that reached ``max_rows`` may be higher.
        """
        authorize(self.directory, scope)
        limits = limits or MaintenanceLimits()
        with self.state.read() as connection:
            job = _job(connection, scope)
            cursor = _cursor(job)

            def count(sql: str, *params: Any) -> int:
                return int(connection.execute(
                    f"SELECT count(*) FROM ({sql} LIMIT ?)", (*scope.key, *params, limits.max_rows)
                ).fetchone()[0])

            actions = {
                "walks_to_resume": count(
                    "SELECT 1 FROM impacts WHERE principal_scope=? AND pipeline_id=? AND status='incomplete'"),
                "subscriptions_to_expire": count(
                    "SELECT 1 FROM subscriptions WHERE principal_scope=? AND pipeline_id=? AND status='active'"
                    " AND expires_at<=?", now),
                "warnings_due": min(limits.max_notifications, count(_DUE, now, now, now)),
                "warnings_to_expire": count(
                    "SELECT 1 FROM outbox WHERE principal_scope=? AND pipeline_id=? AND expires_at<=?"
                    " AND status IN ('pending', 'deferred', 'inflight')", now),
                "revalidations_to_recommend": len([
                    row for row in _held_contracts(connection, scope, "", now, limits.max_rows)
                    if not _recommended(connection, scope, "revalidate", row["contract_id"], str(row["revision"]))
                ]),
            }
        after = cursor["after"] if cursor["stage"] == "sources" else ""
        rows, _ = self.impacts.watched(scope, after=after, limit=limits.max_rows)
        if self.sources.store is None:
            actions["sources_unchecked"] = len(rows)
        else:
            states = self._states(rows, scope, now)
            actions["sources_checked"] = len(rows)
            actions["sources_changed"] = sum(
                row["revision"] != states[row["source_id"]].revision for row in rows
            )
        return MaintenanceReport(
            "planned", True, job["checkpoint"] if job else 0, actions, self._backlog(scope), cursor["stage"]
        )

    def warnings_left(self, scope: Scope) -> bool:
        now = self.clock.now()
        with self.state.read() as connection:
            return connection.execute(f"{_DUE} LIMIT 1", (*scope.key, now, now, now)).fetchone() is not None

    def _backlog(self, scope: Scope) -> dict[str, int]:
        with self.state.read() as connection:
            def count(sql: str, *params: Any) -> int:
                return int(connection.execute(
                    f"SELECT count(*) FROM {sql}", (*scope.key, *params)).fetchone()[0])

            return {
                "warnings": count(
                    "outbox WHERE principal_scope=? AND pipeline_id=?"
                    " AND status IN ('pending', 'deferred', 'inflight')"),
                "incomplete_walks": count(
                    "impacts WHERE principal_scope=? AND pipeline_id=? AND status='incomplete'"),
                "open_holds": count("holds WHERE principal_scope=? AND pipeline_id=? AND status='open'"),
                # For an operator: retry these with their own request id. Never done here.
                "unfinished_merges": count(
                    "proposals WHERE principal_scope=? AND pipeline_id=? AND status IN ('applying', 'partial')"),
            }

    # -- run -------------------------------------------------------------

    def run_once(
        self, scope: Scope, *, dry_run: bool = True, limits: MaintenanceLimits | None = None,
        lease: Lease | None = None, stop_token: StopToken | None = None,
    ) -> MaintenanceReport:
        """One bounded pass. Pass ``dry_run=False`` to change anything.

        Raises ``AccessDenied`` as soon as the principal loses access, with
        the position kept.
        """
        authorize(self.directory, scope)
        limits = limits or MaintenanceLimits()
        if dry_run:
            return self.plan(self.clock.now(), limits, scope)
        lease = lease or Lease()
        holder = f"{lease.label}#{uuid4().hex[:12]}"
        acquired = self._acquire(scope, holder, lease)
        if isinstance(acquired, str):
            job = self.status(scope)
            return MaintenanceReport(acquired, False, job["checkpoint"], {}, job["backlog"], job["next_stage"])
        return _Pass(self, scope, holder, acquired, lease, limits, stop_token).run()

    def worker(
        self, interval: float, lease: Lease, stop_token: StopToken, scope: Scope, *, dry_run: bool = True,
        limits: MaintenanceLimits | None = None, max_passes: int | None = None,
        on_report: Callable[[MaintenanceReport], None] | None = None,
    ) -> WorkerReport:
        """Run passes in the calling thread until ``stop_token`` is set.

        The lease is taken for each pass and released after it, so several
        workers can stand by for each other. A failed pass is retried after
        ``interval``; losing access ends the worker.
        """
        if not interval > 0:
            raise InvalidInput("interval must be positive")
        reports: list[MaintenanceReport] = []
        passes = 0
        ended: Literal["stopped", "access_denied", "max_passes"] = "stopped"
        while not stop_token.is_set():
            try:
                report = self.run_once(scope, dry_run=dry_run, limits=limits, lease=lease, stop_token=stop_token)
            except AccessDenied:
                ended = "access_denied"
                break
            except ConsistencyError as exc:
                logger.warning("maintenance pass failed", exc_info=True)
                report = MaintenanceReport("error", dry_run, reports[-1].checkpoint if reports else 0,
                                           errors=(exc.code,))
            passes += 1
            reports = [*reports, report][-_MAX_REPORTS:]
            if on_report is not None:
                on_report(report)
            if max_passes is not None and passes >= max_passes:
                ended = "max_passes"
                break
            if stop_token.wait(interval):
                break
        with self.state.read() as connection:
            job = _job(connection, scope)
        return WorkerReport(job["checkpoint"] if job else 0, tuple(reports), self._backlog(scope), passes, ended)

    # -- operator controls -----------------------------------------------

    def pause(self, scope: Scope, reason: str) -> None:
        """Stop all workers of this pipeline at their next unit, on every process. Reviewers only."""
        self._set_paused(scope, True, reason)

    def unpause(self, scope: Scope, reason: str) -> None:
        self._set_paused(scope, False, reason)

    def _set_paused(self, scope: Scope, paused: bool, reason: str) -> None:
        authorize(self.directory, scope, reviewer=True)
        require_text(reason, "reason", limit=300)
        with self.state.transaction() as connection:
            self._ensure_job(connection, scope)
            connection.execute(
                "UPDATE jobs SET paused=?, updated_at=? WHERE principal_scope=? AND pipeline_id=? AND job_name=?",
                (int(paused), self.clock.now(), *scope.key, JOB),
            )
            self.state.audit(connection, scope, "maintenance_paused" if paused else "maintenance_unpaused",
                             "job", JOB, reason=reason)

    def status(self, scope: Scope) -> dict[str, Any]:
        authorize(self.directory, scope)
        with self.state.read() as connection:
            job = _job(connection, scope)
        now = self.clock.now()
        leased = job is not None and job["holder"] is not None and job["lease_expires_at"] > now
        return {
            "paused": bool(job is not None and job["paused"]),
            "leased_to": job["holder"] if job is not None and leased else None,
            "lease_expires_in": round(job["lease_expires_at"] - now, 3) if job is not None and leased else None,
            "checkpoint": job["checkpoint"] if job is not None else 0,
            "next_stage": _cursor(job)["stage"], "backlog": self._backlog(scope),
        }

    def recommendations(self, scope: Scope, *, limit: int = 100) -> list[dict[str, Any]]:
        """Current recommendations about the caller's contracts and the sources they can read."""
        grant = authorize(self.directory, scope)
        with self.state.read() as connection:
            rows = connection.execute(
                "SELECT r.*, c.principal AS owner FROM recommendations r LEFT JOIN contracts c"
                " ON r.kind='revalidate' AND c.principal_scope=r.principal_scope AND c.pipeline_id=r.pipeline_id"
                " AND c.contract_id=r.subject_id AND c.status='active' AND CAST(c.revision AS TEXT)=r.subject_revision"
                " WHERE r.principal_scope=? AND r.pipeline_id=? AND (r.kind='consolidate' OR c.contract_id IS NOT NULL)"
                " ORDER BY r.created_at DESC, r.subject_id LIMIT ?", (*scope.key, max(1, limit)),
            ).fetchall()
        found = [(row, json.loads(row["detail_json"])) for row in rows]
        wanted = {i for row, detail in found if row["kind"] == "consolidate"
                  for i in (row["subject_id"], detail["same_as"])}
        states = self.sources.resolve_many(
            wanted, lambda c: grant.can_see(c, scope.pipeline_id), now=self.clock.now()
        )
        out = []
        for row, detail in found:
            if row["kind"] == "revalidate":
                if row["owner"] != scope.principal and not grant.is_reviewer:
                    continue
            elif (states[row["subject_id"]].revision != row["subject_revision"]
                  or states[detail["same_as"]].revision != detail["same_as_revision"]):
                continue
            out.append({"kind": row["kind"], "subject_id": row["subject_id"], **detail})
        return out

    # -- lease -----------------------------------------------------------

    def _ensure_job(self, connection: sqlite3.Connection, scope: Scope) -> None:
        connection.execute(
            "INSERT INTO jobs VALUES (?,?,?,NULL,0,NULL,0,?,0,?) ON CONFLICT DO NOTHING",
            (*scope.key, JOB, dumps(_start()), self.clock.now()),
        )

    def _acquire(self, scope: Scope, holder: str, lease: Lease) -> int | Status:
        """The new fencing token, or why there is none."""
        with self.state.transaction() as connection:
            self._ensure_job(connection, scope)
            job = _job(connection, scope)
            assert job is not None
            now = self.clock.now()
            if job["paused"]:
                return "paused"
            if job["holder"] is not None and job["lease_expires_at"] > now:
                return "lease_unavailable"
            connection.execute(
                "UPDATE jobs SET holder=?, lease_token=lease_token+1, lease_expires_at=?, updated_at=?"
                " WHERE principal_scope=? AND pipeline_id=? AND job_name=?",
                (holder, now + lease.ttl_seconds, now, *scope.key, JOB),
            )
            self.state.audit(connection, scope, "lease_acquired", "job", JOB, holder=holder,
                             took_over=job["holder"])
            return int(job["lease_token"]) + 1

    def _states(self, rows: list[sqlite3.Row], scope: Scope, now: float) -> dict[str, SourceState]:
        return self.sources.resolve_many(
            [row["source_id"] for row in rows], lambda c: in_pipeline(c, scope.pipeline_id), now=now
        )


class _Pass:
    """One pass under one lease."""

    def __init__(
        self, owner: Maintenance, scope: Scope, holder: str, token: int, lease: Lease,
        limits: MaintenanceLimits, stop: StopToken | None,
    ) -> None:
        self.owner = owner
        self.state = owner.state
        self.scope = scope
        self.holder = holder
        self.token = token
        self.lease = lease
        self.limits = limits
        self.stop = stop
        self.deadline = owner.timer() + limits.max_seconds
        self.renew_at = owner.clock.now() + lease.ttl_seconds / 2
        self.rows = 0
        self.notifications = 0
        self.short = False  # a stage left work behind for the next pass
        self.actions: dict[str, int] = {}
        self.errors: list[str] = []
        self.checkpoint = 0
        self.cursor = _start()

    def run(self) -> MaintenanceReport:
        status: Status = "completed"
        try:
            with fenced(self._guard):
                try:
                    with self.state.read() as connection:
                        job = _job(connection, self.scope)
                    self.cursor, self.checkpoint = _cursor(job), int(job["checkpoint"]) if job else 0
                    self._walks()
                    for stage in STAGES[STAGES.index(self.cursor["stage"]):]:
                        if self.cursor["stage"] != stage:
                            self._save({"stage": stage, "after": ""})
                        getattr(self, f"_{stage}")()
                    self._save(_start())
                    if self.short:
                        status = "budget_exhausted"
                except _Halt as halt:
                    status = halt.status
                with self.state.transaction() as connection:
                    self.state.audit(
                        connection, self.scope, "maintenance_pass", "job", JOB, to_state=status,
                        actions=self.actions, errors=self.errors, checkpoint=self.checkpoint, holder=self.holder,
                    )
        except LeaseLost:
            status = "lease_lost"
        except AccessDenied:
            raise
        except Exception as exc:  # e.g. the store is down: report it, keep the position
            logger.warning("maintenance pass stopped", exc_info=True)
            status = "error"
            self.errors.append(exc.code if isinstance(exc, ConsistencyError) else type(exc).__name__)
        finally:
            self._release()
        return MaintenanceReport(status, False, self.checkpoint, self.actions, self.owner._backlog(self.scope),
                                 self.cursor["stage"], tuple(self.errors))

    # -- lease and budgets -----------------------------------------------

    def _guard(self, connection: sqlite3.Connection) -> None:
        """Runs inside every sidecar write of this pass."""
        job = _job(connection, self.scope)
        if (job is None or job["holder"] != self.holder or job["lease_token"] != self.token
                or job["lease_expires_at"] <= self.owner.clock.now()):
            raise LeaseLost("the maintenance lease is held by someone else or has expired")

    def _release(self) -> None:
        try:
            with self.state.transaction() as connection:
                connection.execute(
                    "UPDATE jobs SET holder=NULL, lease_expires_at=NULL WHERE principal_scope=? AND pipeline_id=?"
                    " AND job_name=? AND holder=? AND lease_token=?",
                    (*self.scope.key, JOB, self.holder, self.token),
                )
        except ConsistencyError:
            logger.warning("could not release the maintenance lease; it will expire", exc_info=True)

    def _tick(self) -> int:
        """Before each unit: may this pass go on? Returns the rows left."""
        authorize(self.owner.directory, self.scope)
        if self.stop is not None and self.stop.is_set():
            raise _Halt("stopped")
        with self.state.read() as connection:
            job = _job(connection, self.scope)
        if job is not None and job["paused"]:
            raise _Halt("paused")
        if self.rows >= self.limits.max_rows or self.owner.timer() >= self.deadline:
            raise _Halt("budget_exhausted")
        if self.owner.clock.now() >= self.renew_at:
            with self.state.transaction() as connection:
                self._renew(connection)
        return self.limits.max_rows - self.rows

    def _renew(self, connection: sqlite3.Connection) -> None:
        now = self.owner.clock.now()
        connection.execute(
            "UPDATE jobs SET lease_expires_at=?, updated_at=? WHERE principal_scope=? AND pipeline_id=?"
            " AND job_name=?", (now + self.lease.ttl_seconds, now, *self.scope.key, JOB),
        )
        self.renew_at = now + self.lease.ttl_seconds / 2

    def _save(self, cursor: dict[str, Any], also: Callable[[sqlite3.Connection], None] | None = None) -> None:
        """Move the saved position, together with the unit's own rows if ``also`` writes any."""
        with self.state.transaction() as connection:
            if also is not None:
                also(connection)
            row = connection.execute(
                "UPDATE jobs SET cursor_json=?, checkpoint=checkpoint+1 WHERE principal_scope=? AND pipeline_id=?"
                " AND job_name=? RETURNING checkpoint", (dumps(cursor), *self.scope.key, JOB),
            ).fetchone()
            self._renew(connection)
        self.cursor, self.checkpoint = cursor, int(row["checkpoint"])

    def _count(self, name: str, amount: int = 1) -> None:
        if amount:
            self.actions[name] = self.actions.get(name, 0) + amount

    # -- stages ----------------------------------------------------------

    def _walks(self) -> None:
        """Finish truncated impact walks. A walk that fails is reported and tried again next pass."""
        failed: set[str] = set()
        while True:
            left = self._tick()
            pending = [c for c in self.owner.impacts.incomplete(self.scope, limit=len(failed) + 1)
                       if c not in failed]
            if not pending:
                return
            change_id = pending[0]
            try:
                self._walk(lambda limits: self.owner.impacts.resume(change_id, self.scope, limits=limits),
                           change_id, left)
                self._count("walk_steps")
            except (LeaseLost, AccessDenied, StateBusy):
                raise
            except ConsistencyError as exc:
                failed.add(change_id)
                self.errors.append(f"walk:{exc.code}")

    def _walk(self, step: Callable[..., Any], change_id: str | None, left: int) -> Any:
        """Run one walk step within the row budget and charge what it visited."""
        engine = self.owner.impacts
        before = engine.visited(change_id, self.scope) if change_id else 0
        result = step(replace(engine.limits, max_nodes=min(left, engine.limits.max_nodes)))
        self.rows += max(1, engine.visited(result.change_id, self.scope) - before)
        return result

    def _sources(self) -> None:
        """Compare watched sources with the store and ingest what moved."""
        engine = self.owner.impacts
        while True:
            left = self._tick()
            rows, following = engine.watched(self.scope, after=self.cursor["after"], limit=min(left, _PAGE))
            if not rows:
                return
            states = self.owner._states(rows, self.scope, self.owner.clock.now())
            done: list[sqlite3.Row] = []
            halt: _Halt | None = None
            for row in rows:
                current = states[row["source_id"]]
                if row["revision"] != current.revision:
                    try:
                        room = self._tick()
                    except _Halt as exc:
                        halt = exc
                        break
                    try:
                        self._walk(lambda limits, r=row, c=current: engine.ingest_observed(
                            r, c, self.scope, limits=limits), None, room)
                        self._count("sources_changed")
                    except (LeaseLost, AccessDenied, StateBusy):
                        raise
                    except ConsistencyError as exc:  # one bad source must not block the others
                        self.errors.append(f"source:{exc.code}")
                done.append(row)
            self.rows += len(done)
            self._count("sources_checked", len(done))
            if done:
                now = self.owner.clock.now()
                self._save({"stage": "sources", "after": done[-1]["source_id"]}, lambda connection: (
                    connection.executemany(
                        "UPDATE sources SET checked_at=? WHERE principal_scope=? AND pipeline_id=? AND source_id=?",
                        [(now, *self.scope.key, row["source_id"]) for row in done],
                    ), None)[1])
            if halt is not None:
                raise halt
            if following is None:
                return self._walks()  # what this stage itself had to cut short

    def _risks(self) -> None:
        """Look at the deadlines of contracts, and drop events that are too old. Nothing to do while the feed is off.

        Not a stage of its own: an earlier package could not go on from a position whose name it does not know.
        """
        risks = self.owner.risks
        if not risks.on():
            return
        while True:
            left = self._tick()
            rows = risks.contracts(self.scope, self.cursor["after"], min(left, _PAGE))
            if not rows:
                break
            findings = risks.look(self.scope, rows)

            def report(connection: sqlite3.Connection, findings: list[Any] = findings) -> None:
                for kind, amount in risks.record(connection, self.scope, findings).items():
                    self._count(f"{kind}_reported", amount)

            self._save({"stage": "subscriptions", "after": rows[-1]["contract_id"]}, report)
            self.rows += len(rows)
        with self.state.transaction() as connection:
            risks.forget(connection, self.scope)
            self._count("changes_dropped", prune_changes(connection, self.scope, self.owner.clock.now()))

    def _subscriptions(self) -> None:
        self._risks()
        while True:
            left = self._tick()
            with self.state.transaction() as connection:
                rows = connection.execute(
                    "UPDATE subscriptions SET status='expired' WHERE rowid IN (SELECT rowid FROM subscriptions"
                    " WHERE principal_scope=? AND pipeline_id=? AND status='active' AND expires_at<=?"
                    " LIMIT ?) RETURNING subscription_id",
                    (*self.scope.key, self.owner.clock.now(), min(left, _PAGE)),
                ).fetchall()
                for row in rows:
                    self.state.audit(connection, self.scope, "subscription_expired", "subscription",
                                     row["subscription_id"], from_state="active", to_state="expired")
            self.rows += len(rows)
            self._count("subscriptions_expired", len(rows))
            if len(rows) < min(left, _PAGE):
                return

    def _warnings(self) -> None:
        """Deliver what is due. The outbox is its own cursor, so a used-up
        notification budget skips to the next stage instead of ending the pass."""
        while True:
            self._tick()
            room = self.limits.max_notifications - self.notifications
            if room <= 0:
                self.short = self.owner.warnings_left(self.scope)
                return
            report = self.owner.notifier.deliver_due(
                self.owner.clock.now(), 1, self.scope)  # one at a time: each send may be slow
            handled = 0
            for name, ids in report.to_dict().items():
                self._count(f"warnings_{name}", len(ids))
                handled += len(ids) if name != "expired" else 0
            self.notifications += handled
            self.rows += handled + len(report.expired)
            if not handled and not report.expired:
                self.short = self.owner.warnings_left(self.scope)  # another sender was faster
                return

    def _revalidation(self) -> None:
        """Point at contracts that are waiting for evidence."""
        while True:
            left = self._tick()
            with self.state.read() as connection:
                rows = _held_contracts(
                    connection, self.scope, self.cursor["after"], self.owner.clock.now(), min(left, _PAGE))
            if not rows:
                return

            def recommend(connection: sqlite3.Connection, rows: list[sqlite3.Row] = rows) -> None:
                for row in rows:
                    self._recommend(connection, "revalidate", row["contract_id"], str(row["revision"]),
                                    {"open_holds": row["holds"]})

            self._save({"stage": "revalidation", "after": rows[-1]["contract_id"]}, recommend)
            self.rows += len(rows)

    def _consolidation(self) -> None:
        """Point at watched sources that say exactly the same thing. Nothing is merged here."""
        while True:
            left = self._tick()
            rows, following = self.owner.impacts.watched(
                self.scope, after=self.cursor["after"], limit=min(left, _PAGE))
            if not rows:
                return
            states = self.owner._states(rows, self.scope, self.owner.clock.now())
            held = self.owner.sources.held(self.state, self.scope)
            seen: dict[str, list[str]] = dict(self.cursor.get("seen", {}))
            pairs: list[tuple[str, str, dict[str, str]]] = []
            for row in rows:
                chunk, revision = states[row["source_id"]].chunk, states[row["source_id"]].revision
                if chunk is None or revision is None or is_held(chunk, held):
                    continue
                key = digest(chunk.content, chunk.chunk_type, sorted(chunk.conditions))[:16]
                first = seen.get(key)
                if first is None:
                    if len(seen) < _MAX_FINGERPRINTS:
                        seen[key] = [chunk.chunk_id, revision]
                elif first[0] != chunk.chunk_id:
                    pairs.append((chunk.chunk_id, revision, {"same_as": first[0], "same_as_revision": first[1]}))

            def recommend(connection: sqlite3.Connection, pairs: list[Any] = pairs) -> None:
                for subject, revision, detail in pairs:
                    self._recommend(connection, "consolidate", subject, revision, detail)

            self._save({"stage": "consolidation", "after": rows[-1]["source_id"], "seen": seen}, recommend)
            self.rows += len(rows)
            if following is None:
                return

    def _recommend(
        self, connection: sqlite3.Connection, kind: str, subject: str, revision: str, detail: Mapping[str, Any]
    ) -> None:
        added = connection.execute(
            "INSERT INTO recommendations VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
            (*self.scope.key, kind, subject, revision, dumps(dict(detail)), self.owner.clock.now()),
        ).rowcount
        if added:
            self._count(f"{kind}_recommended")
            self.state.audit(connection, self.scope, "recommended", "contract" if kind == "revalidate" else "item",
                             subject, reason=kind)


# -- rows -----------------------------------------------------------------


def _start() -> dict[str, Any]:
    return {"stage": STAGES[0], "after": ""}


def _job(connection: sqlite3.Connection, scope: Scope) -> sqlite3.Row | None:
    row: sqlite3.Row | None = connection.execute(
        "SELECT * FROM jobs WHERE principal_scope=? AND pipeline_id=? AND job_name=?", (*scope.key, JOB)
    ).fetchone()
    return row


def _cursor(job: sqlite3.Row | None) -> dict[str, Any]:
    return _start() if job is None else json.loads(job["cursor_json"])


def _held_contracts(
    connection: sqlite3.Connection, scope: Scope, after: str, now: float, limit: int
) -> list[sqlite3.Row]:
    """Active, unexpired contracts with open holds."""
    return connection.execute(
        "SELECT c.contract_id, c.revision, count(*) AS holds FROM contracts c JOIN holds h"
        " ON h.principal_scope=c.principal_scope AND h.pipeline_id=c.pipeline_id AND h.contract_id=c.contract_id"
        " AND h.status='open' WHERE c.principal_scope=? AND c.pipeline_id=? AND c.contract_id>?"
        " AND c.status='active' AND c.expires_at>? GROUP BY c.contract_id ORDER BY c.contract_id LIMIT ?",
        (*scope.key, after, now, limit),
    ).fetchall()


def _recommended(connection: sqlite3.Connection, scope: Scope, kind: str, subject: str, revision: str) -> bool:
    return connection.execute(
        "SELECT 1 FROM recommendations WHERE principal_scope=? AND pipeline_id=? AND kind=? AND subject_id=?"
        " AND subject_revision=?", (*scope.key, kind, subject, revision),
    ).fetchone() is not None
