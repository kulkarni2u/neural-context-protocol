"""Enrol a sidecar with a witness, and let reads go on after it was restored or fell behind.

Both are decisions of a reviewer. ``enrol`` starts the record that a later
rollback is noticed by. ``reopen`` ends the pause that follows one. It first makes
sure that nothing the file has lost can look settled: the reviewer says which
holds are missing, every watched source is read again, every task has to be
revalidated with fresh evidence, and every branch approval is withdrawn. What
cannot be cleared up stays paused, and a run that was cut short can be repeated.

The functions are synchronous. With an async-native store call them from
``anyio.to_thread.run_sync``, as for the other protected reads.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

from ncp.config import NCPConfig
from ncp.consistency.access import Grant, PrincipalDirectory, Scope, authorize, require_text
from ncp.consistency.branches import withdraw_approvals
from ncp.consistency.clock import Clock, SystemClock
from ncp.consistency.errors import (
    AccessDenied, ConsistencyError, EvidenceRejected, EvidenceUnavailable, InvalidInput, RevisionConflict,
    StateError, TransitionRefused,
)
from ncp.consistency.impact import WalkLimits
from ncp.consistency.sources import AsyncStoreBridge, Sources
from ncp.consistency.state import Sidecar, digest
from ncp.consistency.witness import (
    ENROLMENT, NAMESPACE, RECOVERY, Enrolment, FileWitness, Position, Record, RecordDamaged, RecordsUnsupported,
    Standing, StoreWitness, Witness, configured_witness, find_raw, find_record, moved_marker, position, read_enrolment, recovery_pending, sidecar_scope, standing,
)
from ncp.consistency.wrapper import Consistency
from ncp.integration.binding import NAMESPACE as BINDING
from ncp.integration.binding import expected_binding, read_binding
from ncp.integration.service import _iso, knowledge_directory

_PAGE = 100
# Ids listed per pipeline in a report. The counts next to them are complete.
_MAX_IDS = 100
_ID_LISTS = {"held_items": "held_item_count", "holds_placed": "holds_placed_count", "drifted": "drifted_count"}
_LOOKS = 5


@dataclass(frozen=True, slots=True)
class RecoveryLimits:
    """Bounds for one pipeline in one run. What is left over keeps the recovery open."""

    walk: WalkLimits = field(default_factory=WalkLimits)
    walk_passes: int = 1000
    max_sources: int = 100_000


@dataclass(frozen=True, slots=True)
class _Case:
    """The sidecar and its witness at one moment."""

    at: Position
    enrolment: Enrolment | None
    raw: str | None
    record: Record | None
    standing: Standing
    pending: dict[str, Any] | None
    # What evidence has to cite, and from when on.
    incident: str
    since: float
    # Audit rows the file lacks. None: it has all of them. An end that is None is not known.
    missing: dict[str, int | None] | None

    @property
    def foreign(self) -> bool:
        return (self.enrolment is not None and self.record is not None
                and self.enrolment.sidecar_id != self.record.sidecar_id)

    @property
    def lost(self) -> bool:
        """The witness this sidecar was enrolled with is not where it is looked for now, or says nothing."""
        return self.standing in (Standing.WITNESS_MISSING, Standing.WITNESS_DAMAGED) or (
            self.standing is Standing.WRONG_IDENTITY and not self.foreign)


class _Work:
    """One reviewer's access to one project's sidecar. Nobody else gets as far as opening it."""

    def __init__(
        self, config: NCPConfig, store: Any, pipeline_id: str, principal: str, directory: PrincipalDirectory | None,
        clock: Clock | None, *, read_only: bool = False,
    ) -> None:
        settings = config.knowledge
        if not settings.enabled:
            raise InvalidInput("[knowledge] is not enabled")
        self.scope = Scope(str(settings.principal_scope), pipeline_id, principal)
        self.directory = directory or knowledge_directory(config)
        self.grant: Grant = authorize(self.directory, self.scope, reviewer=True)
        self.config = config
        self.clock = clock or SystemClock()
        self.binding = expected_binding(store, config.project_root)
        self.project = self.binding["project"]
        self.store = AsyncStoreBridge(store) if hasattr(store, "async_get_chunk_records_by_ids") else store
        self.witness: Witness = configured_witness(config, self.store)
        self.state = Sidecar(config.project_root / settings.sidecar, clock=self.clock, read_only=read_only,
                             create=False, witness=self.witness)

    def guarded(self, scope: Scope) -> Consistency:
        return Consistency(self.state, store=self.store, directory=self.directory, scope=scope, clock=self.clock,
                           config=self.config, witness=self.witness)

    # -- looking ---------------------------------------------------------

    @contextmanager
    def looking(self) -> Iterator[tuple[sqlite3.Connection, _Case]]:
        """The sidecar while no writer is between its reservation and its commit."""
        if not self.state.read_only:
            with self.state.exclusive() as connection:
                yield connection, self.look(connection)
            return
        for left in reversed(range(_LOOKS)):  # without the write lock, a writer has to be waited for
            with self.state.read() as connection:
                case = self.look(connection)
                if case.standing.ok or not left:
                    yield connection, case
                    return
            time.sleep(0.05)

    def look(self, connection: sqlite3.Connection) -> _Case:
        if read_binding(connection, self.scope.principal_scope) != self.binding:
            raise StateError("the sidecar is not bound to this project and store; run `ncp knowledge bind` first")
        at = position(connection)
        enrolment = read_enrolment(connection)
        raw, record = find_raw(self.witness, self.project), None
        try:
            record = None if raw is None else Record.from_json(raw)
            found = standing(enrolment, at, record, self.witness)
        except RecordDamaged:
            found = Standing.WITNESS_DAMAGED
        pending = recovery_pending(connection)
        incident, since, settled = self._incident(connection, at, enrolment, record, found, pending)
        missing = _recorded_as_missing(connection)
        if not settled:
            # A witness other than the one of the enrolment does not tell what there was.
            unsure = found in (Standing.WITNESS_MISSING, Standing.WITNESS_DAMAGED, Standing.WRONG_IDENTITY)
            missing.append(_missing(connection, None if unsure else record))
        return _Case(at, enrolment, raw, record, found, pending, incident, since, _joined(missing))

    def _incident(
        self, connection: sqlite3.Connection, at: Position, enrolment: Enrolment | None, record: Record | None,
        found: Standing, pending: dict[str, Any] | None,
    ) -> tuple[str, float, bool]:
        """What evidence has to cite, since when it counts, and whether an earlier run has recorded this incident.

        A retry has to come to the same answer, also after a run that was killed
        between a reservation and its commit.
        """
        if pending is not None and "incident" in pending["detail"]:
            if found.ok or (found is Standing.UNRESOLVED and record is not None and record.confirmed == at):
                return pending["detail"]["incident"], pending["detail"]["since"], found.ok
            pending = None  # the file was replaced again before that recovery was closed
        start, since = at, _time_of(connection, at.seq)
        if pending is not None:
            # This row has the time of the restore: another one of the same backup is another incident.
            row = connection.execute("SELECT * FROM audit WHERE seq=?", (pending["seq"],)).fetchone()
            start, since = Position(pending["seq"], digest(*row)), pending["at"]
        sidecar_id = None if enrolment is None else enrolment.sidecar_id
        confirmed = None
        if record is not None and record.confirmed.seq:
            sidecar_id, confirmed = sidecar_id or record.sidecar_id, record.confirmed
        return f"sidecar@{digest('recovery', self.project, sidecar_id, confirmed, start)[:16]}", since, False

    def scopes(self, connection: sqlite3.Connection, pipelines: Sequence[str] = ()) -> list[tuple[str, str]]:
        """Every principal scope and pipeline with a row in the sidecar, and the pipelines that are named."""
        tables = [row[0] for row in connection.execute(
            "SELECT m.name FROM sqlite_master m JOIN pragma_table_info(m.name) c"
            " WHERE m.type='table' AND c.name='pipeline_id'")]
        rows = connection.execute(
            " UNION ".join(f"SELECT principal_scope, pipeline_id FROM {table}" for table in tables)).fetchall()
        found = {(row[0], row[1]) for row in rows if row[1] != BINDING and (row[0], row[1]) != NAMESPACE}
        return sorted(found | {(self.scope.principal_scope, pipeline) for pipeline in pipelines})

    def require_reviewer_in(self, scopes: Sequence[tuple[str, str]]) -> list[Scope]:
        mine, denied, elsewhere = [], 0, 0
        for key in scopes:
            scope = Scope(*key, self.scope.principal)
            try:
                authorize(self.directory, scope, reviewer=True)
                mine.append(scope)
            except AccessDenied:
                denied += 1
                elsewhere += scope.principal_scope != self.scope.principal_scope
        if denied:
            raise AccessDenied(
                f"principal {self.scope.principal!r} is not an authorized reviewer in {denied} of the {len(scopes)}"
                " pipelines concerned" + (
                    f"; {elsewhere} belong to other principal scopes, which [knowledge] does not know. Use"
                    " ncp.integration.reopen in Python, with a directory that knows all of them" if elsewhere else ""))
        return mine

    def notes(self) -> list[dict[str, Any]]:
        """The refusals that ``Visibility`` has noted next to the record. If they cannot be read, that is no obstacle."""
        try:
            found = json.loads(self.witness.read(f"refused:{self.project}") or "[]")
            return [{**note, "at": _iso(note["at"])} for note in found]
        except (StateError, ValueError, TypeError, KeyError):
            return []

    # -- telling the witness ---------------------------------------------

    def enrol_row(self, connection: sqlite3.Connection, sidecar_id: str) -> None:
        self.state.audit(connection, sidecar_scope(self.scope.principal), "witness_enrolled", *ENROLMENT,
                         to_state="enrolled", sidecar_id=sidecar_id, project=self.project,
                         location=self.witness.location)

    def left_store(self) -> bool:
        """Whether the store has a record of this project although the witness is a file now."""
        try:
            return (isinstance(self.witness, FileWitness)
                    and StoreWitness(self.store).read(self.project) is not None)
        except RecordsUnsupported:
            return False

    def close_old_place(self, enrolment: Enrolment) -> None:
        """Mark the record of the project this sidecar was enrolled for, so that nothing goes on or starts there.

        Before the commit: if this run ends in between, both places pause.
        """
        if enrolment.project == self.project or enrolment.location != self.witness.location:
            return
        try:
            raw, record = find_record(self.witness, enrolment.project)
        except RecordDamaged:
            return  # nobody can go on by that
        if record is not None and record.sidecar_id == enrolment.sidecar_id and not self.witness.advance(
                enrolment.project, raw, moved_marker(record.sidecar_id)):
            raise RevisionConflict("the sidecar is being written at its old place; stop that and run it again")

    def make_file(self) -> None:
        if isinstance(self.witness, FileWitness) and not os.path.lexists(self.witness.path):
            self.witness.create()

    def rebase(self, seen: _Case) -> None:
        """Put sidecar and witness in step, with the recovery pending: as after a managed restore, but recorded."""
        case, sidecar_id = seen, ""

        def reserve(before: Position, after: Position) -> tuple[str, str | None, str]:
            # What was confirmed stays until this is committed, and without a record nothing was. A crash in
            # between would otherwise make an older copy look like a file that lacks one row.
            confirmed = Position(0, "") if case.record is None else case.record.confirmed
            return self.project, case.raw, Record(sidecar_id, after, confirmed).to_json()

        with self.state.transaction(reserve=reserve) as connection:
            case = self.look(connection)
            if case.incident != seen.incident:
                raise RevisionConflict("the sidecar or its witness changed meanwhile; run it again")
            if case.standing.ok:
                return  # another reviewer was faster
            enrolment, record = case.enrolment, case.record
            sidecar_id = (enrolment.sidecar_id if enrolment is not None else
                          record.sidecar_id if record is not None else _new_id())
            intended = None if record is None else record.intended.seq
            self.state.audit(
                connection, sidecar_scope(self.scope.principal), "recovery_pending", *RECOVERY,
                from_state=None if case.pending is None else "pending", to_state="pending",
                reason=f"the sidecar does not match its witness: {case.standing.value}",
                seq=max(case.at.seq, intended or 0) + 1, incident=case.incident, since=case.since,
                standing=case.standing.value, sidecar=case.at.seq, intended=intended,
                confirmed=None if record is None else record.confirmed.seq, missing=case.missing,
            )
            if enrolment is None or (enrolment.project, enrolment.location) != (self.project, self.witness.location):
                self.enrol_row(connection, sidecar_id)
            self.make_file()
            if enrolment is not None:
                self.close_old_place(enrolment)


def _new_id() -> str:
    return f"sc_{uuid4().hex}"


# -- what is missing -------------------------------------------------------


def _time_of(connection: sqlite3.Connection, seq: int) -> float:
    row = connection.execute("SELECT at FROM audit WHERE seq=?", (seq,)).fetchone()
    return 0.0 if row is None else float(row["at"])


def _has(connection: sqlite3.Connection, at: Position) -> bool:
    row = connection.execute("SELECT * FROM audit WHERE seq=?", (at.seq,)).fetchone()
    return row is not None and digest(*row) == at.digest


def _missing(connection: sqlite3.Connection, record: Record | None) -> dict[str, int | None] | None:
    """The audit rows the witness knows of and the file lacks."""
    if record is None:
        return {"from": None, "to": None}
    if _has(connection, record.intended):
        return None
    if not record.confirmed.seq:  # started for a sidecar whose witness was lost, and never committed
        return {"from": None, "to": None}
    if _has(connection, record.confirmed):
        return {"from": record.confirmed.seq + 1, "to": record.intended.seq}
    # The rows a restore or a new binding added to an older copy have taken numbers of the ones it lacks.
    last = connection.execute(
        "SELECT COALESCE(MAX(seq), 0) FROM audit WHERE pipeline_id<>? AND NOT (principal_scope=? AND pipeline_id=?"
        " AND action='recovery_pending' AND json_extract(detail_json, '$.incident') IS NULL)", (BINDING, *NAMESPACE),
    ).fetchone()[0]
    return {"from": last + 1 if last < record.confirmed.seq else None, "to": record.intended.seq}


def _recorded_as_missing(connection: sqlite3.Connection) -> list[dict[str, int | None] | None]:
    """What earlier runs found missing, as long as nobody has closed it."""
    rows = connection.execute(
        "SELECT action, detail_json FROM audit WHERE principal_scope=? AND pipeline_id=? AND entity_kind=? AND"
        " entity_id=? ORDER BY seq DESC", (*NAMESPACE, *RECOVERY))
    found = []
    for row in rows:
        if row["action"] == "recovery_closed":
            break
        detail = json.loads(row["detail_json"])
        if "incident" in detail:
            found.append(detail["missing"])
    return found


def _joined(parts: Sequence[dict[str, int | None] | None]) -> dict[str, int | None] | None:
    ranges = [part for part in parts if part is not None]
    if not ranges:
        return None
    starts, ends = [part["from"] for part in ranges], [part["to"] for part in ranges]
    return {"from": None if None in starts else min(n for n in starts if n is not None),
            "to": None if None in ends else max(n for n in ends if n is not None)}


# -- status and enrolment ----------------------------------------------------


def _state_of(work: _Work, case: _Case) -> dict[str, Any]:
    return {
        "standing": case.standing.value,
        "recovery": None if case.pending is None else {
            "reason": case.pending["reason"], "at": _iso(case.pending["at"])},
        "sequence": {"sidecar": case.at.seq, "intended": None if case.record is None else case.record.intended.seq,
                     "confirmed": None if case.record is None else case.record.confirmed.seq},
        "notes": work.notes(),
    }


def _witness_of(work: _Work, case: _Case) -> dict[str, Any]:
    file = work.witness if isinstance(work.witness, FileWitness) else None
    return {"ok": case.standing.ok and case.pending is None, "enrolled": case.enrolment is not None,
            "witness": "store" if file is None else "file", "path": None if file is None else str(file.path),
            **_state_of(work, case)}


def witness_status(
    config: NCPConfig, store: Any, *, pipeline_id: str, principal: str, directory: PrincipalDirectory | None = None,
    clock: Clock | None = None,
) -> dict[str, Any]:
    """Whether the sidecar is enrolled and how it compares with its witness. Reads only.

    ``ok`` is False while protected reads are paused. ``principal`` has to be a reviewer in ``pipeline_id``.
    """
    work = _Work(config, store, pipeline_id, principal, directory, clock, read_only=True)
    with work.looking() as (_, case):
        return _witness_of(work, case)


def enrol(
    config: NCPConfig, store: Any, *, pipeline_id: str, principal: str, directory: PrincipalDirectory | None = None,
    clock: Clock | None = None,
) -> dict[str, Any]:
    """Start the witness of a sidecar that has none yet. Repeating it changes nothing.

    It never repairs: whatever does not fit together is for :func:`reopen`.
    ``changed`` in the answer says whether the sidecar was enrolled just now.
    """
    work = _Work(config, store, pipeline_id, principal, directory, clock)
    sidecar_id = _new_id()

    def reserve(before: Position, after: Position) -> tuple[str, str | None, str]:
        return work.project, None, Record(sidecar_id, after, before).to_json()

    with work.state.transaction(reserve=reserve) as connection:
        case = work.look(connection)
        if case.pending is not None:
            raise TransitionRefused("a recovery is pending; close it with `ncp knowledge reopen` first")
        new = case.enrolment is None and case.raw is None
        if not new and not case.standing.ok:
            raise TransitionRefused(f"the sidecar does not match its witness ({case.standing.value}); a reviewer has"
                                    " to clear that up with `ncp knowledge reopen`")
        if new and work.left_store():
            raise TransitionRefused("the store has a witness record of this project, so the sidecar may be a copy from"
                                    " before it was enrolled there; a reviewer has to clear that up with"
                                    " `ncp knowledge reopen --recreate-witness`")
        if new:
            work.make_file()
            work.enrol_row(connection, sidecar_id)
    with work.looking() as (_, case):
        return {"changed": new, **_witness_of(work, case)}


# -- reopening ---------------------------------------------------------------


def reopen(
    config: NCPConfig, store: Any, *, pipeline_id: str, principal: str, reason: str = "",
    evidence_ids: Sequence[str] = (), holds: Sequence[tuple[str, str]] = (), no_missing_holds: bool = False,
    recreate_witness: bool = False, dry_run: bool = False, directory: PrincipalDirectory | None = None,
    clock: Clock | None = None, limits: RecoveryLimits | None = None,
) -> dict[str, Any]:
    """Let protected reads go on after the sidecar was restored or fell behind its witness.

    ``principal`` has to be a reviewer in every pipeline the sidecar covers.
    ``evidence_ids`` name chunks in ``pipeline_id`` that cite the ``incident`` of
    the report. ``holds`` are the ``(pipeline, chunk id)`` that were on hold and
    are not in this file; ``no_missing_holds`` states that there are none.
    ``recreate_witness`` accepts that the witness is gone or was moved.

    ``closed`` in the report says whether reads go on, ``still_open`` why not. A
    refusal is raised, with the report as its ``report`` once the caller has
    turned out to be entitled to it. ``dry_run`` changes nothing, and refuses
    only if there is nothing to reopen or this is the wrong file.
    """
    holds = list(dict.fromkeys((str(pipeline), str(chunk_id)) for pipeline, chunk_id in holds))
    if holds and no_missing_holds:
        raise InvalidInput("name the missing holds or state that there are none, not both")
    work = _Work(config, store, pipeline_id, principal, directory, clock, read_only=dry_run)
    with work.looking() as (connection, case):
        scopes = work.require_reviewer_in(work.scopes(connection, [pipeline for pipeline, _ in holds]))
        described = _described(connection, scopes, case)
    report = _report(work, case, _shown(work, described), dry_run=dry_run)
    if case.pending is None and case.standing.ok:
        raise _refusal(TransitionRefused("nothing to reopen" + _not_in_place(work, holds)), report)
    if case.foreign:
        raise _refusal(TransitionRefused(
            "this is not the sidecar of this witness; restore the right file"), report)

    questions = _open_questions(work, case, reason, evidence_ids, holds, recreate_witness)
    unstated = case.missing is not None and not holds and not no_missing_holds
    report["still_open"] = [name for name, _ in questions] + ["missing_holds_not_stated"] * unstated
    if dry_run:
        return report
    if questions:
        raise _refusal(questions[0][1], report)
    try:
        if not case.standing.ok:
            work.rebase(case)
        with work.looking() as (_, now):
            if now.pending is None or now.incident != case.incident:
                raise RevisionConflict("the sidecar or its witness changed meanwhile; run it again")
        if not unstated:
            left = _reconcile(work, scopes, case.incident, evidence_ids[0], holds, limits or RecoveryLimits())
            report["still_open"] = left or _close(work, scopes, now, reason, evidence_ids)
            report["closed"] = not report["still_open"]
        with work.looking() as (connection, now):
            described = _described(connection, scopes, case)
        report |= {**_state_of(work, now), "scopes": _shown(work, described)}
    except AccessDenied:
        raise
    except (RevisionConflict, TransitionRefused) as exc:  # perhaps another reviewer has closed it, without these
        raise _refusal(type(exc)(f"{exc}{_not_in_place(work, holds)}"), report) from exc
    except ConsistencyError as exc:
        raise _refusal(exc, report)
    return report


def _refusal(exc: ConsistencyError, report: dict[str, Any]) -> ConsistencyError:
    setattr(exc, "report", report)
    return exc


def _not_in_place(work: _Work, holds: Sequence[tuple[str, str]]) -> str:
    """The stated holds that nothing will place any more, for a message."""
    left = []
    for pipeline, chunk_id in holds:
        try:
            held = work.guarded(Scope(work.scope.principal_scope, pipeline, work.scope.principal)).item_status(
                chunk_id).held
        except ConsistencyError:
            held = False
        if not held:
            left.append(f"{pipeline}/{chunk_id}")
    if not left:
        return ""
    return (f". Not on hold: {', '.join(left)}. If this is not to be repeated, place each of them with"
            " Consistency.transition(chunk_id, item_status(chunk_id).revision, reason, to=\"quarantined\")")


def _report(work: _Work, case: _Case, scopes: list[dict[str, Any]], *, dry_run: bool) -> dict[str, Any]:
    return {
        "closed": False, "dry_run": dry_run, "still_open": [], "incident": case.incident,
        "cite": f"write a tool_result or user_verified chunk in pipeline {work.scope.pipeline_id!r}, not before"
                f" {_iso(case.since)}, with {case.incident!r} in its source_refs, and pass its id as evidence",
        "missing": case.missing, **_state_of(work, case), "scopes": scopes,
    }


def _open_questions(
    work: _Work, case: _Case, reason: str, evidence_ids: Sequence[str], holds: Sequence[tuple[str, str]],
    recreate_witness: bool,
) -> list[tuple[str, ConsistencyError]]:
    """What the reviewer has not answered yet, found out before anything is changed."""
    found: list[tuple[str, ConsistencyError]] = []
    if case.lost and not recreate_witness:
        found.append((case.standing.value if case.standing is Standing.WITNESS_DAMAGED else "witness_missing",
                      TransitionRefused(
            "the witness has a record that nobody can go on by: it is damaged, or the project was moved elsewhere from"
            " here. Replace it with --recreate-witness; how far the sidecar had got is not known then" if case.standing is Standing.WITNESS_DAMAGED else
            "this sidecar has never been enrolled with the configured witness; use `ncp knowledge witness --create`,"
            " or --recreate-witness if it is an old copy or was restored" if case.enrolment is None else
            "the witness has no record of this sidecar, or is not where the sidecar was enrolled. Put it back, or"
            " start a new one with --recreate-witness; how far the sidecar had got is not known then")))
    try:
        require_text(reason, "reason", limit=300)
    except InvalidInput as exc:
        found.append(("reason_missing", exc))
    try:
        if not evidence_ids:
            raise EvidenceRejected("no evidence was given")
        _cited(work, case, evidence_ids)
    except ConsistencyError as exc:
        found.append((exc.code, exc))
    for pipeline, chunk_id in holds:
        try:
            work.guarded(Scope(work.scope.principal_scope, pipeline, work.scope.principal)).item_status(chunk_id)
        except ConsistencyError as exc:
            found.append(("hold_not_possible", exc))
    return found


def _cited(work: _Work, case: _Case, evidence_ids: Sequence[str]) -> str:
    """The evidence that cites the incident, or a refusal."""
    return work.guarded(work.scope).contracts.evidence(
        evidence_ids, {case.incident}, work.scope, work.grant, not_before=case.since)[case.incident]


# -- bringing the file up to date ----------------------------------------------


def _hold_reason(incident: str) -> str:
    return f"stated as missing in {incident}"


def _reconcile(
    work: _Work, scopes: Sequence[Scope], incident: str, evidence_id: str, holds: Sequence[tuple[str, str]],
    limits: RecoveryLimits,
) -> list[str]:
    """Place the stated holds, look at every source again, and hold every task. Returns what is left to do."""
    left: set[str] = set()
    for scope in scopes:
        guarded = work.guarded(scope)
        for pipeline, chunk_id in holds:
            if scope.key == (work.scope.principal_scope, pipeline):
                _hold(guarded, chunk_id, incident, evidence_id)
        after: str | None = ""
        for _ in range(max(1, limits.max_sources // _PAGE)):
            _, after = guarded.poll(after=after, limit=_PAGE, limits=limits.walk)
            if after is None:
                break
        if after is not None:
            left.add("sources_unchecked")
        for _ in range(limits.walk_passes):
            unfinished = guarded.impacts.incomplete(scope, limit=1)
            if not unfinished:
                break
            try:
                guarded.resume(unfinished[0], limits=limits.walk)
            except RevisionConflict:
                continue  # a worker has continued the same walk
        if guarded.impacts.incomplete(scope, limit=1):
            left.add("impact_incomplete")
        guarded.contracts.hold_active(incident, scope)
    return sorted(left)


def _hold(guarded: Consistency, chunk_id: str, incident: str, evidence_id: str) -> None:
    evidence: str | None = evidence_id
    try:
        guarded.contracts.readable_evidence(evidence_id, guarded.scope, authorize(guarded.directory, guarded.scope))
    except EvidenceUnavailable:
        evidence = None  # it belongs to another pipeline; the reason names the incident
    for left in reversed(range(3)):
        status = guarded.item_status(chunk_id)
        if status.held:
            return
        try:
            guarded.transition(chunk_id, status.revision, _hold_reason(incident), evidence, to="quarantined")
            return
        except RevisionConflict:
            if not left:
                raise


def _close(
    work: _Work, scopes: Sequence[Scope], seen: _Case, reason: str, evidence_ids: Sequence[str],
) -> list[str]:
    """Close the recovery, or say what is in the way."""
    assert seen.pending is not None
    with work.state.transaction() as connection:
        now = work.look(connection)
        if now.pending is None or (now.pending["seq"], now.incident) != (seen.pending["seq"], seen.incident):
            raise TransitionRefused("another reviewer has closed this recovery, or the sidecar was replaced again")
        try:
            evidence_id = _cited(work, now, evidence_ids)
        except (EvidenceRejected, EvidenceUnavailable) as exc:
            return [exc.code]  # it may be among what was just put on hold
        if connection.execute("SELECT 1 FROM impacts WHERE status='incomplete' LIMIT 1").fetchone() is not None:
            return ["impact_incomplete"]
        if set(work.scopes(connection)) - {scope.key for scope in scopes}:
            return ["new_pipeline"]
        withdrawn = withdraw_approvals(work.state, connection, work.scope, incident=seen.incident)
        done = _described(connection, scopes, seen)
        work.state.audit(
            connection, sidecar_scope(work.scope.principal), "recovery_closed", *RECOVERY, from_state="pending",
            to_state="closed", reason=reason, evidence_id=evidence_id, incident=seen.incident,
            holds_placed=[[scope["pipeline"], chunk_id] for scope in done for chunk_id in scope["holds_placed"]],
            drift=sum(len(scope["drifted"]) for scope in done),
            contracts_held=sum(scope["contracts_held"] for scope in done), approvals_withdrawn=withdrawn,
        )
    return []


def _described(connection: sqlite3.Connection, scopes: Sequence[Scope], case: _Case) -> list[dict[str, Any]]:
    """What the file holds per pipeline, and what was done about this incident, by this run or one before it.

    With every id: see :func:`_shown`.
    """
    first = connection.execute(
        "SELECT MIN(seq) FROM audit WHERE principal_scope=? AND pipeline_id=? AND entity_kind=? AND entity_id=?"
        " AND action='recovery_pending' AND json_extract(detail_json, '$.incident')=?",
        (*NAMESPACE, *RECOVERY, case.incident)).fetchone()[0]
    if first is None:  # not recorded yet, or a legacy sidecar, which has only the row of the restore
        first = case.at.seq if case.pending is None else case.pending["seq"]
    out = []
    for scope in scopes:
        def column(sql: str, *values: Any) -> list[Any]:
            return [row[0] for row in connection.execute(sql, (*scope.key, *values))]

        where = "WHERE principal_scope=? AND pipeline_id=?"
        since = f"FROM audit {where} AND seq>? AND action="
        items = column(f"SELECT item_id FROM quarantines {where} AND state IN ('quarantined', 'retired')"
                       " ORDER BY item_id")
        out.append({
            "principal_scope": scope.principal_scope, "pipeline": scope.pipeline_id,
            "open_holds": column(f"SELECT count(*) FROM holds {where} AND status='open'")[0],
            "held_items": items,
            "active_contracts": column(f"SELECT count(*) FROM contracts {where} AND status='active'")[0],
            "watched_sources": column(f"SELECT count(*) FROM sources {where}")[0],
            "incomplete_walks": column(f"SELECT count(*) FROM impacts {where} AND status='incomplete'")[0],
            "holds_placed": column(f"SELECT DISTINCT entity_id {since}'state_changed' AND to_state='quarantined'"
                                   " AND reason=? ORDER BY 1", first, _hold_reason(case.incident)),
            "drifted": column(f"SELECT DISTINCT json_extract(detail_json, '$.source_id') {since}'impact_recorded'"
                              " ORDER BY 1", first),
            "contracts_held": column(f"SELECT count(DISTINCT entity_id) {since}'hold_opened'", first)[0],
            "approvals_withdrawn": column(f"SELECT count(*) {since}'approval_withdrawn'", first)[0],
        })
    return out


def _shown(work: _Work, described: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """For a report: complete counts, and the ids of chunks that this reviewer may see."""
    out = []
    for scope in described:
        grant = authorize(work.directory, Scope(scope["principal_scope"], scope["pipeline"], work.scope.principal),
                          reviewer=True)
        shown: dict[str, Any] = {}
        for name, value in scope.items():
            if name in _ID_LISTS:
                shown[_ID_LISTS[name]] = len(value)
                value = _visible(work, grant, scope["pipeline"], value)
            shown[name] = value
        out.append(shown)
    return out


def _visible(work: _Work, grant: Grant, pipeline: str, ids: Iterable[str]) -> list[str]:
    ids, found = list(ids), []
    for start in range(0, len(ids), _PAGE):
        records = Sources(work.store, config=work.config).records(ids[start:start + _PAGE])
        for chunk_id in ids[start:start + _PAGE]:
            chunk = records.get(chunk_id, {}).get("chunk")
            if chunk is not None and grant.can_see(chunk, pipeline):
                found.append(chunk_id)
        if len(found) >= _MAX_IDS:
            break
    return found[:_MAX_IDS]
