"""A record outside the sidecar of how far the sidecar has got.

An older copy of the sidecar looks valid: all it lacks is the holds placed
since. The witness is what a restore of the sidecar alone does not bring back.
Every write announces its last audit row there first, commits, and then
confirms it, so a reader can tell a file that fell behind from the newest one.

A sidecar takes part once a reviewer has enrolled it. That choice is a row in
the sidecar itself, so a witness that is lost later is noticed.
"""

from __future__ import annotations

import json
import logging
import os
import secrets
import sqlite3
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any, NamedTuple, Protocol

from ncp.config import NCPConfig
from ncp.consistency.access import Scope
from ncp.consistency.errors import StateError
from ncp.consistency.state import _check_file, _create_file, _sync_directory, digest, dumps

logger = logging.getLogger(__name__)

# Audit rows about the file itself, apart from every team's own.
NAMESPACE = ("ncp.sidecar", "ncp.consistency.recovery")
ENROLMENT = ("sidecar_witness", "witness")
RECOVERY = ("sidecar_recovery", "sidecar")
# In place of a pipeline, kind and id of the rows that say which project and store a team's part belongs to.
BINDING = ("ncp.integration.binding", "sidecar_binding", "store")
# Seconds between attempts to undo or confirm. Others wait for the sidecar meanwhile, so about one in total.
PAUSES = (0.05, 0.15, 0.3, 0.5)


def sidecar_scope(actor: str) -> Scope:
    return Scope(*NAMESPACE, actor)


class Position(NamedTuple):
    """The highest audit row and a digest of all of it; ``(0, "")`` if there is none."""

    seq: int
    digest: str


_NEWEST = "SELECT MAX(seq) FROM audit"


class _Kind:
    """Rows about one entity of the file itself, of which the last one counts."""

    def __init__(self, entity: tuple[str, str], *actions: str) -> None:
        self.key, self.actions = (*NAMESPACE, *entity), actions
        self.values = (*self.key, *actions)
        self.last = ("SELECT MAX(seq) FROM audit WHERE principal_scope=? AND pipeline_id=? AND entity_kind=?"
                     f" AND entity_id=? AND action IN ({','.join('?' * len(actions))})")

    def read(self, connection: sqlite3.Connection) -> sqlite3.Row | None:
        row: sqlite3.Row | None = connection.execute(
            f"SELECT * FROM audit WHERE seq=({self.last})", self.values).fetchone()
        return row

    def among(self, rows: Sequence[sqlite3.Row]) -> sqlite3.Row | None:
        """The last of ``rows``, which are in order, that is one of these."""
        return next((row for row in reversed(rows) if row["action"] in self.actions and self.key == (
            row["principal_scope"], row["pipeline_id"], row["entity_kind"], row["entity_id"])), None)


_RECOVERIES = _Kind(RECOVERY, "recovery_pending", "recovery_closed")
_ENROLMENTS = _Kind(ENROLMENT, "witness_enrolled")
# One row can be all three. Without UNION, which takes SQLite longer to prepare than three statements.
_MARKS = (f"SELECT * FROM audit WHERE seq IN (({_NEWEST}), ({_RECOVERIES.last}), ({_ENROLMENTS.last})) ORDER BY seq",
          (*_RECOVERIES.values, *_ENROLMENTS.values))


def position(connection: sqlite3.Connection) -> Position:
    return _position(connection.execute(f"SELECT * FROM audit WHERE seq=({_NEWEST})").fetchone())


def _position(row: Sequence[Any] | None) -> Position:
    return Position(0, "") if row is None else Position(int(row[0]), digest(*row))


def recovery_pending(connection: sqlite3.Connection) -> dict[str, Any] | None:
    """The restore that nobody has reviewed yet, if there is one."""
    row = _RECOVERIES.read(connection)
    if row is None or not _is_pending(row):
        return None
    return {"seq": row["seq"], "at": row["at"], "reason": row["reason"], "detail": json.loads(row["detail_json"])}


def _is_pending(row: sqlite3.Row | None) -> bool:
    return row is not None and row["action"] == "recovery_pending"


class Closed(NamedTuple):
    """The row that ended the last recovery."""

    seq: int
    at: float


def last_recovery(connection: sqlite3.Connection) -> Closed | None:
    """The row that began or ended the last recovery. It changes with every restore and every review of one."""
    row = _RECOVERIES.read(connection)
    return None if row is None else Closed(row["seq"], row["at"])


def require_reviewed(connection: sqlite3.Connection) -> Closed | None:
    """Refuse a restored sidecar until a reviewer has closed the recovery: holds may be missing from it.

    Returns the last recovery there was. What was found out before it was closed
    may be about something that the file has lost.
    """
    row = _RECOVERIES.read(connection)
    _require_reviewed(row)
    return None if row is None else Closed(row["seq"], row["at"])


def _require_reviewed(row: sqlite3.Row | None) -> None:
    if _is_pending(row):
        raise StateError("the sidecar was restored and has not been reviewed")


@dataclass(frozen=True, slots=True)
class Enrolment:
    """Which witness a sidecar says it has."""

    sidecar_id: str
    project: str
    location: str


def bound_projects(connection: sqlite3.Connection) -> list[str]:
    """The projects this sidecar is bound to, by the last binding of each principal scope. Usually one or none."""
    rows = connection.execute(
        # One step per principal scope, not a scan of the table.
        "WITH RECURSIVE teams(name) AS (SELECT MIN(principal_scope) FROM audit UNION ALL SELECT"
        " (SELECT MIN(principal_scope) FROM audit WHERE principal_scope>name) FROM teams WHERE name IS NOT NULL)"
        " SELECT DISTINCT json_extract(a.detail_json, '$.project') FROM teams t JOIN audit a ON a.seq=(SELECT MAX(seq)"
        " FROM audit WHERE principal_scope=t.name AND pipeline_id=? AND entity_kind=? AND entity_id=?)", BINDING)
    return [row[0] for row in rows if row[0]]


def bound_project(connection: sqlite3.Connection, principal_scope: str) -> str | None:
    """The project this principal scope is bound to, if it is bound."""
    row = connection.execute(
        "SELECT json_extract(detail_json, '$.project') FROM audit WHERE principal_scope=? AND pipeline_id=?"
        " AND entity_kind=? AND entity_id=? ORDER BY seq DESC LIMIT 1", (principal_scope, *BINDING)).fetchone()
    return None if row is None else row[0]


def read_enrolment(connection: sqlite3.Connection) -> Enrolment | None:
    return _enrolment(_ENROLMENTS.read(connection))


def _enrolment(row: sqlite3.Row | None) -> Enrolment | None:
    if row is None:
        return None
    try:
        found = Enrolment(**json.loads(row["detail_json"]))
    except (TypeError, ValueError) as exc:
        raise StateError("the sidecar's enrolment is damaged") from exc
    if not all(isinstance(v, str) and v for v in (found.sidecar_id, found.project, found.location)):
        raise StateError("the sidecar's enrolment is damaged")
    return found


@dataclass(frozen=True, slots=True)
class Marks:
    """What a read of the sidecar is judged by: :func:`position`, :func:`require_reviewed`, :func:`read_enrolment`."""

    at: Position
    _recovery: sqlite3.Row | None
    _enrolled: sqlite3.Row | None

    def require_reviewed(self) -> None:
        _require_reviewed(self._recovery)

    @property
    def enrolment(self) -> Enrolment | None:
        return _enrolment(self._enrolled)


def read_marks(connection: sqlite3.Connection) -> Marks:
    """All three in one statement, which is what every read and every write costs."""
    rows = connection.execute(*_MARKS).fetchall()
    return Marks(_position(rows[-1] if rows else None), _RECOVERIES.among(rows), _ENROLMENTS.among(rows))


class RecordDamaged(StateError):
    """There is a record, but nobody can go on by it. Only a reviewer may replace it."""


class RecordsUnsupported(StateError):
    """The store cannot keep a witness record, so there is none in it either."""


_MOVED = "moved_sidecar_id"


def moved_marker(sidecar_id: str) -> str:
    """What replaces the record at the old place of a moved project, so that no file goes on or starts anew there."""
    return dumps({_MOVED: sidecar_id})


@dataclass(frozen=True, slots=True)
class Record:
    """What the witness knows: the last write announced, and the last one known to be committed."""

    sidecar_id: str
    intended: Position
    confirmed: Position

    def to_json(self) -> str:
        return dumps({"sidecar_id": self.sidecar_id, "intended": self.intended, "confirmed": self.confirmed})

    @classmethod
    def from_json(cls, text: str) -> Record:
        try:
            raw = json.loads(text)
            if isinstance(raw, dict) and _MOVED in raw:
                raise RecordDamaged("the project of this record was moved elsewhere; a reviewer can start a new one"
                                    " here with `ncp knowledge reopen --recreate-witness`")
            record = cls(raw["sidecar_id"], Position(*raw["intended"]), Position(*raw["confirmed"]))
            sound = record.to_json() == text and isinstance(record.sidecar_id, str) and record.sidecar_id != ""
            for at in (record.intended, record.confirmed):
                sound = sound and type(at.seq) is int and at.seq >= 0 and isinstance(at.digest, str)
            sound = sound and record.confirmed.seq <= record.intended.seq
        except (KeyError, TypeError, ValueError) as exc:
            raise RecordDamaged("the witness record is damaged") from exc
        if not sound:
            raise RecordDamaged("the witness record is damaged")
        return record


# -- where the record is kept ----------------------------------------------


class Witness(Protocol):
    """Raises :class:`StateError` for whatever goes wrong; it never answers with a guess."""

    # "store", or a digest of the place. Recorded in the sidecar, so another witness is not taken for this one.
    location: str
    # Whether a missing record is a fault even if the sidecar does not say that it has one.
    required: bool

    def read(self, project: str) -> str | None: ...

    def advance(self, project: str, old: str | None, new: str | None) -> bool:
        """Replace ``old`` (None: nothing yet) by ``new``. False if something else is there. Durable on return.

        ``new=None`` removes ``old``. Only the undo of a first record asks for that.
        """


@contextmanager
def _surfaced() -> Iterator[None]:
    """Any failure of a witness as a :class:`StateError`, with its cause."""
    try:
        yield
    except StateError:
        raise
    except Exception as exc:
        raise StateError("the witness of the sidecar cannot be used") from exc


def _require_one(old: str | None, new: str | None) -> None:
    if old is None and new is None:
        raise ValueError("removing a witness record takes the record to remove")


class StoreWitness:
    """The record in the NCP store. Notices a sidecar restored alone, not together with the store."""

    location = "store"
    required = False

    def __init__(self, store: Any) -> None:
        self._store = store

    def read(self, project: str) -> str | None:
        with _surfaced():
            try:
                ask = self._store.get_sidecar_witness
            except AttributeError as exc:
                raise self._unsupported() from exc
            try:
                raw = ask(project)
            except NotImplementedError as exc:
                raise self._unsupported() from exc
            if raw is not None and not isinstance(raw, str):
                raise StateError("the store did not answer with a witness record; is it an async one?")
            return raw

    def _unsupported(self) -> StateError:
        if hasattr(self._store, "async_get_chunk_records_by_ids"):  # it may well have a record
            return StateError("an async store cannot be asked for its witness record directly; use AsyncConsistency"
                              " without witness=, or wrap the store in AsyncStoreBridge")
        return RecordsUnsupported("this store cannot keep a witness record; name a file in [knowledge] witness")

    def advance(self, project: str, old: str | None, new: str | None) -> bool:
        _require_one(old, new)
        with _surfaced():
            return self._store.swap_sidecar_witness(project, old, new)


class FileWitness:
    """The record in a file of its own, for a volume that is not restored together with the store."""

    required = True

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path).expanduser().absolute()
        self.location = digest("file", os.path.realpath(self.path))

    def create(self) -> FileWitness:
        """Make the file. Nothing else does: a new, empty one would hide that the old one is gone.

        It appears complete or not at all, so a creation that was killed can be repeated.
        """
        with _surfaced():
            if os.path.lexists(self.path):
                raise StateError(f"{self.path} already exists")
            working = FileWitness(self.path.with_name(f".witness-{secrets.token_hex(16)}.tmp"))
            _create_file(working.path)
            try:
                with working._connection() as connection:
                    connection.execute("CREATE TABLE witness (project TEXT PRIMARY KEY, record TEXT NOT NULL)")
                os.link(working.path, self.path)
            except FileExistsError as exc:
                raise StateError(f"{self.path} already exists") from exc
            finally:
                working.path.unlink(missing_ok=True)
            _sync_directory(self.path.parent)
        return self

    def read(self, project: str) -> str | None:
        with _surfaced(), self._connection() as connection:
            row = connection.execute("SELECT record FROM witness WHERE project=?", (project,)).fetchone()
            return None if row is None else row[0]

    def advance(self, project: str, old: str | None, new: str | None) -> bool:
        _require_one(old, new)
        with _surfaced(), self._connection() as connection:
            if old is None:
                changed = connection.execute(
                    "INSERT INTO witness VALUES (?, ?) ON CONFLICT DO NOTHING", (project, new))
            elif new is None:
                changed = connection.execute("DELETE FROM witness WHERE project=? AND record=?", (project, old))
            else:
                changed = connection.execute(
                    "UPDATE witness SET record=? WHERE project=? AND record=?", (new, project, old))
            return changed.rowcount == 1

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        _check_file(self.path)
        connection = sqlite3.connect(f"{self.path.as_uri()}?mode=rw", uri=True, isolation_level=None, timeout=10)
        try:
            # FULL plus the directory: with a rollback journal, FULL alone can lose the last commit on power loss.
            connection.execute("PRAGMA synchronous=EXTRA")
            yield connection
        finally:
            connection.close()


def configured_witness(config: NCPConfig, store: Any) -> Witness:
    """What ``[knowledge] witness`` names: the store, or a file, relative to the project."""
    where = config.knowledge.witness
    return StoreWitness(store) if where == "store" else FileWitness(config.project_root / where)


# -- comparing the two -----------------------------------------------------


class Standing(str, Enum):
    """How a sidecar compares with its witness."""

    LEGACY = "legacy"
    CONFIRMED = "confirmed"
    UNCONFIRMED = "unconfirmed"  # a crash after the commit; the next write confirms it
    OLDER_COPY = "older_copy"
    UNRESOLVED = "unresolved"  # a crash before the commit, or the last write was rolled back
    AHEAD = "ahead"
    FORKED = "forked"
    WRONG_IDENTITY = "wrong_identity"
    WITNESS_MISSING = "witness_missing"
    WITNESS_DAMAGED = "witness_damaged"  # only in reports; see RecordDamaged
    ENROLMENT_MISSING = "enrolment_missing"

    @property
    def ok(self) -> bool:
        return self in (Standing.LEGACY, Standing.CONFIRMED, Standing.UNCONFIRMED)


def standing(enrolment: Enrolment | None, at: Position, record: Record | None, witness: Witness) -> Standing:
    """Reads nothing. ``at`` is where the sidecar is."""
    if enrolment is None:
        if record is not None:
            return Standing.ENROLMENT_MISSING
        return Standing.WITNESS_MISSING if witness.required else Standing.LEGACY
    if record is None:
        return Standing.WITNESS_MISSING
    if enrolment.sidecar_id != record.sidecar_id or enrolment.location != witness.location:
        return Standing.WRONG_IDENTITY
    if at.seq > record.intended.seq:
        return Standing.AHEAD
    if at.seq == record.intended.seq:
        if at != record.intended:
            return Standing.FORKED
        return Standing.CONFIRMED if record.intended == record.confirmed else Standing.UNCONFIRMED
    return Standing.UNRESOLVED if at.seq >= record.confirmed.seq else Standing.OLDER_COPY


def read_record(witness: Witness, project: str) -> tuple[str | None, Record | None]:
    """The record as it is stored, which is what ``advance`` compares with, and what it says."""
    raw = witness.read(project)
    return raw, None if raw is None else Record.from_json(raw)


def find_raw(witness: Witness, project: str) -> str | None:
    """The record as it is stored. A witness file that is gone, or not made yet, is a missing record and no error."""
    if isinstance(witness, FileWitness) and not os.path.lexists(witness.path):
        return None
    return witness.read(project)


def find_record(witness: Witness, project: str) -> tuple[str | None, Record | None]:
    """:func:`read_record`, on the terms of :func:`find_raw`."""
    raw = find_raw(witness, project)
    return raw, None if raw is None else Record.from_json(raw)


# -- one write -------------------------------------------------------------

# (position before the write, position after it) -> (project, record to replace or None, new record).
# The new record has ``intended`` at the second position. It may be asked twice, so it must only read.
Reserve = Callable[[Position, Position], tuple[str, str | None, str]]


def require_no_record(witness: Witness, projects: Sequence[str]) -> None:
    """Refuse a write to a sidecar without an enrolment if the witness knows one of its project.

    It is a copy from before the enrolment, or the enrolment was killed.
    """
    try:
        found = any(find_record(witness, project)[1] is not None for project in projects)
    except RecordsUnsupported:
        return
    if found:
        raise StateError(f"the sidecar does not match its witness ({Standing.ENROLMENT_MISSING.value});"
                         " nothing was written")


def require_in_step(witness: Witness, enrolment: Enrolment, at: Position) -> str | None:
    """Refuse unless the file is where its last write ended. Returns the record as it is stored."""
    raw, record = read_record(witness, enrolment.project)
    found = standing(enrolment, at, record, witness)
    if not found.ok:
        raise StateError(f"the sidecar does not match its witness ({found.value}); nothing was written")
    return raw


def continuing(witness: Witness, enrolment: Enrolment) -> Reserve:
    """What an ordinary write reserves: allowed only from exactly where the last one ended."""

    def reserve(before: Position, after: Position) -> tuple[str, str | None, str]:
        raw = require_in_step(witness, enrolment, before)
        return enrolment.project, raw, Record(enrolment.sidecar_id, after, before).to_json()

    return reserve


class Reservation:
    """What the witness is told about one write. Used by ``Sidecar.transaction`` only."""

    def __init__(self, witness: Witness, before: Position, after: Position) -> None:
        self.before, self.after = before, after
        self._witness = witness
        self._told: tuple[str, str | None, str] | None = None

    def take(self, reserve: Reserve) -> None:
        for _ in range(2):  # the previous writer may confirm its commit in between, once
            project, old, new = reserve(self.before, self.after)
            if Record.from_json(new).intended != self.after:
                raise StateError("a reservation has to name the position after the write")
            self._told = (project, old, new)  # kept if advance fails: it may have arrived all the same
            if self._witness.advance(project, old, new):
                return
            self._told = None
        raise StateError("somebody else moved the witness of the sidecar; nothing was written")

    def confirm(self) -> None:
        """After the commit. A failure changes nothing about that: the next write confirms this one."""
        if self._told is not None:
            record = Record.from_json(self._told[2])
            self._replace(Record(record.sidecar_id, record.intended, record.intended).to_json(), "confirmation")

    def undo(self) -> None:
        """Only while the sidecar is known to be where it was before. A first record is removed again."""
        if self._told is not None:
            self._replace(self._told[1], "undo")

    def _replace(self, new: str | None, what: str) -> None:
        """Try for about a second: a reservation that stays pauses every read, a missing confirmation nothing."""
        assert self._told is not None
        until = time.monotonic() + sum(PAUSES)
        for pause in (*PAUSES, None):
            try:
                # False: an earlier attempt or a later writer has done it, or the reservation never arrived.
                self._witness.advance(self._told[0], self._told[2], new)
                return
            except Exception as exc:
                if pause is None or time.monotonic() > until:  # a witness may also be slow to fail
                    logger.warning("sidecar witness: %s failed (%s)", what, type(exc).__name__)
                    return
            time.sleep(pause)
