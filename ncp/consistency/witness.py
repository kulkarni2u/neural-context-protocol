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
from collections.abc import Callable, Iterator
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


def sidecar_scope(actor: str) -> Scope:
    return Scope(*NAMESPACE, actor)


class Position(NamedTuple):
    """The highest audit row and a digest of all of it; ``(0, "")`` if there is none."""

    seq: int
    digest: str


def position(connection: sqlite3.Connection) -> Position:
    row = connection.execute("SELECT * FROM audit ORDER BY seq DESC LIMIT 1").fetchone()
    return Position(0, "") if row is None else Position(int(row["seq"]), digest(*row))


def _latest(connection: sqlite3.Connection, entity: tuple[str, str], *actions: str) -> sqlite3.Row | None:
    return connection.execute(
        "SELECT * FROM audit WHERE principal_scope=? AND pipeline_id=? AND entity_kind=? AND entity_id=?"
        f" AND action IN ({','.join('?' * len(actions))}) ORDER BY seq DESC LIMIT 1", (*NAMESPACE, *entity, *actions),
    ).fetchone()


def recovery_pending(connection: sqlite3.Connection) -> dict[str, Any] | None:
    """The restore that nobody has reviewed yet, if there is one."""
    row = _latest(connection, RECOVERY, "recovery_pending", "recovery_closed")
    if row is None or row["action"] != "recovery_pending":
        return None
    return {"seq": row["seq"], "at": row["at"], "reason": row["reason"], "detail": json.loads(row["detail_json"])}


@dataclass(frozen=True, slots=True)
class Enrolment:
    """Which witness a sidecar says it has."""

    sidecar_id: str
    project: str
    location: str


def read_enrolment(connection: sqlite3.Connection) -> Enrolment | None:
    row = _latest(connection, ENROLMENT, "witness_enrolled")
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
            record = cls(raw["sidecar_id"], Position(*raw["intended"]), Position(*raw["confirmed"]))
            sound = record.to_json() == text and isinstance(record.sidecar_id, str) and record.sidecar_id != ""
            for at in (record.intended, record.confirmed):
                sound = sound and type(at.seq) is int and at.seq >= 0 and isinstance(at.digest, str)
            sound = sound and record.confirmed.seq <= record.intended.seq
        except (KeyError, TypeError, ValueError) as exc:
            raise StateError("the witness record is damaged") from exc
        if not sound:
            raise StateError("the witness record is damaged")
        return record


# -- where the record is kept ----------------------------------------------


class Witness(Protocol):
    """Raises :class:`StateError` for whatever goes wrong; it never answers with a guess."""

    # "store", or a digest of the place. Recorded in the sidecar, so another witness is not taken for this one.
    location: str
    # Whether a missing record is a fault even if the sidecar does not say that it has one.
    required: bool

    def read(self, project: str) -> str | None: ...

    def advance(self, project: str, old: str | None, new: str) -> bool:
        """Replace ``old`` (None: nothing yet) by ``new``. False if something else is there. Durable on return."""


@contextmanager
def _surfaced() -> Iterator[None]:
    try:
        yield
    except StateError:
        raise
    except Exception as exc:
        raise StateError("the witness of the sidecar cannot be used") from exc


class StoreWitness:
    """The record in the NCP store. Notices a sidecar restored alone, not together with the store."""

    location = "store"
    required = False

    def __init__(self, store: Any) -> None:
        self._store = store

    def read(self, project: str) -> str | None:
        with _surfaced():
            return self._store.get_sidecar_witness(project)

    def advance(self, project: str, old: str | None, new: str) -> bool:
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

    def advance(self, project: str, old: str | None, new: str) -> bool:
        with _surfaced(), self._connection() as connection:
            if old is None:
                changed = connection.execute(
                    "INSERT INTO witness VALUES (?, ?) ON CONFLICT DO NOTHING", (project, new))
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


def find_record(witness: Witness, project: str) -> tuple[str | None, Record | None]:
    """:func:`read_record` for a reviewer's commands, where a file that is gone is a missing record and no error."""
    if isinstance(witness, FileWitness) and not os.path.lexists(witness.path):
        return None, None
    return read_record(witness, project)


# -- one write -------------------------------------------------------------

# (position before the write, position after it) -> (project, record to replace or None, new record).
# The new record has ``intended`` at the second position. It may be asked twice, so it must only read.
Reserve = Callable[[Position, Position], tuple[str, str | None, str]]


def continuing(witness: Witness, enrolment: Enrolment) -> Reserve:
    """What an ordinary write reserves: allowed only from exactly where the last one ended."""

    def reserve(before: Position, after: Position) -> tuple[str, str | None, str]:
        raw, record = read_record(witness, enrolment.project)
        found = standing(enrolment, before, record, witness)
        if not found.ok:
            raise StateError(f"the sidecar does not match its witness ({found.value}); nothing was written")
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
        """Only while the sidecar is known to be where it was before."""
        if self._told is None:
            return
        if self._told[1] is None:
            logger.warning("the first record of a sidecar witness stays, but its enrolment was not committed")
            return
        self._replace(self._told[1], "undo")

    def _replace(self, new: str, what: str) -> None:
        assert self._told is not None
        try:
            # False: a later writer has confirmed this write, or the reservation never arrived.
            self._witness.advance(self._told[0], self._told[2], new)
        except Exception as exc:
            logger.warning("sidecar witness: %s failed (%s)", what, type(exc).__name__)
