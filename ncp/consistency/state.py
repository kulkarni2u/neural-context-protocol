"""The consistency sidecar: one access-restricted SQLite file on one host.

The NCP store stays authoritative. This file holds references, revisions,
holds, queues and audit rows; it never holds copies of source chunks. (Branch
items hold text authored in the branch, which exists nowhere else.)

The journal is SQLite's rollback journal, not WAL, so opening the file
read-only leaves no ``-wal``/``-shm`` files behind and a dry run cannot change
a byte on disk.
"""

from __future__ import annotations

import errno
import hashlib
import json
import logging
import os
import random
import secrets
import sqlite3
import stat
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ncp.consistency.access import Scope
from ncp.consistency.clock import Clock, SystemClock
from ncp.consistency.errors import StateBusy, StateError
from ncp.consistency.schema import APPLICATION_ID, MIGRATIONS, OPTIONAL

if TYPE_CHECKING:
    from ncp.consistency.witness import Reservation, Reserve, Witness

logger = logging.getLogger(__name__)

# What os.link reports on a file system without hard links; Linux says EPERM.
_NO_LINKS = frozenset({errno.EPERM, errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOSYS})

Guard = Callable[[sqlite3.Connection], None]
Migrations = Sequence[tuple[int, Sequence[str]]]

# Set by the maintenance worker: every write transaction re-checks the lease.
_GUARD: ContextVar[Guard | None] = ContextVar("ncp_consistency_guard", default=None)


@contextmanager
def fenced(guard: Guard) -> Iterator[None]:
    """Run ``guard`` inside every sidecar write transaction opened in this block."""
    token = _GUARD.set(guard)
    try:
        yield
    finally:
        _GUARD.reset(token)


def dumps(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(*parts: object) -> str:
    """SHA-256 over an unambiguous encoding of ``parts``."""
    return hashlib.sha256(dumps(list(parts)).encode("utf-8")).hexdigest()


def _is_busy(exc: sqlite3.OperationalError) -> bool:
    return exc.sqlite_errorcode & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)


def _checksum(statements: Sequence[str]) -> str:
    return digest(*(" ".join(s.split()) for s in statements))


class Sidecar:
    """Connection, migration, transaction and backup handling for the sidecar."""

    def __init__(
        self,
        path: str | Path,
        *,
        clock: Clock | None = None,
        read_only: bool = False,
        create: bool = True,
        lock_attempts: int = 60,
        lock_wait_ms: int = 100,
        migrations: Migrations = MIGRATIONS,
        witness: Witness | None = None,
    ) -> None:
        """Open the sidecar at ``path``.

        ``create=False`` opens an existing, current file for reading and writing
        and refuses otherwise. No later connection brings a removed file back:
        an empty new sidecar would silently report that nothing is held.

        ``witness`` is needed to write to a sidecar that was enrolled with one;
        see :mod:`ncp.consistency.witness`.
        """
        self.path = Path(path).expanduser().absolute()
        self.clock = clock or SystemClock()
        self.read_only = read_only
        self.create = create and not read_only
        self.witness = witness
        self.lock_attempts = max(1, int(lock_attempts))
        self.lock_wait_ms = max(1, int(lock_wait_ms))
        self._migrations = tuple(migrations)
        self._optional = tuple(m for m in OPTIONAL if m[0] > self.latest_version)
        if not self.create:
            if not self.path.exists():
                raise StateError(f"no sidecar at {self.path}; this open does not create one")
            _check_file(self.path)
            with self._connection() as connection:
                self._check_version(connection, allow_older=False)
        else:
            _prepare_file(self.path)
            self._migrate()

    # -- connections -----------------------------------------------------

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        try:
            if not self.create:
                connection = sqlite3.connect(
                    f"{self.path.as_uri()}?mode={'ro' if self.read_only else 'rw'}", uri=True, isolation_level=None,
                    timeout=self.lock_wait_ms / 1000,
                )
            else:
                connection = sqlite3.connect(
                    self.path, isolation_level=None, timeout=self.lock_wait_ms / 1000
                )
        except sqlite3.Error as exc:
            raise StateError(f"cannot open sidecar {self.path}: {exc}") from exc
        try:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys=ON")
            # Without this, INSERT OR REPLACE would delete an audit row unnoticed.
            connection.execute("PRAGMA recursive_triggers=ON")
            # Reads the file, so another process committing can block it.
            self._retry(lambda: connection.execute("PRAGMA synchronous=FULL"))
            yield connection
        except sqlite3.DatabaseError as exc:
            if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_READONLY_ROLLBACK:
                raise StateError(
                    f"a writer of {self.path} was killed, and {self.path.name}-journal next to it has to be rolled back"
                    " first. Keep the two together, open the sidecar once for writing (`ncp knowledge status`, or"
                    " Sidecar(path, create=False) in Python), and repeat this") from exc
            if isinstance(exc, sqlite3.OperationalError) and _is_busy(exc):
                raise StateBusy(f"sidecar {self.path} is locked") from exc
            raise StateError(f"sidecar operation failed: {exc}") from exc
        finally:
            connection.close()

    def _retry(self, action: Callable[[], Any]) -> Any:
        """Run ``action`` until it is not blocked by a lock, a bounded number of times."""
        for attempt in range(self.lock_attempts):
            try:
                return action()
            except sqlite3.OperationalError as exc:
                if not _is_busy(exc) or attempt == self.lock_attempts - 1:
                    raise
                time.sleep(random.uniform(0.001, 0.02))  # SQLite already waited lock_wait_ms
        raise AssertionError("unreachable")

    @contextmanager
    def exclusive(self) -> Iterator[sqlite3.Connection]:
        """The write lock, to look at the file while no writer is between its reservation and its commit.

        Rolled back at the end, unless the block has committed.
        """
        if self.read_only:
            raise StateError("sidecar is open read-only")
        with self._connection() as connection:
            self._retry(lambda: connection.execute("BEGIN IMMEDIATE"))
            try:
                yield connection
            finally:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")

    @contextmanager
    def transaction(self, *, reserve: Reserve | None = None) -> Iterator[sqlite3.Connection]:
        """One explicit write transaction: all of it commits, or none of it.

        If the sidecar has a witness and the transaction appends audit rows, the
        witness is told before the commit and again after it. ``reserve`` replaces
        the usual rule for what it is told, to enrol a sidecar or to reopen it.
        """
        from ncp.consistency.witness import (
            Reservation, bound_projects, continuing, position, read_marks, require_no_record,
        )

        reservation: Reservation | None = None
        with self.exclusive() as connection:
            guard = _GUARD.get()
            if guard is not None:
                guard(connection)
            marks = read_marks(connection)
            enrolment, before = marks.enrolment, marks.at
            legacy = enrolment is None and reserve is None and self.witness is not None
            projects = bound_projects(connection) if legacy else []
            try:
                yield connection
                after = position(connection)
                if after != before and projects:
                    assert self.witness is not None
                    require_no_record(self.witness, projects)
                if after != before and (reserve is not None or enrolment is not None):
                    reservation = Reservation(self._required_witness(), before, after)
                    if reserve is None:
                        assert enrolment is not None
                        reserve = continuing(self._required_witness(), enrolment)
                    reservation.take(reserve)
                # A reader can hold the commit back; the transaction stays open meanwhile.
                self._retry(lambda: connection.execute("COMMIT"))
            except BaseException:
                if reservation is not None:
                    if connection.in_transaction:
                        reservation.undo()  # nothing is committed, and nobody else can write before the rollback
                    else:
                        self._find_out(reservation)
                raise
            if reservation is not None:
                reservation.confirm()

    def require_in_step(self, connection: sqlite3.Connection) -> None:
        """Refuse a file that a write would be refused in, before something else than this file is changed.

        Needs the write lock: otherwise a writer may be between its reservation and its commit.
        """
        from ncp.consistency.witness import bound_projects, read_marks, require_in_step, require_no_record

        marks = read_marks(connection)
        if marks.enrolment is not None:
            require_in_step(self._required_witness(), marks.enrolment, marks.at)
        elif self.witness is not None:
            require_no_record(self.witness, bound_projects(connection))

    def _required_witness(self) -> Witness:
        if self.witness is None:
            raise StateError("this sidecar has a witness; open it together with its store"
                             " (witness=, or --project on the command line)")
        return self.witness

    def _find_out(self, reservation: Reservation) -> None:
        """After a commit that raised and left no transaction: only the file knows whether it happened."""
        from ncp.consistency.witness import position

        try:
            with self.exclusive() as connection:
                at = position(connection)
                if at == reservation.before:
                    reservation.undo()
                elif at == reservation.after:
                    reservation.confirm()
        except Exception as exc:  # the reservation stays, so reads pause until somebody has looked
            logger.warning("sidecar: the outcome of a commit is unknown (%s)", type(exc).__name__)

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        """A consistent read snapshot."""
        with self._connection() as connection:
            connection.execute("BEGIN")
            # The snapshot (and its lock) is taken by the first read, so retry that one.
            self._retry(lambda: connection.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone())
            try:
                yield connection
            finally:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")

    # -- schema ----------------------------------------------------------

    @property
    def latest_version(self) -> int:
        """The version every sidecar is brought to. One that has an optional part is newer."""
        return self._migrations[-1][0]

    def _check_version(self, connection: sqlite3.Connection, *, allow_older: bool) -> int:
        application_id = connection.execute("PRAGMA application_id").fetchone()[0]
        version = version_of(connection)
        tables = connection.execute("SELECT count(*) FROM sqlite_master").fetchone()[0]
        if application_id != APPLICATION_ID and (tables or not allow_older):
            raise StateError(f"{self.path} is not an NCP consistency sidecar")
        known = (*self._migrations, *self._optional)
        if version > known[-1][0]:
            raise StateError(
                f"sidecar schema v{version} is newer than this package supports (v{known[-1][0]})"
            )
        if version < self.latest_version and not allow_older:
            raise StateError(f"sidecar schema v{version} needs a migration; open it for writing first")
        if version:
            applied = dict(connection.execute("SELECT version, checksum FROM schema_migrations").fetchall())
            for number, statements in known:
                if number <= version and applied.get(number) != _checksum(statements):
                    raise StateError(f"sidecar migration v{number} does not match this package")
        return version

    def _migrate(self) -> None:
        with self._connection() as connection:
            self._retry(lambda: connection.execute("BEGIN IMMEDIATE"))
            try:
                version = self._check_version(connection, allow_older=True)
                if version == 0:
                    connection.execute(f"PRAGMA application_id={APPLICATION_ID}")
                    connection.execute(
                        "CREATE TABLE IF NOT EXISTS schema_migrations"
                        " (version INTEGER PRIMARY KEY, checksum TEXT NOT NULL, applied_at REAL NOT NULL)"
                    )
                self._apply(connection, version, self._migrations)
                self._retry(lambda: connection.execute("COMMIT"))
            except BaseException:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise

    def _apply(self, connection: sqlite3.Connection, version: int, migrations: Migrations) -> None:
        for number, statements in migrations:
            if number <= version:
                continue
            for statement in statements:
                connection.execute(statement)
            connection.execute(
                "INSERT INTO schema_migrations VALUES (?, ?, ?)",
                (number, _checksum(statements), self.clock.now()),
            )
            connection.execute(f"PRAGMA user_version={int(number)}")

    def add_optional(self, connection: sqlite3.Connection) -> None:
        """Bring the file to the newest version this package knows, in the caller's transaction."""
        self._apply(connection, version_of(connection), self._optional)

    def drop_optional(self, connection: sqlite3.Connection) -> None:
        """Let packages without the optional parts open the file again. Tables stay, with what is in them."""
        connection.execute("DELETE FROM schema_migrations WHERE version>?", (self.latest_version,))
        connection.execute(f"PRAGMA user_version={int(self.latest_version)}")

    def schema_version(self) -> int:
        with self.read() as connection:
            return version_of(connection)

    # -- audit -----------------------------------------------------------

    def audit(
        self,
        connection: sqlite3.Connection,
        scope: Scope,
        action: str,
        entity_kind: str,
        entity_id: str,
        *,
        from_state: str | None = None,
        to_state: str | None = None,
        reason: str | None = None,
        evidence_id: str | None = None,
        seq: int | None = None,
        **detail: object,
    ) -> None:
        """Append one audit row in the caller's transaction (never updated or deleted).

        ``seq`` leaves a gap, for a row that has to come after everything a witness knows of.
        """
        if seq is not None and seq <= connection.execute("SELECT COALESCE(MAX(seq), 0) FROM audit").fetchone()[0]:
            raise StateError("an audit row can only be appended")
        self._append(connection, scope, action, entity_kind, entity_id, from_state, to_state, reason, evidence_id,
                     detail, seq)

    def _append(
        self, connection: sqlite3.Connection, scope: Scope, action: str, entity_kind: str, entity_id: str,
        from_state: str | None, to_state: str | None, reason: str | None, evidence_id: str | None,
        detail: dict[str, Any], seq: int | None = None,
    ) -> None:
        connection.execute(
            "INSERT INTO audit (seq, principal_scope, pipeline_id, at, actor, action, entity_kind, entity_id,"
            " from_state, to_state, reason, evidence_id, detail_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (seq, *scope.key, self.clock.now(), scope.principal, action, entity_kind, entity_id,
             from_state, to_state, reason, evidence_id, dumps(detail)),
        )

    def timeline(self, scope: Scope, entity_kind: str, entity_id: str, *, limit: int = 200) -> list[dict]:
        with self.read() as connection:
            rows = connection.execute(
                "SELECT * FROM audit WHERE principal_scope=? AND pipeline_id=? AND entity_kind=?"
                " AND entity_id=? ORDER BY seq LIMIT ?",
                (*scope.key, entity_kind, entity_id, limit),
            ).fetchall()
        return [
            {
                "at": row["at"], "actor": row["actor"], "action": row["action"],
                "from": row["from_state"], "to": row["to_state"], "reason": row["reason"],
                "evidence_id": row["evidence_id"], **json.loads(row["detail_json"]),
            }
            for row in rows
        ]

    # -- overlay ---------------------------------------------------------

    def held_ids(self, scope: Scope, connection: sqlite3.Connection | None = None) -> set[str]:
        """Chunk ids under quarantine or retired in this scope."""
        with nullcontext(connection) if connection is not None else self.read() as reader:
            return ids_of_holds(hold_rows(reader, scope))

    # -- backup ----------------------------------------------------------

    def backup(self, destination: str | Path) -> Path:
        """Copy a consistent snapshot to a new, access-restricted file."""
        target = Path(destination).expanduser().absolute()
        _create_file(target)
        try:
            with self._connection() as source:
                copy = sqlite3.connect(target)
                try:
                    source.backup(copy)
                finally:
                    copy.close()
        except BaseException:
            target.unlink(missing_ok=True)
            raise
        return target

    @classmethod
    def restore(cls, backup: str | Path, destination: str | Path, *, clock: Clock | None = None) -> Sidecar:
        """Restore a backup to a new path. Never overwrites an existing sidecar.

        Holds, queues and cursors come back exactly as saved. Leases are
        released and their tokens bumped, so a worker that outlived the
        restore cannot commit. Follow with a poll: sources may have moved
        since the backup was taken.

        The copy says that it was restored, and protected reads pause until a
        reviewer has closed that. It appears at ``destination`` complete, with
        that row, or not at all.
        """
        from ncp.consistency.witness import RECOVERY, position, sidecar_scope

        target = Path(destination).expanduser().absolute()
        if os.path.lexists(target):
            raise StateError(f"{target} already exists")
        if os.path.lexists(f"{target}-journal"):
            # SQLite would roll the restored file back with what a crashed writer left there.
            raise StateError(f"{target}-journal is left over from another sidecar; move it away first")
        source_path = Path(backup).expanduser().absolute()
        saved = cls(source_path, clock=clock, read_only=True)
        with saved.read() as connection:
            if connection.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                raise StateError("backup failed its integrity check")
            if connection.execute("PRAGMA foreign_key_check").fetchone() is not None:
                raise StateError("backup failed its foreign key check")
        working = target.with_name(f".restore-{secrets.token_hex(16)}.tmp")
        try:
            copy = cls(saved.backup(working), clock=clock, create=False)
            with copy.exclusive() as connection:  # not a transaction(): the witness is not to follow a copy
                connection.execute(
                    "UPDATE jobs SET holder=NULL, lease_expires_at=NULL, lease_token=lease_token+1"
                )
                copy._append(connection, sidecar_scope("restore"), "recovery_pending", *RECOVERY, None, "pending",
                             "restored from a backup", None, position(connection)._asdict())
                connection.execute("COMMIT")
            try:
                os.link(working, target)
            except OSError as exc:
                if exc.errno not in _NO_LINKS:
                    raise
                raise StateError(f"cannot create {target}: a restore needs a file system with hard links") from exc
        except FileExistsError as exc:
            raise StateError(f"{target} already exists") from exc
        except OSError as exc:
            raise StateError(f"cannot create {target}: {exc.strerror}") from exc
        finally:
            working.unlink(missing_ok=True)
        _sync_directory(target.parent)
        return cls(target, clock=clock, create=False)


def version_of(connection: sqlite3.Connection) -> int:
    return int(connection.execute("PRAGMA user_version").fetchone()[0])


def hold_rows(connection: sqlite3.Connection, scope: Scope) -> list[str]:
    """What each hold in this scope covers, as it is stored. Equal lists mean the same holds."""
    rows = connection.execute(
        "SELECT covered_json FROM quarantines WHERE principal_scope=? AND pipeline_id=?"
        " AND state IN ('quarantined', 'retired')",
        scope.key,
    ).fetchall()
    return sorted(row["covered_json"] for row in rows)


def ids_of_holds(rows: Sequence[str]) -> set[str]:
    return {chunk_id for row in rows for chunk_id in json.loads(row)}


def _create_file(path: Path) -> None:
    if not path.parent.is_dir():
        raise StateError(f"directory {path.parent} does not exist")
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        os.close(os.open(path, flags, 0o600))
    except FileExistsError as exc:
        raise StateError(f"{path} already exists") from exc
    except OSError as exc:
        raise StateError(f"cannot create {path}: {exc.strerror}") from exc


def _sync_directory(path: Path) -> None:
    """Make a new name in ``path`` survive a power loss, where the system can do that."""
    try:
        descriptor = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    except OSError:
        pass
    finally:
        os.close(descriptor)


def _check_file(path: Path) -> None:
    """Refuse a sidecar that other users could read or swap out."""
    info = os.lstat(path)
    if not stat.S_ISREG(info.st_mode):
        raise StateError(f"{path} is not a regular file")
    if os.name == "posix":
        if info.st_uid != os.geteuid():
            raise StateError(f"{path} belongs to another user")
        if info.st_mode & 0o077:
            raise StateError(f"{path} is accessible to other users; run chmod 600 on it")


def _prepare_file(path: Path) -> None:
    if os.path.lexists(path):
        _check_file(path)
        return
    try:
        _create_file(path)
    except StateError:
        if not os.path.lexists(path):
            raise
        _check_file(path)  # another process created it first
