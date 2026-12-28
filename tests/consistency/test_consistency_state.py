"""Sidecar file safety, migrations, transactions, locking, audit and backup."""

from __future__ import annotations

import errno
import os
import sqlite3
import stat
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from ncp.consistency import Assumption, ContractStatus, ManualClock, Scope, Sidecar
from ncp.consistency.errors import StateBusy, StateError
from ncp.consistency.__main__ import _scopes
from ncp.consistency.schema import MIGRATIONS
from ncp.consistency.witness import RECOVERY, position, recovery_pending, sidecar_scope

SCOPE = Scope("team", "pipe", "alice")
V2 = (*MIGRATIONS, (2, ("CREATE TABLE extra (x TEXT)",)))


def _mode(path: Path) -> int:
    return stat.S_IMODE(os.lstat(path).st_mode)


def _listing(directory: Path) -> list[str]:
    return sorted(p.name for p in directory.iterdir())


def _audit(state: Sidecar, entity: str = "e1") -> None:
    with state.transaction() as connection:
        state.audit(connection, SCOPE, "noted", "thing", entity)


def _tables(path: Path) -> set[str]:
    connection = sqlite3.connect(path)
    try:
        return {r[0] for r in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    finally:
        connection.close()


def _raw(path: Path, *statements: str) -> None:
    connection = sqlite3.connect(path, isolation_level=None)
    try:
        for statement in statements:
            connection.execute(statement)
    finally:
        connection.close()


@contextmanager
def _locked(path: Path, mode: str = "IMMEDIATE") -> Iterator[sqlite3.Connection]:
    holder = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
    holder.execute(f"BEGIN {mode}")
    try:
        yield holder
    finally:
        if holder.in_transaction:
            holder.execute("ROLLBACK")
        holder.close()


# -- file safety ---------------------------------------------------------


def test_new_sidecar_is_created_owner_only_even_with_open_umask(tmp_path: Path) -> None:
    previous = os.umask(0)
    try:
        Sidecar(tmp_path / "s.db")
    finally:
        os.umask(previous)
    assert _mode(tmp_path / "s.db") == 0o600


@pytest.mark.parametrize("mode", [0o640, 0o604, 0o620, 0o666])
@pytest.mark.parametrize("read_only", [False, True])
def test_group_or_world_accessible_file_is_refused(
    tmp_path: Path, mode: int, read_only: bool
) -> None:
    path = tmp_path / "s.db"
    Sidecar(path)
    path.chmod(mode)
    with pytest.raises(StateError):
        Sidecar(path, read_only=read_only)
    assert _mode(path) == mode


@pytest.mark.parametrize("read_only", [False, True])
def test_symlinked_sidecar_is_refused(tmp_path: Path, read_only: bool) -> None:
    Sidecar(tmp_path / "real.db")
    (tmp_path / "link.db").symlink_to(tmp_path / "real.db")
    with pytest.raises(StateError):
        Sidecar(tmp_path / "link.db", read_only=read_only)


def test_dangling_symlink_is_refused_and_its_target_not_created(tmp_path: Path) -> None:
    (tmp_path / "link.db").symlink_to(tmp_path / "target.db")
    with pytest.raises(StateError):
        Sidecar(tmp_path / "link.db")
    assert not (tmp_path / "target.db").exists()


@pytest.mark.parametrize("read_only", [False, True])
def test_another_sqlite_database_is_refused_unchanged(tmp_path: Path, read_only: bool) -> None:
    path = tmp_path / "other.db"
    _raw(path, "CREATE TABLE theirs (x)", "INSERT INTO theirs VALUES (1)")
    path.chmod(0o600)
    before = path.read_bytes()
    with pytest.raises(StateError):
        Sidecar(path, read_only=read_only)
    assert path.read_bytes() == before


def test_non_sqlite_file_is_refused_unchanged(tmp_path: Path) -> None:
    path = tmp_path / "notes.txt"
    path.write_text("not a database\n" * 50)
    path.chmod(0o600)
    before = path.read_bytes()
    with pytest.raises(StateError):
        Sidecar(path)
    assert path.read_bytes() == before


@pytest.mark.parametrize("read_only", [False, True])
def test_newer_schema_is_refused(tmp_path: Path, read_only: bool) -> None:
    path = tmp_path / "s.db"
    Sidecar(path, migrations=V2)
    before = path.read_bytes()
    with pytest.raises(StateError):
        Sidecar(path, read_only=read_only)
    assert path.read_bytes() == before


def test_read_only_open_of_a_missing_file_creates_nothing(tmp_path: Path) -> None:
    with pytest.raises(StateError):
        Sidecar(tmp_path / "s.db", read_only=True)
    assert _listing(tmp_path) == []


def test_read_only_open_and_reads_change_no_byte_and_no_file(tmp_path: Path) -> None:
    path = tmp_path / "s.db"
    _audit(Sidecar(path))
    before, names = path.read_bytes(), _listing(tmp_path)
    state = Sidecar(path, read_only=True)
    assert state.schema_version() == MIGRATIONS[-1][0]
    assert len(state.timeline(SCOPE, "thing", "e1")) == 1
    assert state.held_ids(SCOPE) == set()
    with pytest.raises(StateError):
        with state.transaction():
            pass
    with pytest.raises(StateError):
        with state.read() as connection:
            connection.execute("DELETE FROM jobs")
    assert path.read_bytes() == before
    assert _listing(tmp_path) == names


# -- migrations ----------------------------------------------------------


def test_migration_to_v2_keeps_existing_data(tmp_path: Path) -> None:
    path = tmp_path / "s.db"
    _audit(Sidecar(path))
    state = Sidecar(path, migrations=V2)
    assert state.schema_version() == 2
    assert "extra" in _tables(path)
    assert [r["action"] for r in state.timeline(SCOPE, "thing", "e1")] == ["noted"]


def test_read_only_open_does_not_migrate(tmp_path: Path) -> None:
    path = tmp_path / "s.db"
    Sidecar(path)
    before = path.read_bytes()
    with pytest.raises(StateError):
        Sidecar(path, read_only=True, migrations=V2)
    assert path.read_bytes() == before


@pytest.mark.parametrize("read_only", [False, True])
def test_edited_applied_migration_is_refused(tmp_path: Path, read_only: bool) -> None:
    path = tmp_path / "s.db"
    Sidecar(path, migrations=V2)
    edited = (*MIGRATIONS, (2, ("CREATE TABLE extra (x TEXT, y TEXT)",)))
    with pytest.raises(StateError):
        Sidecar(path, migrations=edited, read_only=read_only)


def test_failing_migration_rolls_back_completely(tmp_path: Path) -> None:
    path = tmp_path / "s.db"
    _audit(Sidecar(path))
    before = _tables(path)
    broken = (
        *MIGRATIONS,
        (2, ("CREATE TABLE half_done (x)",)),
        (3, ("CREATE TABLE also_half (x)", "CREATE TABLE contracts (x)")),
    )
    with pytest.raises(StateError):
        Sidecar(path, migrations=broken)
    assert _tables(path) == before
    state = Sidecar(path)
    assert state.schema_version() == MIGRATIONS[-1][0]
    assert len(state.timeline(SCOPE, "thing", "e1")) == 1


# -- transactions and locks ----------------------------------------------


def test_foreign_keys_are_enforced(tmp_path: Path) -> None:
    state = Sidecar(tmp_path / "s.db")
    with pytest.raises(StateError):
        with state.transaction() as connection:
            connection.execute(
                "INSERT INTO holds VALUES ('team','pipe','h','no-such-contract','s','s','r','c',"
                "'open',0,NULL,NULL)"
            )
    with state.read() as connection:
        assert connection.execute("SELECT count(*) FROM holds").fetchone()[0] == 0


@pytest.mark.parametrize("error", [RuntimeError, KeyboardInterrupt])
def test_a_transaction_that_raises_commits_nothing(
    tmp_path: Path, error: type[BaseException]
) -> None:
    state = Sidecar(tmp_path / "s.db")
    with pytest.raises(error):
        with state.transaction() as connection:
            state.audit(connection, SCOPE, "noted", "thing", "e1")
            raise error()
    assert state.timeline(SCOPE, "thing", "e1") == []


def test_held_write_lock_ends_in_state_busy_after_bounded_attempts(tmp_path: Path) -> None:
    path = tmp_path / "s.db"
    state = Sidecar(path, lock_attempts=2, lock_wait_ms=10)
    outcome: list[BaseException] = []

    def write() -> None:
        try:
            _audit(state)
        except BaseException as exc:  # noqa: BLE001 - reported to the test thread
            outcome.append(exc)

    with _locked(path):
        worker = threading.Thread(target=write, daemon=True)
        worker.start()
        worker.join(5)
        assert not worker.is_alive(), "lock retry is not bounded"
    assert len(outcome) == 1 and isinstance(outcome[0], StateBusy)
    assert state.timeline(SCOPE, "thing", "e1") == []


@pytest.mark.parametrize("mode", ["IMMEDIATE", "EXCLUSIVE"])
def test_write_succeeds_when_the_lock_is_released_in_time(tmp_path: Path, mode: str) -> None:
    path = tmp_path / "s.db"
    state = Sidecar(path, lock_attempts=200, lock_wait_ms=10)
    with _locked(path, mode) as holder:
        release = threading.Timer(0.3, lambda: holder.execute("ROLLBACK"))
        release.start()
        try:
            _audit(state)
        finally:
            release.join()
    assert len(state.timeline(SCOPE, "thing", "e1")) == 1


def test_read_succeeds_when_an_exclusive_lock_is_released_in_time(tmp_path: Path) -> None:
    path = tmp_path / "s.db"
    state = Sidecar(path, lock_attempts=200, lock_wait_ms=10)
    _audit(state)
    with _locked(path, "EXCLUSIVE") as holder:
        release = threading.Timer(0.3, lambda: holder.execute("ROLLBACK"))
        release.start()
        try:
            rows = state.timeline(SCOPE, "thing", "e1")
        finally:
            release.join()
    assert len(rows) == 1


def test_exclusive_lock_that_stays_makes_a_read_state_busy(tmp_path: Path) -> None:
    path = tmp_path / "s.db"
    state = Sidecar(path, lock_attempts=2, lock_wait_ms=10)
    with _locked(path, "EXCLUSIVE"):
        with pytest.raises(StateBusy):
            state.timeline(SCOPE, "thing", "e1")


# -- audit ---------------------------------------------------------------


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE audit SET actor='mallory'",
        "DELETE FROM audit",
        "INSERT OR REPLACE INTO audit SELECT seq, principal_scope, pipeline_id, at, 'mallory',"
        " action, entity_kind, entity_id, from_state, to_state, reason, evidence_id, detail_json"
        " FROM audit",
    ],
    ids=["update", "delete", "replace"],
)
def test_audit_rows_cannot_be_rewritten(tmp_path: Path, statement: str) -> None:
    state = Sidecar(tmp_path / "s.db")
    _audit(state)
    before = state.timeline(SCOPE, "thing", "e1")
    try:
        with state.transaction() as connection:
            connection.execute(statement)
    except StateError:
        pass
    assert state.timeline(SCOPE, "thing", "e1") == before


# -- backup and restore --------------------------------------------------


def test_backup_and_restore_keep_contracts_and_holds(
    make_world: Callable[..., Any], tmp_path: Path
) -> None:
    world = make_world()
    world.write("cust", {"version": 42})
    alice = world.as_("alice")
    contract = alice.register(
        "migrate", [Assumption("schema", "cust")], world.clock.now() + 3600
    )
    world.write("cust", {"version": 43})
    assert alice.validate(contract.contract_id, 1).status is ContractStatus.STALE

    backup = world.state.backup(tmp_path / "backup.db")
    assert _mode(backup) == 0o600
    saved = backup.read_bytes()
    restored = Sidecar.restore(backup, tmp_path / "restored.db", clock=world.clock)
    assert backup.read_bytes() == saved
    assert _mode(restored.path) == 0o600

    # Even with the source back at its old content, the restored hold remains.
    world.write("cust", {"version": 42})
    world.state = restored
    again = world.as_("alice")
    revision = again.contracts.get(contract.contract_id, again.scope).revision
    result = again.validate(contract.contract_id, revision)
    assert result.status is ContractStatus.STALE
    assert [r.code for r in result.reasons] == ["active_hold"]
    assert len(world.rows("holds", "status='open'")) == 1


@pytest.mark.parametrize("operation", ["backup", "restore"])
def test_backup_and_restore_never_overwrite(tmp_path: Path, operation: str) -> None:
    state = Sidecar(tmp_path / "s.db")
    backup = state.backup(tmp_path / "backup.db")
    existing = tmp_path / "existing.db"
    existing.write_bytes(b"keep me")
    dangling = tmp_path / "dangling.db"
    dangling.symlink_to(tmp_path / "elsewhere.db")
    for target in (existing, dangling, state.path, backup):
        before = target.read_bytes() if target.exists() else None
        with pytest.raises(StateError):
            if operation == "backup":
                state.backup(target)
            else:
                Sidecar.restore(backup, target)
        assert (target.read_bytes() if target.exists() else None) == before
    assert not (tmp_path / "elsewhere.db").exists()


def _garbage(path: Path) -> None:
    path.write_bytes(b"\x00garbage" * 1000)


def _truncated(path: Path) -> None:
    path.write_bytes(path.read_bytes()[: path.stat().st_size // 2])


def _smashed_pages(path: Path) -> None:
    data = bytearray(path.read_bytes())
    data[4096:] = b"\xa5" * (len(data) - 4096)
    path.write_bytes(bytes(data))


def _orphan_hold(path: Path) -> None:
    _raw(
        path,
        "INSERT INTO holds VALUES ('team','pipe','h','nope','s','s','r','c','open',0,NULL,NULL)",
    )


@pytest.mark.parametrize("damage", [_garbage, _truncated, _smashed_pages, _orphan_hold])
def test_corrupt_backup_is_refused(tmp_path: Path, damage: Callable[[Path], None]) -> None:
    state = Sidecar(tmp_path / "s.db", clock=ManualClock(1000.0))
    _audit(state)
    backup = state.backup(tmp_path / "backup.db")
    damage(backup)
    with pytest.raises(StateError):
        Sidecar.restore(backup, tmp_path / "restored.db")
    assert not (tmp_path / "restored.db").exists()


def test_restore_of_a_missing_backup_creates_nothing(tmp_path: Path) -> None:
    with pytest.raises(StateError):
        Sidecar.restore(tmp_path / "none.db", tmp_path / "restored.db")
    assert _listing(tmp_path) == []


def test_a_restored_contract_is_unknown_until_the_recovery_is_closed(
    make_world: Callable[..., Any], tmp_path: Path
) -> None:
    world = make_world()
    world.write("cust", {"version": 42})
    alice = world.as_("alice")
    expiry = world.clock.now() + 3600
    contract = alice.register("migrate", [Assumption("schema", "cust")], expiry)
    assert alice.validate(contract.contract_id, 1).status is ContractStatus.VALID
    world.state = Sidecar.restore(world.state.backup(tmp_path / "b.db"), tmp_path / "r.db", clock=world.clock)
    again = world.as_("alice")
    before = world.rows("audit")
    for result in (again.validate(contract.contract_id, 1), again.renew(contract.contract_id, 1, expiry + 60)):
        assert result.status is ContractStatus.UNKNOWN
        assert [r.code for r in result.reasons] == ["recovery_pending"]
    assert world.rows("audit") == before and world.rows("contracts")[0]["expires_at"] == expiry
    # Other results stay as they are.
    assert [r.code for r in again.validate(contract.contract_id, 0).reasons] == ["contract_revision_superseded"]

    with world.state.transaction() as connection:
        world.state.audit(connection, sidecar_scope("rita"), "recovery_closed", *RECOVERY, to_state="closed")
    assert again.validate(contract.contract_id, 1).status is ContractStatus.VALID
    assert again.renew(contract.contract_id, 1, expiry + 60).status is ContractStatus.VALID


def test_restore_refuses_a_path_with_the_journal_of_another_sidecar(tmp_path: Path) -> None:
    """SQLite would roll the new file back with it."""
    backup = Sidecar(tmp_path / "s.db").backup(tmp_path / "b.db")
    (tmp_path / "r.db-journal").write_bytes(b"left over")
    before = _listing(tmp_path)
    with pytest.raises(StateError, match="left over"):
        Sidecar.restore(backup, tmp_path / "r.db")
    assert _listing(tmp_path) == before


@pytest.mark.parametrize("code", [errno.EPERM, errno.EOPNOTSUPP])
def test_restore_says_so_if_the_file_system_has_no_hard_links(tmp_path: Path, monkeypatch, code: int) -> None:
    backup = Sidecar(tmp_path / "s.db").backup(tmp_path / "b.db")
    before = _listing(tmp_path)

    def link(source: object, target: object) -> None:
        raise OSError(code, os.strerror(code))

    monkeypatch.setattr(os, "link", link)
    with pytest.raises(StateError, match="hard links"):
        Sidecar.restore(backup, tmp_path / "r.db")
    code = errno.ENOSPC  # any other failure keeps its own reason
    with pytest.raises(StateError, match=os.strerror(errno.ENOSPC)):
        Sidecar.restore(backup, tmp_path / "r.db")
    assert _listing(tmp_path) == before


def test_rows_about_the_file_are_not_listed_as_a_pipeline(tmp_path: Path) -> None:
    state = Sidecar(tmp_path / "s.db")
    restored = Sidecar.restore(state.backup(tmp_path / "b.db"), tmp_path / "r.db")
    with restored.read() as connection:
        assert recovery_pending(connection) is not None
    assert _scopes(restored, None, None) == []


# -- the write lock and explicit sequence numbers --------------------------


def test_exclusive_keeps_writers_out_and_changes_nothing(tmp_path: Path) -> None:
    path = tmp_path / "s.db"
    state = Sidecar(path)
    _audit(state)
    before = path.read_bytes()
    with state.exclusive() as connection:
        at = position(connection)
        state.audit(connection, SCOPE, "noted", "thing", "e2")
        with pytest.raises(StateBusy):
            _audit(Sidecar(path, create=False, lock_attempts=1, lock_wait_ms=10))
    assert path.read_bytes() == before
    with state.read() as connection:
        assert position(connection) == at
    with pytest.raises(StateError):
        with Sidecar(path, read_only=True).exclusive():
            pass


def test_an_audit_row_can_leave_a_gap_but_not_go_back(tmp_path: Path) -> None:
    state = Sidecar(tmp_path / "s.db")
    _audit(state)
    with state.transaction() as connection:
        state.audit(connection, SCOPE, "noted", "thing", "e1", seq=9)
    _audit(state)
    with state.read() as connection:
        assert [r["seq"] for r in connection.execute("SELECT seq FROM audit ORDER BY seq")] == [1, 9, 10]
    for seq in (5, 10):
        with pytest.raises(StateError):
            with state.transaction() as connection:
                state.audit(connection, SCOPE, "noted", "thing", "e1", seq=seq)
