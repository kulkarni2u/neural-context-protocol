"""Phase 4.5: a sidecar that fell behind is refused, also by a process that never saw the newer one.

``_enrol`` stands in for the reviewer's command. Whatever has to happen in a
process of its own goes through ``child``, which this file runs with ``python -c``.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from typing import Any

import anyio
import anyio.to_thread
import pytest

from ncp.consistency import (
    Assumption, FileWitness, Scope, Sidecar, Standing, StaticDirectory, StoreWitness,
)
from ncp.consistency.contracts import ContractRegistry
from ncp.consistency.errors import StateBusy, StateError
from ncp.consistency.sources import AsyncStoreBridge
from ncp.consistency.witness import (
    _MARKS, ENROLMENT, RECOVERY, Enrolment, Position, Record, position, read_enrolment, read_marks, read_record, recovery_pending, sidecar_scope,
    standing,
)
from ncp.integration import Visibility, VisibilityUnavailable
from ncp.integration.binding import expected_binding
from ncp.integration.checks import still_supported, strictly_supported
from ncp.integration.reads import ShownParts
from ncp.integration.visibility import MAX_REFUSALS, MAX_ROUNDS
from ncp.principals import Principal

from test_checks import Counting, _emission, _seed
from test_reads import _read
from test_visibility import _bind, _call, _visibility

SCOPE = Scope("team", "pipe", "alice")
TASK = "plan"


# -- helpers ----------------------------------------------------------------


def _enrol(state: Sidecar, witness: Any, project: str, sidecar_id: str = "sc_1") -> None:
    def reserve(before: Position, after: Position) -> tuple[str, str | None, str]:
        return project, witness.read(project), Record(sidecar_id, after, before).to_json()

    state.witness = witness
    with state.transaction(reserve=reserve) as connection:
        state.audit(connection, sidecar_scope("rita"), "witness_enrolled", *ENROLMENT, to_state="enrolled",
                    sidecar_id=sidecar_id, project=project, location=witness.location)


def _note(state: Sidecar, rows: int = 1, entity: str = "e") -> None:
    with state.transaction() as connection:
        for _ in range(rows):
            state.audit(connection, SCOPE, "noted", "thing", entity)


def _project(d: Any) -> str:
    return expected_binding(d.store, d.project)["project"]


def _witness(d: Any) -> StoreWitness:
    return StoreWitness(AsyncStoreBridge(d.store) if d.is_async else d.store)


async def _thread(function: Any, *args: Any) -> Any:
    """Where an async-native store can be called through its bridge."""
    return await anyio.to_thread.run_sync(partial(function, *args))


def _standing(state: Sidecar, witness: Any, project: str) -> Standing:
    record = read_record(witness, project)[1]
    with state.read() as connection:
        return standing(read_enrolment(connection), position(connection), record, witness)


def _at(state: Sidecar) -> Position:
    with state.read() as connection:
        return position(connection)


def _refusals(witness: Any, project: str) -> list[dict[str, Any]]:
    raw = witness.read(f"refused:{project}")
    return [] if raw is None else json.loads(raw)


class Watched:
    """A witness that calls ``hook("before" | "after", n)`` around its n-th change."""

    def __init__(self, inner: Any, hook: Any) -> None:
        self.inner, self.hook, self.changes = inner, hook, 0
        self.location, self.required = inner.location, inner.required

    def read(self, project: str) -> str | None:
        return self.inner.read(project)

    def advance(self, project: str, old: str | None, new: str | None) -> bool:
        self.changes += 1
        number = self.changes
        self.hook("before", number)
        done = self.inner.advance(project, old, new)
        self.hook("after", number)
        return done


# -- another process ----------------------------------------------------------


def _spec(d: Any, kind: str, **extra: Any) -> dict[str, Any]:
    found = {"kind": kind, "sidecar": str(d.state.path), "project": str(d.project), "file": None, **extra}
    if kind == "sqlite":
        return {**found, "store": str(d.store.path)}
    return {**found, "store": d.store.dsn, "schema": d.store.schema}


def _start(spec: dict[str, Any], action: str) -> subprocess.Popen[str]:
    code = "import sys, test_witness; test_witness.child(sys.argv[1], sys.argv[2])"
    return subprocess.Popen(
        [sys.executable, "-c", code, action, json.dumps(spec)], text=True, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, env={**os.environ, "PYTHONPATH": str(Path(__file__).parent)})


def _finish(process: subprocess.Popen[str]) -> dict[str, Any]:
    out, err = process.communicate(timeout=120)
    assert process.returncode in (0, -signal.SIGKILL), err
    return {"killed": True} if process.returncode else json.loads(out.splitlines()[-1])


async def _child(d: Any, kind: str, action: str, **extra: Any) -> dict[str, Any]:
    return await _thread(lambda: _finish(_start(_spec(d, kind, **extra), action)))


def child(action: str, text: str) -> None:
    spec = json.loads(text)
    run = partial({"read": _child_read, "write": _child_write, "restore": _child_restore,
                   "keep_reading": _child_keep_reading}[action], spec)
    if spec["kind"] == "sqlite":
        from ncp.stores.sqlite import SQLiteStore

        print(json.dumps(run(SQLiteStore(spec["store"]))))
        return
    from ncp.config import load_config
    from ncp.stores.pgvector import PgvectorStore
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    options: dict[str, Any] = {
        "schema": spec["schema"], "table_prefix": "t_", "redis_url": os.environ["NCP_REDIS_URL"],
        "redis_stream": f"ncp:int:{spec['schema']}", "config": load_config(cwd=spec["project"]),
    }
    if spec["kind"] == "pgvector-sync":
        print(json.dumps(run(PgvectorStore(spec["store"], **options))))
        return

    async def main() -> None:
        store = AsyncPgvectorStore(spec["store"], **options)
        await store.open()
        try:
            print(json.dumps(await anyio.to_thread.run_sync(run, AsyncStoreBridge(store))))
        finally:
            await store.close()

    anyio.run(main)


def _child_visibility(spec: dict[str, Any], store: Any) -> Visibility:
    directory = StaticDirectory()
    directory.grant("team", Principal("alice", "alice", frozenset({"pipe"}), frozenset()))
    bare = store._store if isinstance(store, AsyncStoreBridge) else store
    visibility = Visibility(spec["sidecar"], store=bare, project=spec["project"], directory=directory,
                            witness=FileWitness(spec["file"]) if spec["file"] else None)
    if bare is not store:
        visibility.sources.store = store
    return visibility


def _child_read(spec: dict[str, Any], store: Any) -> dict[str, Any]:
    visibility = _child_visibility(spec, store)
    found: dict[str, Any] = {}
    for name, ask in (("claim", lambda: "claim" in visibility.resolve(SCOPE, ["claim"]).records),
                      (TASK, lambda: visibility.validate(SCOPE, TASK).status.value)):
        try:
            found[name] = ask()
        except VisibilityUnavailable as exc:
            found[name] = "refused"
            found["cause"] = str(exc.__cause__)
    return found


def _child_keep_reading(spec: dict[str, Any], store: Any) -> dict[str, Any]:
    visibility = _child_visibility(spec, store)
    stop, answers = time.monotonic() + spec["seconds"], 0
    refused: list[str] = []
    while time.monotonic() < stop:
        try:
            assert "claim" in visibility.resolve(SCOPE, ["claim"]).records
            assert visibility.validate(SCOPE, TASK).status.value == "VALID"
            answers += 1
        except VisibilityUnavailable as exc:
            refused.append(str(exc.__cause__))
    return {"answers": answers, "refused": refused}


def _child_write(spec: dict[str, Any], store: Any) -> dict[str, Any]:
    def hook(when: str, number: int) -> None:
        if [when, number] == spec.get("kill"):
            os.kill(os.getpid(), signal.SIGKILL)

    failures: list[str] = []
    written: list[str] = []

    def work(name: str) -> None:
        inner = FileWitness(spec["file"]) if spec["file"] else StoreWitness(store)
        state = Sidecar(spec["sidecar"], create=False, witness=Watched(inner, hook))
        stop = time.monotonic() + spec.get("seconds", 0)
        while written.count(name) < spec["times"] or time.monotonic() < stop:
            try:
                _note(state, 3, name)
            except StateError as exc:
                failures.append(str(exc))
            written.append(name)

    if spec["threads"] == 1:
        work(f"{os.getpid()}")
    else:
        threads = [threading.Thread(target=work, args=(f"{os.getpid()}-{n}",)) for n in range(spec["threads"])]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    return {"failures": failures}


def _child_restore(spec: dict[str, Any], store: Any) -> dict[str, Any]:
    """Killed at the step the parent names, which is patched here and not in the code under test."""
    where, when = spec["step"]
    target = os if where == "link" else Sidecar
    real = getattr(target, where)

    def killed(*args: Any, **kwargs: Any) -> Any:
        if when == "after":
            real(*args, **kwargs)
        os.kill(os.getpid(), signal.SIGKILL)

    setattr(target, where, killed)
    Sidecar.restore(spec["backup"], spec["target"])
    return {}


# -- the comparison -------------------------------------------------------------


A, B, C = Position(1, "a"), Position(2, "b"), Position(3, "c")


@pytest.mark.parametrize("at, intended, confirmed, expected", [
    (A, B, B, "older_copy"), (A, C, B, "older_copy"), (A, B, A, "unresolved"), (B, C, A, "unresolved"),
    (B, B, B, "confirmed"), (B, B, A, "unconfirmed"), (Position(2, "x"), B, B, "forked"),
    (Position(2, "x"), B, A, "forked"), (C, B, B, "ahead"),
])
def test_every_position_has_one_standing(at, intended, confirmed, expected) -> None:
    witness = StoreWitness(None)
    enrolment = Enrolment("sc_1", "p", "store")
    record = Record("sc_1", intended, confirmed)
    assert standing(enrolment, at, record, witness).value == expected
    assert standing(enrolment, at, None, witness) is Standing.WITNESS_MISSING
    assert standing(None, at, record, witness) is Standing.ENROLMENT_MISSING
    assert standing(None, at, None, witness) is Standing.LEGACY
    for other in (Enrolment("sc_2", "p", "store"), Enrolment("sc_1", "p", "elsewhere")):
        assert standing(other, at, record, witness) is Standing.WRONG_IDENTITY


def test_a_witness_that_is_required_may_not_be_empty(tmp_path) -> None:
    witness = FileWitness(tmp_path / "w.db").create()
    assert standing(None, A, None, witness) is Standing.WITNESS_MISSING


@pytest.mark.parametrize("text", [
    "", "null", "[]", "{}", '{"confirmed":[1,"a"],"intended":[1,"a"]}',
    '{"confirmed":[2,"b"],"intended":[1,"a"],"sidecar_id":"s"}',
    '{"confirmed":[1,"a"],"intended":[true,"a"],"sidecar_id":"s"}',
    '{"confirmed":[1,"a"],"intended":["2","a"],"sidecar_id":"s"}',
    '{"confirmed":[1,"a"],"intended":[1,"a"],"sidecar_id":""}',
    '{"confirmed":[1,"a"],"extra":1,"intended":[1,"a"],"sidecar_id":"s"}',
    '{"confirmed": [1,"a"],"intended":[1,"a"],"sidecar_id":"s"}',
])
def test_a_damaged_record_is_an_error_not_a_guess(text) -> None:
    with pytest.raises(StateError):
        Record.from_json(text)
    record = Record("s", B, A)
    assert Record.from_json(record.to_json()) == record


def test_a_witness_file_is_private_and_only_made_on_request(tmp_path) -> None:
    witness = FileWitness(tmp_path / "w.db")
    for use in (lambda: witness.read("p"), lambda: witness.advance("p", None, "x")):
        with pytest.raises(StateError):
            use()
    assert list(tmp_path.iterdir()) == []
    witness.create()
    assert witness.path.stat().st_mode & 0o777 == 0o600
    with pytest.raises(StateError, match="already exists"):
        witness.create()
    assert witness.advance("p", None, "1") and not witness.advance("p", None, "2")
    assert not witness.advance("p", "0", "2") and witness.advance("p", "1", "2") and witness.read("p") == "2"
    witness.path.chmod(0o644)
    with pytest.raises(StateError):
        witness.read("p")


def test_a_failing_store_surfaces_with_its_cause() -> None:
    class Broken:
        def get_sidecar_witness(self, project: str) -> str:
            raise RuntimeError("gone")

    with pytest.raises(StateError) as caught:
        StoreWitness(Broken()).read("p")
    assert isinstance(caught.value.__cause__, RuntimeError)


def test_one_statement_says_what_the_three_say(tmp_path) -> None:
    """At every length of the audit, and by its indexes: it is part of every read."""
    state = Sidecar(tmp_path / "s.db")
    witness = FileWitness(tmp_path / "w.db").create()

    def told(action: str) -> None:
        with state.transaction() as connection:
            state.audit(connection, sidecar_scope("rita"), action, *RECOVERY, reason="why", at_length=1.5)

    def looks_alike() -> None:
        with state.transaction() as connection:
            state.audit(connection, SCOPE, "witness_enrolled", *ENROLMENT, sidecar_id="theirs")
            state.audit(connection, SCOPE, "recovery_pending", *RECOVERY)
            state.audit(connection, sidecar_scope("rita"), "noted", *RECOVERY)

    steps = [looks_alike, partial(_note, state), partial(_enrol, state, witness, "p"), partial(_note, state),
             lambda: told("recovery_pending"), partial(_note, state), lambda: told("recovery_closed"),
             partial(_enrol, state, witness, "p", "sc_2"), partial(_note, state)]
    with state.read() as connection:
        assert read_marks(connection).at == position(connection) == Position(0, "")
    seen = []
    for step in steps:
        step()
        with state.read() as connection:
            marks = read_marks(connection)
            assert marks.at == position(connection) and marks.enrolment == read_enrolment(connection)
            pending = recovery_pending(connection) is not None
            if pending:
                with pytest.raises(StateError, match="not been reviewed"):
                    marks.require_reviewed()
            else:
                marks.require_reviewed()
            seen.append((marks.at.seq, marks.enrolment and marks.enrolment.sidecar_id, pending))
    assert seen == [(3, None, False), (4, None, False), (5, "sc_1", False), (6, "sc_1", False), (7, "sc_1", True),
                    (8, "sc_1", True), (9, "sc_1", False), (10, "sc_2", False), (11, "sc_2", False)]
    with state.read() as connection:
        statement, values = _MARKS
        plan = [row["detail"] for row in connection.execute(f"EXPLAIN QUERY PLAN {statement}", values)]
    assert sum("idx_audit_entity" in step for step in plan) == 2 and not any("TEMP B-TREE" in step for step in plan)
    assert not any(step.startswith("SCAN") for step in plan)


def test_a_damaged_enrolment_is_refused_by_reads_and_writes(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            with d.state.exclusive() as connection:
                d.state.audit(connection, sidecar_scope("rita"), "witness_enrolled", *ENROLMENT, sidecar_id="")
                connection.execute("COMMIT")
            with pytest.raises(StateError, match="enrolment is damaged"):
                _note(d.state)
            with pytest.raises(VisibilityUnavailable) as caught:
                _visibility(d).resolve(d.scope(), [])
            assert "enrolment is damaged" in str(caught.value.__cause__)

    anyio.run(main)


# -- an older copy (B and E of the design) -----------------------------------------


async def _fall_behind(d: Any, *, enrolled: bool) -> Path:
    """A backup, and after it a hold on ``claim`` and a change of ``basis`` that was undone again."""
    _bind(d)
    await d.write("claim", "partitions are 250")
    await d.write("basis", "lag is 7")
    await d.do("alice", "register", TASK, [Assumption("lag", "basis")], d.clock.now() + 3600)
    if enrolled:
        await _thread(_enrol, d.state, _witness(d), _project(d))
    backup = d.state.backup(d.project / "backup.db")
    await d.quarantine("claim")
    await d.write("basis", "lag is 9")
    guard = _visibility(d).guard(d.scope())
    assert (await _call(d, guard.validate, TASK)).status.value == "STALE"
    await d.write("basis", "lag is 7")
    return backup


@pytest.mark.parametrize("enrolled", [False, True], ids=["legacy", "enrolled"])
def test_a_managed_restore_pauses_reads_in_a_new_process(deployment, kind, enrolled) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            backup = await _fall_behind(d, enrolled=enrolled)
            os.replace(Sidecar.restore(backup, d.project / "restored.db").path, d.state.path)
            assert await _child(d, kind, "read") == {
                "claim": "refused", TASK: "refused", "cause": "the sidecar was restored and has not been reviewed"}

    anyio.run(main)


def test_an_older_copy_put_in_place_by_hand_is_refused_by_a_new_process(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            backup = await _fall_behind(d, enrolled=True)
            assert await _child(d, kind, "read") == {"claim": False, TASK: "STALE"}
            os.replace(backup, d.state.path)
            found = await _child(d, kind, "read")
            assert (found["claim"], found[TASK]) == ("refused", "refused")
            assert found["cause"].endswith("older_copy")

    anyio.run(main)


def test_control_an_older_copy_of_a_legacy_sidecar_is_still_not_noticed(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            backup = await _fall_behind(d, enrolled=False)
            assert await _child(d, "sqlite", "read") == {"claim": False, TASK: "STALE"}
            os.replace(backup, d.state.path)
            assert await _child(d, "sqlite", "read") == {"claim": True, TASK: "VALID"}

    anyio.run(main)


# -- a process that is killed ------------------------------------------------------


@pytest.mark.parametrize("kill, expected", [
    (["after", 1], Standing.UNRESOLVED), (["before", 2], Standing.UNCONFIRMED), (["after", 2], Standing.CONFIRMED),
], ids=["reserved", "committed", "confirmed"])
def test_a_writer_killed_after_each_step_leaves_one_row_of_the_table(deployment, kind, kill, expected) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("claim", "partitions are 250")
            witness, project = _witness(d), _project(d)
            await _thread(_enrol, d.state, witness, project)
            before = _at(d.state)
            assert await _child(d, kind, "write", kill=kill, threads=1, times=1) == {"killed": True}

            assert _at(d.state).seq == before.seq + (0 if expected is Standing.UNRESOLVED else 3)
            assert await _thread(_standing, d.state, witness, project) is expected
            for _ in range(2):  # a new process each time, and the first one settles nothing
                found = await _child(d, kind, "read")
                assert found["claim"] == (True if expected.ok else "refused")
                assert await _thread(_standing, d.state, witness, project) is expected

            again = await _child(d, kind, "write", threads=1, times=1)
            if expected.ok:
                assert again == {"failures": []}
                assert await _thread(_standing, d.state, witness, project) is Standing.CONFIRMED
            else:
                assert "unresolved" in again["failures"][0] and _at(d.state) == before

    anyio.run(main)


# -- writers that race ----------------------------------------------------------------


@pytest.mark.parametrize("where", ["store", "file"])
def test_racing_writers_own_each_sequence_once(deployment, tmp_path, where) -> None:
    async def main() -> None:
        async with deployment() as d:
            file = FileWitness(tmp_path / "w.db").create() if where == "file" else None
            witness = file or _witness(d)
            _enrol(d.state, witness, _project(d))
            first = _at(d.state).seq
            spec = _spec(d, "sqlite", threads=2, times=12, file=str(file.path) if file else None)
            writers = [_start(spec, "write") for _ in range(2)]
            assert [_finish(w) for w in writers] == [{"failures": []}] * 2
            with d.state.read() as connection:
                rows = connection.execute("SELECT seq, entity_id FROM audit WHERE seq>? ORDER BY seq", (first,)).fetchall()
            assert [r["seq"] for r in rows] == list(range(first + 1, first + 1 + 2 * 2 * 12 * 3))
            assert len({r["entity_id"] for r in rows}) == 4
            assert all(len({r["entity_id"] for r in rows[i:i + 3]}) == 1 for i in range(0, len(rows), 3))
            assert _standing(d.state, witness, _project(d)) is Standing.CONFIRMED

    anyio.run(main)


def test_of_two_files_with_one_identity_only_one_can_be_written(tmp_path) -> None:
    witness = FileWitness(tmp_path / "w.db").create()
    _enrol(Sidecar(tmp_path / "one.db"), witness, "p")
    Sidecar(tmp_path / "one.db").backup(tmp_path / "two.db")
    together = threading.Barrier(2)

    def hook(when: str, number: int) -> None:
        if (when, number) == ("before", 1):
            together.wait(10)  # both have read the same record

    outcomes: dict[str, str] = {}

    def write(name: str) -> None:
        try:
            _note(Sidecar(tmp_path / name, witness=Watched(witness, hook)), entity=name)
            outcomes[name] = "written"
        except StateError:
            outcomes[name] = "refused"

    threads = [threading.Thread(target=write, args=(name,)) for name in ("one.db", "two.db")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    assert sorted(outcomes.values()) == ["refused", "written"]
    for name, outcome in outcomes.items():
        state = Sidecar(tmp_path / name)
        assert len(state.timeline(SCOPE, "thing", name)) == (outcome == "written")
        assert _standing(state, witness, "p").ok is (outcome == "written")


def test_a_confirmation_between_reading_and_reserving_does_not_refuse_the_write(tmp_path) -> None:
    witness = FileWitness(tmp_path / "w.db").create()
    state = Sidecar(tmp_path / "s.db")
    _enrol(state, witness, "p")
    before = _at(state)
    raw, record = read_record(witness, "p")
    assert witness.advance("p", raw, Record("sc_1", before, A).to_json())  # as after a crash

    def confirm(when: str, number: int) -> None:
        if (when, number) == ("before", 1):
            assert witness.advance("p", Record("sc_1", before, A).to_json(), record.to_json())

    state.witness = Watched(witness, confirm)
    _note(state)
    assert _standing(state, witness, "p") is Standing.CONFIRMED


# -- what is refused, and what a refusal leaves behind -----------------------------------


def _older(d: Any, witness: Any, project: str) -> None:
    backup = d.state.backup(d.project / "older.db")
    _note(d.state)
    os.replace(backup, d.state.path)


def _unresolved(d: Any, witness: Any, project: str) -> None:
    raw, record = read_record(witness, project)
    at = Position(record.intended.seq + 1, "x")
    assert witness.advance(project, raw, Record("sc_1", at, record.confirmed).to_json())


def _ahead(d: Any, witness: Any, project: str) -> None:
    raw = witness.read(project)
    _note(d.state)
    assert witness.advance(project, witness.read(project), raw)


def _forked(d: Any, witness: Any, project: str) -> None:
    other = Sidecar(d.state.backup(d.project / "other.db"))
    _note(d.state, entity="mine")
    with other.exclusive() as connection:  # a writer that knows no witness
        other.audit(connection, SCOPE, "noted", "thing", "theirs")
        connection.execute("COMMIT")
    os.replace(other.path, d.state.path)


def _of_another(d: Any, witness: Any, project: str) -> None:
    raw, record = read_record(witness, project)
    assert witness.advance(project, raw, Record("sc_2", record.intended, record.confirmed).to_json())


def _lost(d: Any, witness: Any, project: str) -> None:
    if hasattr(d.store, "dsn"):
        import psycopg

        with psycopg.connect(d.store.dsn, autocommit=True) as connection:
            connection.execute(f"DELETE FROM {d.store.schema}.t_sidecar_witness")
        return
    with sqlite3.connect(d.store.path) as connection:
        connection.execute("DELETE FROM sidecar_witness")
    connection.close()


def _before_enrolment(d: Any, witness: Any, project: str) -> None:
    os.replace(d.project / "legacy.db", d.state.path)


@pytest.mark.parametrize("breaks, expected", [
    (_older, "older_copy"), (_unresolved, "unresolved"), (_ahead, "ahead"), (_forked, "forked"),
    (_of_another, "wrong_identity"), (_lost, "witness_missing"), (_before_enrolment, "enrolment_missing"),
], ids=lambda value: value if isinstance(value, str) else "")
def test_a_refusal_is_noted_once_and_changes_nothing_else(deployment, kind, breaks, expected, caplog) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("claim", "partitions are 250")
            witness, project = _witness(d), _project(d)
            d.state.backup(d.project / "legacy.db")
            await _thread(_enrol, d.state, witness, project)
            assert "claim" in (await _call(d, _visibility(d).resolve, d.scope(), ["claim"])).records
            await _thread(breaks, d, witness, project)
            kept, content = await _thread(witness.read, project), d.state.path.read_bytes()
            names = sorted(p.name for p in d.project.iterdir() if "ncp.db" not in p.name)

            found = await _child(d, kind, "read")
            assert found["claim"] == "refused" and found["cause"].endswith(expected)
            with caplog.at_level(logging.WARNING, logger="ncp.integration.visibility"):
                for _ in range(2):
                    with pytest.raises(VisibilityUnavailable):
                        await _call(d, _visibility(d).resolve, d.scope(), ["claim"])
            assert expected in caplog.text and project not in caplog.text and str(d.project) not in caplog.text

            assert await _thread(witness.read, project) == kept and d.state.path.read_bytes() == content
            assert sorted(p.name for p in d.project.iterdir() if "ncp.db" not in p.name) == names
            (refusal,) = await _thread(_refusals, witness, project)
            assert refusal["standing"] == expected and refusal["seq"] == _at(d.state).seq
            assert set(refusal) == {"at", "standing", "seq", "intended", "confirmed"}

    anyio.run(main)


def test_a_lost_witness_file_is_refused_and_not_made_again(deployment, tmp_path) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            await d.write("claim", "partitions are 250")
            witness = FileWitness(tmp_path / "w.db").create()
            _enrol(d.state, witness, _project(d))
            visibility = _visibility(d, witness=witness)
            assert "claim" in visibility.resolve(d.scope(), ["claim"]).records
            witness.path.unlink()
            with pytest.raises(VisibilityUnavailable):
                visibility.resolve(d.scope(), ["claim"])
            with pytest.raises(StateError):
                _note(d.state)
            assert not witness.path.exists()
            witness.create()  # an empty one in its place is no better
            with pytest.raises(VisibilityUnavailable):
                visibility.resolve(d.scope(), ["claim"])
            # Nor is the store, which this sidecar was not enrolled with.
            with pytest.raises(VisibilityUnavailable):
                _visibility(d).resolve(d.scope(), ["claim"])

    anyio.run(main)


def test_the_list_of_refusals_is_bounded_and_a_damaged_one_hides_no_refusal(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            witness, project = _witness(d), _project(d)
            _enrol(d.state, witness, project)
            _unresolved(d, witness, project)
            key = f"refused:{project}"
            many = json.dumps([{"at": 0, "standing": "ahead", "seq": n, "intended": 0, "confirmed": 0}
                               for n in range(MAX_REFUSALS)])
            assert witness.advance(key, None, many)
            with pytest.raises(VisibilityUnavailable):
                _visibility(d).resolve(d.scope(), [])
            noted = _refusals(witness, project)
            assert len(noted) == MAX_REFUSALS and noted[0]["seq"] == 1 and noted[-1]["standing"] == "unresolved"
            assert witness.advance(key, witness.read(key), "not a list")
            with pytest.raises(VisibilityUnavailable) as caught:
                _visibility(d).resolve(d.scope(), [])
            assert isinstance(caught.value.__cause__, StateError)
            assert witness.read(key) == "not a list"

    anyio.run(main)


def test_an_enrolled_sidecar_cannot_be_written_without_its_witness(tmp_path) -> None:
    state = Sidecar(tmp_path / "s.db")
    _enrol(state, FileWitness(tmp_path / "w.db").create(), "p")
    before = _at(state)
    with pytest.raises(StateError, match="together with its store"):
        _note(Sidecar(state.path))
    assert _at(state) == before
    with Sidecar(state.path).transaction() as connection:  # what leaves no audit row needs none
        connection.execute("DELETE FROM receipts")


# -- reading while others write --------------------------------------------------------------


def test_a_reader_between_reservation_and_commit_waits_and_is_not_refused(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            await d.write("claim", "partitions are 250")
            witness, project = _witness(d), _project(d)
            _enrol(d.state, witness, project)
            reserved = threading.Event()

            def slowly(when: str, number: int) -> None:
                if (when, number) == ("after", 1):
                    reserved.set()
                    time.sleep(0.4)

            d.state.witness = Watched(witness, slowly)
            writer = threading.Thread(target=_note, args=(d.state,))
            writer.start()
            assert reserved.wait(10)
            assert _standing(d.state, witness, project) is Standing.UNRESOLVED
            assert "claim" in _visibility(d).resolve(d.scope(), ["claim"]).records
            writer.join()
            assert _refusals(witness, project) == []

    anyio.run(main)


def test_readers_under_constant_writers_are_never_refused(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            witness, project = _witness(d), _project(d)
            _enrol(d.state, witness, project)
            emission = _emission(d)
            store, shown, basis = emission._store, emission._shown, emission._basis
            stop = time.monotonic() + 4
            counts = {"write": 0, "resolve": 0, "stream": 0}
            failures: list[BaseException] = []

            def repeat(name: str, action: Any) -> None:
                try:
                    while time.monotonic() < stop:
                        assert action() is not False
                        counts[name] += 1
                except BaseException as exc:  # noqa: BLE001 - reported to the test thread
                    failures.append(exc)

            state = Sidecar(d.state.path, clock=d.clock, witness=witness)
            visibility = _visibility(d)
            threads = [threading.Thread(target=repeat, args=args) for args in (
                *[("write", lambda: _note(state, 2))] * 2,
                *[("resolve", lambda: "topic" in visibility.resolve(d.scope(), ["topic"]).records)] * 2,
                *[("stream", lambda: still_supported(store, shown, basis, task_id="size"))] * 2)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            assert failures == [] and min(counts.values()) > 5, counts
            assert _refusals(witness, project) == []
            assert _standing(d.state, witness, project) is Standing.CONFIRMED

    anyio.run(main)


def test_a_reader_among_writing_processes_is_never_refused(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("claim", "partitions are 250")
            await d.write("basis", "lag is 7")
            await d.do("alice", "register", TASK, [Assumption("lag", "basis")], d.clock.now() + 1e9)
            witness, project = _witness(d), _project(d)
            await _thread(_enrol, d.state, witness, project)
            first = _at(d.state).seq

            def together() -> list[dict[str, Any]]:
                writer = _spec(d, kind, threads=1, times=1, seconds=3)
                running = [_start(writer, "write"), _start(writer, "write"),
                           _start(_spec(d, kind, seconds=3), "keep_reading")]
                return [_finish(process) for process in running]

            *writers, reader = await _thread(together)
            assert writers == [{"failures": []}] * 2
            assert reader["refused"] == [] and reader["answers"] > 5
            assert _at(d.state).seq > first + 30
            assert await _thread(_refusals, witness, project) == []
            assert await _thread(_standing, d.state, witness, project) is Standing.CONFIRMED

    anyio.run(main)


def _watched_reads(monkeypatch: Any) -> list[int]:
    """Not empty while a sidecar read is open."""
    held: list[int] = []
    real = Sidecar.read

    @contextmanager
    def read(self: Sidecar) -> Any:
        with real(self) as connection:
            held.append(1)
            try:
                yield connection
            finally:
                held.pop()

    monkeypatch.setattr(Sidecar, "read", read)
    return held


@pytest.mark.parametrize("breaks, asked", [(_unresolved, 0), (_ahead, 1)])
def test_a_reservation_is_not_waited_for_while_holding_back_its_writer(deployment, monkeypatch, breaks, asked) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            witness, project = _witness(d), _project(d)
            _enrol(d.state, witness, project)
            breaks(d, witness, project)
            held = _watched_reads(monkeypatch)
            meanwhile: list[int] = []

            class Asked(Watched):
                def read(self, key: str) -> str | None:
                    meanwhile.extend(held)
                    return super().read(key)

            with pytest.raises(VisibilityUnavailable):
                _visibility(d, witness=Asked(witness, lambda *step: None)).resolve(d.scope(), [])
            assert len(meanwhile) == asked

    anyio.run(main)


def _after_settling(monkeypatch: Any, then: Any) -> list[int]:
    """Run ``then`` when the sidecar was found in order under the lock, before it is opened again."""
    real, rounds = Visibility._settle, []

    def settle(self: Visibility, scope: Scope) -> Position:
        at = real(self, scope)
        rounds.append(1)
        then(len(rounds))
        return at

    monkeypatch.setattr(Visibility, "_settle", settle)
    return rounds


def _reserved_only(d: Any, witness: Any, project: str) -> Any:
    """What a reader finds that looks while somebody writes. Returns what finishes that write."""
    kept = witness.read(project)
    _unresolved(d, witness, project)
    told = witness.read(project)
    return lambda: witness.advance(project, told, kept)


def test_another_file_after_settling_is_compared_too(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            witness, project = _witness(d), _project(d)
            _enrol(d.state, witness, project)
            finish = _reserved_only(d, witness, project)
            exclusive = Sidecar.exclusive

            @contextmanager
            def after_the_writer(self: Sidecar) -> Any:
                finish()
                with exclusive(self) as connection:
                    yield connection

            monkeypatch.setattr(Sidecar, "exclusive", after_the_writer)
            visibility = _visibility(d)
            with visibility.reading(d.scope()):
                pass  # the control: settled, and the same file
            monkeypatch.undo()

            finish = _reserved_only(d, witness, project)
            monkeypatch.setattr(Sidecar, "exclusive", after_the_writer)
            # As long as the right one, so the highest number does not give it away.
            rounds = _after_settling(monkeypatch, lambda number: _forked(d, witness, project))
            with pytest.raises(VisibilityUnavailable) as caught:
                with visibility.reading(d.scope()):
                    pass
            assert str(caught.value.__cause__).endswith("forked") and rounds == [1]

    anyio.run(main)


@pytest.mark.parametrize("times", [2, None])
def test_a_sidecar_that_moves_on_after_each_settling_is_asked_a_bounded_number_of_times(
    deployment, monkeypatch, times,
) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            witness, project = _witness(d), _project(d)
            _enrol(d.state, witness, project)
            opened: list[int] = []
            exclusive = Sidecar.exclusive
            pending = [_reserved_only(d, witness, project)]

            @contextmanager
            def after_the_writer(self: Sidecar) -> Any:
                if pending:
                    pending.pop()()
                with exclusive(self) as connection:
                    yield connection

            def writes_on(number: int) -> None:
                opened.append(number)
                _note(d.state)
                if times is None or number < times:  # and the next writer has announced itself already
                    pending.append(_reserved_only(d, witness, project))

            monkeypatch.setattr(Sidecar, "exclusive", after_the_writer)
            _after_settling(monkeypatch, writes_on)
            visibility = _visibility(d)
            if times is not None:
                with visibility.reading(d.scope()) as connection:
                    assert position(connection).seq == visibility._newest
                assert len(opened) == times
                return
            with pytest.raises(VisibilityUnavailable):
                with visibility.reading(d.scope()):
                    pass
            assert len(opened) == MAX_ROUNDS

    anyio.run(main)


def test_an_error_in_the_caller_of_a_read_is_its_own(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            witness, project = _witness(d), _project(d)
            _enrol(d.state, witness, project)
            with pytest.raises(LookupError, match="mine"):
                with _visibility(d).reading(d.scope()):
                    raise LookupError("mine")
            assert _refusals(witness, project) == []

    anyio.run(main)


# -- a commit or a witness that fails ---------------------------------------------------------


@pytest.fixture
def enrolled(tmp_path: Path) -> tuple[Sidecar, FileWitness]:
    witness = FileWitness(tmp_path / "w.db").create()
    state = Sidecar(tmp_path / "s.db", lock_attempts=2, lock_wait_ms=10)
    _enrol(state, witness, "p")
    return state, witness


def test_a_commit_held_back_by_a_reader_undoes_its_reservation(enrolled) -> None:
    state, witness = enrolled
    kept, before = witness.read("p"), _at(state)
    told: list[tuple[str, int]] = []
    state.witness = Watched(witness, lambda *step: told.append(step))
    with state.read():
        with pytest.raises(StateBusy):
            _note(state, 2)
    assert told[-1] == ("after", 2), "it was reserved, and undone"
    assert witness.read("p") == kept and _at(state) == before
    _note(state)
    assert _standing(state, witness, "p") is Standing.CONFIRMED


@pytest.mark.parametrize("committed", [True, False])
def test_a_commit_that_raises_is_looked_up_in_the_file(enrolled, monkeypatch, committed) -> None:
    state, witness = enrolled
    kept, seen = witness.read("p"), []
    real = Sidecar._retry

    def fails(self: Sidecar, action: Any) -> Any:
        if not reserved or failed:
            return real(self, action)
        failed.append(1)
        if committed:
            real(self, action)
        else:
            seen[0].execute("ROLLBACK")
        raise sqlite3.DatabaseError("disk I/O error")

    reserved: list[int] = []
    failed: list[int] = []
    state.witness = Watched(witness, lambda *step: reserved.append(1))
    monkeypatch.setattr(Sidecar, "_retry", fails)
    with pytest.raises(StateError):
        with state.transaction() as connection:
            seen.append(connection)
            state.audit(connection, SCOPE, "noted", "thing", "e")
    assert failed and (witness.read("p") == kept) is not committed
    assert len(state.timeline(SCOPE, "thing", "e")) == int(committed)
    assert _standing(state, witness, "p") is Standing.CONFIRMED
    _note(state)


def test_a_confirmation_that_fails_does_not_fail_the_write(enrolled, caplog) -> None:
    state, witness = enrolled
    broken = [1]

    def hook(when: str, number: int) -> None:
        if when == "before" and number >= 2 and broken:
            raise RuntimeError("password=secret")

    state.witness = Watched(witness, hook)
    started = time.monotonic()
    _note(state)
    assert 0.9 < time.monotonic() - started < 3, "it gives up after about a second"
    broken.clear()
    assert len(state.timeline(SCOPE, "thing", "e")) == 1
    assert "confirmation failed" in caplog.text and "secret" not in caplog.text
    assert _standing(state, witness, "p") is Standing.UNCONFIRMED
    _note(state)
    assert _standing(state, witness, "p") is Standing.CONFIRMED


def test_a_confirmation_or_an_undo_that_fails_for_a_moment_is_repeated(enrolled, caplog) -> None:
    state, witness = enrolled
    failing: list[int] = []

    def hook(when: str, number: int) -> None:
        if when == "before" and number in failing:
            raise RuntimeError("gone for a moment")

    failing[:] = [2, 3]
    state.witness = Watched(witness, hook)
    _note(state)
    assert _standing(state, witness, "p") is Standing.CONFIRMED

    kept = witness.read("p")
    state.witness = Watched(witness, hook)
    with state.read(), pytest.raises(StateBusy):
        _note(state)
    assert state.witness.changes == 4 and witness.read("p") == kept and "failed" not in caplog.text


def test_the_undo_is_repeated_under_the_lock(enrolled) -> None:
    """Else another writer could find the reservation and refuse, or be undone itself."""
    state, witness = enrolled
    shut: list[bool] = []

    def hook(when: str, number: int) -> None:
        if when == "before" and number >= 2:
            try:
                _note(Sidecar(state.path, witness=witness, lock_attempts=1, lock_wait_ms=5))
            except StateBusy:
                shut.append(True)
            if number < 4:
                raise RuntimeError("gone for a moment")

    kept = witness.read("p")
    state.witness = Watched(witness, hook)
    with state.read(), pytest.raises(StateBusy):
        _note(state)
    assert shut == [True] * 3 and witness.read("p") == kept


def test_an_undo_whose_answer_was_lost_is_not_done_twice(enrolled) -> None:
    state, witness = enrolled
    kept = witness.read("p")

    def hook(when: str, number: int) -> None:
        if (when, number) == ("after", 2):
            raise RuntimeError("the connection broke after the change")

    state.witness = Watched(witness, hook)
    with state.read(), pytest.raises(StateBusy):
        _note(state)
    assert state.witness.changes == 3 and witness.read("p") == kept


def test_an_enrolment_whose_commit_fails_leaves_nothing_behind(deployment, kind, tmp_path) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("claim", "partitions are 250")
            state = Sidecar(d.state.path, lock_attempts=2, lock_wait_ms=10)
            project = _project(d)

            def fails(witness: Any) -> None:
                with d.state.read(), pytest.raises(StateBusy):
                    _enrol(state, witness, project)
                assert witness.read(project) is None

            await _thread(fails, _witness(d))
            await _thread(fails, FileWitness(tmp_path / "w.db").create())
            assert await _thread(_standing, state, _witness(d), project) is Standing.LEGACY
            assert "claim" in (await _call(d, _visibility(d).resolve, d.scope(), ["claim"])).records
            await _thread(_enrol, state, _witness(d), project)
            assert await _thread(_standing, state, _witness(d), project) is Standing.CONFIRMED

    anyio.run(main)


def test_removing_a_record_takes_the_record(tmp_path) -> None:
    for witness in (FileWitness(tmp_path / "w.db").create(), StoreWitness(None)):
        with pytest.raises(ValueError):
            witness.advance("p", None, None)
    witness = FileWitness(tmp_path / "w.db")
    assert witness.advance("p", None, "1") and not witness.advance("p", "0", None)
    assert witness.read("p") == "1" and witness.advance("p", "1", None) and witness.read("p") is None


# -- a request that is cancelled ---------------------------------------------------------------


@pytest.mark.parametrize("kind", ["pgvector-async"], indirect=True)
@pytest.mark.parametrize("committed", [True, False])
def test_a_cancelled_request_finishes_what_it_told_the_witness(deployment, kind, committed) -> None:
    """The sibling is what keeps the cancellation coming: without it only the first call would be hit."""
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("claim", "partitions are 250")
            witness, project = _witness(d), _project(d)
            await _thread(_enrol, d.state, witness, project)
            kept, before = await _thread(witness.read, project), _at(d.state)
            over = anyio.Event()

            def cancel(when: str, number: int) -> None:
                if (when, number) == ("after", 1):
                    anyio.from_thread.run_sync(group.cancel_scope.cancel)

            def write() -> None:
                state = Sidecar(d.state.path, lock_attempts=2, lock_wait_ms=10, witness=Watched(witness, cancel))
                if committed:
                    return _note(state)
                with d.state.read(), pytest.raises(StateBusy):
                    _note(state)

            async def request() -> None:
                try:
                    await anyio.to_thread.run_sync(write)
                finally:
                    over.set()

            async def sibling() -> None:
                while not over.is_set():
                    try:
                        await anyio.sleep(0.01)
                    except anyio.get_cancelled_exc_class():
                        pass

            with anyio.fail_after(30):
                async with anyio.create_task_group() as group:
                    group.start_soon(sibling)
                    group.start_soon(request)
            assert group.cancel_scope.cancel_called
            assert await _thread(_standing, d.state, witness, project) is Standing.CONFIRMED
            assert _at(d.state).seq == before.seq + committed
            assert (await _thread(witness.read, project) == kept) is not committed
            assert "claim" in (await _call(d, _visibility(d).resolve, d.scope(), ["claim"])).records

    anyio.run(main)


def test_a_reservation_that_arrived_without_an_answer_is_undone(enrolled) -> None:
    state, witness = enrolled
    kept, before = witness.read("p"), _at(state)

    def hook(when: str, number: int) -> None:
        if (when, number) == ("after", 1):
            raise StateError("no answer")

    state.witness = Watched(witness, hook)
    with pytest.raises(StateError, match="no answer"):
        _note(state)
    assert witness.read("p") == kept and _at(state) == before
    _note(state)


# -- restore ------------------------------------------------------------------------------------


def _pending(path: Path) -> bool:
    with Sidecar(path, read_only=True).read() as connection:
        return recovery_pending(connection) is not None


def test_a_restored_file_is_published_with_its_pending_row(enrolled, tmp_path, monkeypatch) -> None:
    state, witness = enrolled
    kept, at = witness.read("p"), _at(state)
    backup, target = state.backup(tmp_path / "b.db"), tmp_path / "r.db"
    real, published = os.link, []

    def link(source: Any, destination: Any) -> None:
        assert not target.exists() and _pending(source) and Path(source).stat().st_mode & 0o777 == 0o600
        published.append(1)
        real(source, destination)

    monkeypatch.setattr(os, "link", link)
    restored = Sidecar.restore(backup, target)
    with restored.read() as connection:
        found = recovery_pending(connection)
    assert published and found is not None
    assert found["reason"] == "restored from a backup" and found["detail"] == at._asdict()
    assert witness.read("p") == kept, "a copy moves no witness"
    assert not list(tmp_path.glob(".restore-*"))


@pytest.mark.parametrize("where", ["backup", "_append", "exclusive", "link"])
def test_a_restore_that_fails_leaves_nothing(enrolled, tmp_path, monkeypatch, where) -> None:
    backup, target = enrolled[0].backup(tmp_path / "b.db"), tmp_path / "r.db"

    def fails(*args: Any, **kwargs: Any) -> None:
        raise OSError(5, "no space")

    monkeypatch.setattr(os if where == "link" else Sidecar, where, fails)
    with pytest.raises(StateError):
        Sidecar.restore(backup, target)
    assert not target.exists() and not list(tmp_path.glob(".restore-*"))


@pytest.mark.parametrize("step", [
    ("backup", "after"), ("_append", "before"), ("_append", "after"), ("link", "before"), ("link", "after"),
], ids="-".join)
def test_a_restore_that_is_killed_publishes_all_or_nothing(enrolled, tmp_path, step) -> None:
    backup, target = enrolled[0].backup(tmp_path / "b.db"), tmp_path / "r.db"
    spec = {"kind": "sqlite", "store": str(tmp_path / "ncp.db"), "backup": str(backup), "target": str(target),
            "step": step}
    assert _finish(_start(spec, "restore")) == {"killed": True}
    assert target.exists() is (step == ("link", "after"))
    assert not target.exists() or _pending(target)


# -- what it costs ----------------------------------------------------------------------------------


def test_only_audit_rows_of_an_enrolled_sidecar_move_the_witness(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            store = Counting(d.store)
            d.state.witness = StoreWitness(store)
            _note(d.state)
            assert store.calls == ["get_sidecar_witness"], "a legacy sidecar asks once whether it should be enrolled"
            visibility = _visibility(d, store=store)
            visibility.resolve(d.scope(), ["claim"])
            assert "swap_sidecar_witness" not in store.calls
            _enrol(d.state, StoreWitness(store), _project(d))
            store.calls.clear()
            with d.state.transaction() as connection:
                connection.execute("DELETE FROM receipts")
            assert store.calls == []
            _note(d.state, 5)
            assert store.calls == ["get_sidecar_witness", "swap_sidecar_witness", "swap_sidecar_witness"]

    anyio.run(main)


def test_one_check_asks_the_witness_once_and_ends_with_it(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            _enrol(d.state, _witness(d), _project(d))
            store = Counting(d.store)
            emission = _emission(d, store)
            rests_on = (emission._store, emission._shown, emission._basis)
            store.calls.clear()
            assert still_supported(*rests_on, task_id="size") is True
            assert store.calls.count("get_chunk_records_and_witness") == 1
            assert not {"get_sidecar_witness", "swap_sidecar_witness"} & set(store.calls)

            _older(d, _witness(d), _project(d))
            rests_on[0].guard.visibility._newest = 0  # as if it had not seen the newer file
            for check in (still_supported, strictly_supported):
                with pytest.raises(VisibilityUnavailable):
                    check(*rests_on, task_id="size")

    anyio.run(main)


def test_a_check_uses_the_record_of_its_own_and_never_the_one_before(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _seed(d)
            witness, project = _witness(d), _project(d)
            await _thread(_enrol, d.state, witness, project)

            def checks(*, guard: Any) -> None:
                protected = guard.store()
                shown = ShownParts(protected.get_chunks_by_ids(["topic"]), [], {"topic": "retrieval"})
                rests_on = (protected, shown, protected.basis_of(shown))
                assert still_supported(*rests_on, task_id="size") is True
                kept = witness.read(project)
                _unresolved(d, witness, project)  # only the witness changes
                for _ in range(2):
                    with pytest.raises(VisibilityUnavailable):
                        still_supported(*rests_on, task_id="size")
                assert witness.advance(project, witness.read(project), kept)
                assert still_supported(*rests_on, task_id="size") is True

            await _read(d, checks)

    anyio.run(main)


@pytest.mark.parametrize("when", ["before", "after"])
def test_an_older_copy_swapped_in_during_a_check_is_refused(deployment, monkeypatch, when) -> None:
    """While the store answers, in a process that has not seen the newer file."""
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            _enrol(d.state, _witness(d), _project(d))
            emission = _emission(d)
            rests_on = (emission._store, emission._shown, emission._basis)
            real, armed = d.store.get_chunk_records_and_witness, [1]

            def swap() -> None:
                armed.clear()
                _older(d, None, "")
                emission._store.guard.visibility._newest = 0

            def slow(ids: Any, project: str) -> Any:
                if armed and when == "before":
                    swap()
                found = real(ids, project)
                if armed:
                    swap()
                return found

            monkeypatch.setattr(d.store, "get_chunk_records_and_witness", slow)
            refused = 0
            for _ in range(2):
                try:
                    assert still_supported(*rests_on, task_id="size") is True
                except VisibilityUnavailable:
                    refused += 1
            # If the write and the swap both came after the record was read, the next check is the one to notice.
            assert refused == (2 if when == "before" else 1)

    anyio.run(main)


def test_a_record_that_came_along_damaged_or_not_at_all_is_a_refusal(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            witness, project = _witness(d), _project(d)
            _enrol(d.state, witness, project)
            emission = _emission(d)
            rests_on = (emission._store, emission._shown, emission._basis)
            kept = witness.read(project)
            assert witness.advance(project, kept, "damaged")
            with pytest.raises(VisibilityUnavailable, match="unavailable") as caught:
                still_supported(*rests_on, task_id="size")
            assert "damaged" in str(caught.value.__cause__)
            assert witness.advance(project, "damaged", kept)

            def fails(ids: Any, project: str) -> Any:
                raise RuntimeError("gone")

            with monkeypatch.context() as patch:
                patch.setattr(d.store, "get_chunk_records_and_witness", fails)
                with pytest.raises(VisibilityUnavailable):
                    still_supported(*rests_on, task_id="size")
            assert still_supported(*rests_on, task_id="size") is True

    anyio.run(main)


def test_a_witness_of_its_own_is_asked_by_the_last_read(deployment, tmp_path) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            asked: list[str] = []

            class Asked(Watched):
                def read(self, project: str) -> str | None:
                    asked.append(project)
                    return super().read(project)

            witness = Asked(FileWitness(tmp_path / "w.db").create(), lambda *step: None)
            _enrol(d.state, witness, _project(d))
            store = Counting(d.store)
            emission = _emission(d, store, witness=witness)
            asked.clear()
            store.calls.clear()
            emission.check()
            assert asked == [_project(d)] and "get_chunk_records_and_witness" not in store.calls
            witness.inner.path.unlink()
            with pytest.raises(VisibilityUnavailable):
                emission.check()

    anyio.run(main)


# -- a file that is swapped while a task is validated ------------------------------------------------


@contextmanager
def _between(validating: Any) -> Any:
    """Run ``validating["read"]`` after the first sidecar read of a validation, ``["checked"]`` after each contract."""
    armed: list[int] = []
    validate, read, check = Visibility.validate, Sidecar.read, ContractRegistry.validate

    def begin(self: Visibility, *args: Any, **kwargs: Any) -> Any:
        armed.append(1)
        return validate(self, *args, **kwargs)

    @contextmanager
    def noted(self: Sidecar) -> Any:
        with read(self) as connection:
            yield connection
        if armed:
            armed.clear()
            validating.get("read", lambda: None)()

    def checked(self: ContractRegistry, *args: Any, **kwargs: Any) -> Any:
        found = check(self, *args, **kwargs)
        validating.get("checked", lambda: None)()
        return found

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(Visibility, "validate", begin)
        patch.setattr(Sidecar, "read", noted)
        patch.setattr(ContractRegistry, "validate", checked)
        yield


@pytest.mark.parametrize("strict", [False, True], ids=["guard", "strict_check"])
def test_a_task_is_not_valid_by_an_older_copy_swapped_in_meanwhile(deployment, strict) -> None:
    """The hold is placed, and the file from before it put in its place, after the first read was in order."""
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            witness, project = _witness(d), _project(d)
            _enrol(d.state, witness, project)
            emission = _emission(d)
            backup = d.state.backup(d.project / "backup.db")

            def ask() -> Any:
                if strict:
                    return strictly_supported(emission._store, emission._shown, emission._basis, task_id="size")
                return not emission._store.guard.validate("size").requires_revalidation

            def swap() -> None:
                anyio.from_thread.run(d.quarantine, "elsewhere")
                os.replace(backup, d.state.path)

            with _between({}):
                assert ask() is True
            with _between({"read": swap}), pytest.raises(VisibilityUnavailable):
                await _thread(ask)

    anyio.run(main)


def test_a_task_is_not_valid_by_an_older_copy_that_is_gone_again(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            _enrol(d.state, _witness(d), _project(d))
            older = d.state.backup(d.project / "older.db").read_bytes()
            await d.quarantine("elsewhere")
            newest = d.state.path.read_bytes()
            guard = _visibility(d).guard(d.scope())
            with _between({"read": lambda: d.state.path.write_bytes(older),
                           "checked": lambda: d.state.path.write_bytes(newest)}):
                found = guard.validate("size")
            assert found.status.value == "UNKNOWN" and ("evidence_unavailable", "lag") in found.warnings

    anyio.run(main)


@pytest.mark.parametrize("times, expected", [(1, "VALID"), (2, "UNKNOWN")])
def test_a_task_is_asked_about_once_more_if_a_hold_was_placed_meanwhile(deployment, times, expected) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            for number in range(times):
                await d.write(f"other{number}", f"nothing to do with the task {number}")
            _enrol(d.state, _witness(d), _project(d))
            guard = _visibility(d).guard(d.scope())
            placed: list[int] = []

            def hold() -> None:
                if len(placed) < times:
                    placed.append(1)
                    anyio.from_thread.run(d.quarantine, f"other{len(placed) - 1}")

            with _between({"checked": hold}):
                found = await _thread(guard.validate, "size")
            assert found.status.value == expected and found.registered
            assert (("state_changed", None) in found.warnings) is (expected == "UNKNOWN")
            assert guard.validate("size").status.value == "VALID"

    anyio.run(main)


def test_a_task_that_changed_is_still_held_and_reported_as_before(deployment) -> None:
    """Recording that is a write of its own, and no reason to ask again."""
    async def main() -> None:
        async with deployment() as d:
            await _seed(d)
            _enrol(d.state, _witness(d), _project(d))
            await d.write("elsewhere", "unrelated payroll note, corrected")
            asked: list[int] = []
            with _between({"checked": lambda: asked.append(1)}):
                found = _visibility(d).guard(d.scope()).validate("size")
            assert found.status.value == "STALE" and asked == [1]
            assert ("state_changed", None) not in found.warnings
            with d.state.read() as connection:
                assert connection.execute("SELECT count(*) FROM holds WHERE status='open'").fetchone()[0] == 1

    anyio.run(main)
