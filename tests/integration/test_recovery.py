"""Phase 4.5: a reviewer enrols a sidecar with a witness, and reopens it after a restore.

``_scene`` is one project whose sidecar goes on after a backup: a hold is placed, a
source changes, another one changes and is changed back. ``_replace`` puts the
backup in its place. Every read that has to be a fresh one is made by a new
process, and so is every run that is killed.
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import textwrap
import time
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any

import anyio
import pytest
from click.testing import CliRunner

import ncp.api as api
from ncp.cli import main as cli
from ncp.config import load_config
from ncp.consistency import (
    Assumption, AsyncConsistency, BranchEntry, Consistency, FileWitness, ManualClock, Scope, Sidecar, StoreWitness,
    WalkLimits,
)
from ncp.consistency.__main__ import main as operator_cli
from ncp.consistency.branches import Branches
from ncp.consistency.errors import (
    AccessDenied, ConsistencyError, EvidenceRejected, EvidenceUnavailable, InvalidInput, NotFound, RevisionConflict,
    StateError, TransitionRefused,
)
from ncp.consistency.sources import AsyncStoreBridge
from ncp.consistency.witness import (
    RecordsUnsupported, configured_witness, read_enrolment, read_record, recovery_pending, require_no_record,
)
from ncp.integration import (
    KnowledgeService, RecoveryLimits, RevalidationRequired, VisibilityUnavailable, enrol, recovery, reopen, service,
    witness_status,
)
from ncp.integration.binding import expected_binding
from ncp.integration.service import knowledge_directory
from ncp.context_policy import AccessFilter
from ncp.principals import Principal
from ncp.stores.base import NCPStoreUnavailableError
from ncp.types import SubconsciousChunk

from test_interfaces import UNAVAILABLE, Server, _configure
from test_reads import Provider, _agent, _config, _context, _drain, _read
from test_visibility import PIPE, _bind, _call, _visibility
from test_witness import _child, _lost

HELD_LATER = "claim"  # on hold in the newest sidecar only
HELD_BEFORE = "old"
TASK = "plan"  # rests on ``basis``, which is changed and changed back
OTHER = "size"  # rests on ``other``, which stays changed
STATED = {"reason": "went through the incident log", "holds": [(PIPE, HELD_LATER)]}


# -- one project ------------------------------------------------------------------


@dataclass
class Scene:
    d: Any
    kind: str
    config: Any
    file: Path | None = None
    # Backups of the sidecar from before and after the enrolment.
    legacy: Path = Path()
    enrolled: Path = Path()

    async def call(self, function: Any, name: str = "rita", **options: Any) -> dict[str, Any]:
        """``enrol``, ``reopen`` or ``witness_status`` as somebody, where an async-native store can be used."""
        return await anyio.to_thread.run_sync(partial(
            function, self.config, self.d.store, principal=name, **{
                "pipeline_id": PIPE, "directory": self.d.directory, "clock": self.d.clock, **options}))

    async def refused(self, error: type[ConsistencyError], function: Any = reopen, **options: Any) -> ConsistencyError:
        before = self.d.state.path.read_bytes(), await self.record()
        with pytest.raises(error) as caught:
            await self.call(function, **options)
        assert (self.d.state.path.read_bytes(), await self.record()) == before, "a refusal changes nothing"
        return caught.value

    async def act(self, who: str, method: str, *args: Any, pipeline: str = PIPE, **kwargs: Any) -> Any:
        store = AsyncStoreBridge(self.d.store) if self.d.is_async else self.d.store
        guarded: Any = await AsyncConsistency.open(
            self.d.state.path, store=self.d.store, directory=self.d.directory, clock=self.d.clock,
            scope=self.d.scope(who, pipeline), witness=configured_witness(self.config, store))
        return await getattr(guarded, method)(*args, **kwargs)

    async def read(self) -> dict[str, Any]:
        """What a new process may read."""
        return await _child(self.d, self.kind, "read", file=str(self.file) if self.file else None)

    async def paused(self) -> bool:
        found = await self.read()
        assert (found[HELD_LATER] == "refused") is (found[TASK] == "refused")
        return found[TASK] == "refused"

    async def record(self) -> str | None:
        if self.file is not None:
            return FileWitness(self.file).read(self.project) if self.file.exists() else None
        return await self.d.raw("get_sidecar_witness", self.project)

    @property
    def project(self) -> str:
        return expected_binding(self.d.store, self.config.project_root)["project"]

    async def proof(self, incident: str, chunk_id: str = "proof", **fields: Any) -> str:
        return await self.d.write(chunk_id, f"looked into it, {chunk_id}",
                                  **{"written_by": "rita", "source_refs": [incident], **fields})

    async def incident(self) -> str:
        return (await self.call(reopen, dry_run=True))["incident"]

    async def close(self, proof: str = "proof", **options: Any) -> dict[str, Any]:
        """Evidence and a run that closes the recovery."""
        await self.proof(await self.incident(), proof)
        report = await self.call(reopen, **{**STATED, "evidence_ids": [proof], **options})
        assert report["closed"], report
        return report

    def rows(self, sql: str, *values: Any) -> list[tuple[Any, ...]]:
        with Sidecar(self.d.state.path, read_only=True).read() as connection:
            return [tuple(row) for row in connection.execute(sql, values)]

    def recoveries(self) -> list[tuple[str, dict[str, Any]]]:
        return [(action, json.loads(detail)) for action, detail in self.rows(
            "SELECT action, detail_json FROM audit WHERE entity_kind='sidecar_recovery' ORDER BY seq")]


def _setup(d: Any, where: str) -> tuple[Any, Path | None]:
    file = d.project.parent / f"{d.project.name}-witness.db" if where == "file" else None
    extra = "" if file is None else f'\nwitness = "{file}"'
    return _configure(d, knowledge='access_policy = "none"' + extra), file


async def _scene(d: Any, kind: str = "sqlite", where: str = "store", *, enrolled: bool = True) -> Scene:
    config, file = _setup(d, where)
    scene = Scene(d, kind, config, file)
    _bind(d)
    await d.write(HELD_LATER, "kafka partitions are SECRET 250")
    await d.write(HELD_BEFORE, "kafka partitions were OUTDATED 100")
    await d.write("open", "kafka partitions need OPENLY known brokers")
    await d.write("basis", "lag is 7")
    await d.write("other", "disk is 7")
    await scene.act("rita", "transition", HELD_BEFORE, 0, "measured wrong", to="quarantined")
    first = await scene.act("alice", "register", TASK, [Assumption("lag", "basis")], d.clock.now() + 3600)
    await scene.act("bob", "register", OTHER, [Assumption("disk", "other")], d.clock.now() + 3600)
    scene.legacy = d.state.backup(d.project / "legacy.db")
    if enrolled:
        assert (await scene.call(enrol))["changed"]
    scene.enrolled = d.state.backup(d.project / "enrolled.db")
    await scene.act("rita", "transition", HELD_LATER, 0, "measured wrong", to="quarantined")
    await d.write("basis", "lag is 9")
    assert (await scene.act("alice", "validate", first.contract_id, 1)).status.value == "STALE"
    await d.write("basis", "lag is 7")
    await d.write("other", "disk is 9")
    return scene


def _replace(scene: Scene, backup: Path, how: str = "copy") -> None:
    """The backup in the place of the sidecar: restored as documented, or copied by hand."""
    if how == "restore":
        backup = Sidecar.restore(backup, backup.with_suffix(".restored")).path
    else:
        backup = Path(shutil.copy(backup, backup.with_suffix(".copy")))
    os.replace(backup, scene.d.state.path)


def _outcome(scene: Scene) -> dict[str, Any]:
    """What is left of a recovery: everything but numbers, times and random ids."""
    action, closed = scene.recoveries()[-1]
    incident = closed.pop("incident")
    return {
        "last": action, "closed": closed,
        "holds": sorted((task, source, "incident" if change == incident else change.partition(":")[0], status)
                        for task, source, change, status in scene.rows(
                            "SELECT c.task, h.source_id, h.change_id, h.status FROM holds h JOIN contracts c"
                            " ON c.contract_id=h.contract_id")),
        "items": scene.rows("SELECT item_id, state FROM quarantines ORDER BY 1"),
        "incomplete": scene.rows("SELECT 1 FROM impacts WHERE status='incomplete'"),
    }


UNDISTURBED = {
    "last": "recovery_closed",
    "closed": {"holds_placed": [[PIPE, HELD_LATER]], "drift": 1, "contracts_held": 2, "approvals_withdrawn": 0},
    "holds": [(TASK, "basis", "incident", "open"), (OTHER, "other", "poll", "open")],
    "items": [(HELD_LATER, "quarantined"), (HELD_BEFORE, "quarantined")], "incomplete": [],
}


# -- another process ---------------------------------------------------------------


def _start(scene: Scene, action: str, kill: Any = None, **options: Any) -> subprocess.Popen[str]:
    spec = {"kind": scene.kind, "project": str(scene.d.project), "action": action, "kill": kill,
            "options": {"pipeline_id": PIPE, "principal": "rita", **options}}
    return subprocess.Popen(
        [sys.executable, "-c", "import sys, test_recovery; test_recovery.child(sys.argv[1])", json.dumps(spec)],
        text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        env={**os.environ, "PYTHONPATH": str(Path(__file__).parent)})


def _finish(process: subprocess.Popen[str]) -> dict[str, Any]:
    out, err = process.communicate(timeout=120)
    assert process.returncode in (0, 9), err
    return {"killed": True} if process.returncode else json.loads(out.splitlines()[-1])


async def _elsewhere(scene: Scene, action: str, kill: Any = None, **options: Any) -> dict[str, Any]:
    return await anyio.to_thread.run_sync(lambda: _finish(_start(scene, action, kill, **options)))


def _dies_after(store: Any, name: str) -> None:
    if hasattr(store, "async_get_chunk_records_by_ids"):
        name = f"async_{name}"
        real = getattr(store, name)

        async def call(*args: Any, **kwargs: Any) -> Any:
            await real(*args, **kwargs)
            os._exit(9)
    else:
        real = getattr(store, name)

        def call(*args: Any, **kwargs: Any) -> Any:  # type: ignore[misc]
            real(*args, **kwargs)
            os._exit(9)
    setattr(store, name, call)


def child(text: str) -> None:
    """Dies at ``kill``: ``["before" | "after", n]`` is around the n-th change of the witness, ``"link"`` after its file
    is made, ``"written"`` after the first chunk that is written to the store, ``["store", name]`` after the first call of
    that method of the store."""
    spec = json.loads(text)
    changes = [0]

    def watched(real: Any) -> Any:
        def advance(self: Any, project: str, old: str | None, new: Any) -> bool:
            if project.startswith("refused:"):
                return real(self, project, old, new)
            changes[0] += 1
            number = changes[0]
            if spec["kill"] == ["before", number]:
                os._exit(9)
            done = real(self, project, old, new)
            if spec["kill"] == ["after", number]:
                os._exit(9)
            return done
        return advance

    for witness in (StoreWitness, FileWitness):
        setattr(witness, "advance", watched(witness.advance))
    if spec["kill"] == "link":
        link = os.link
        setattr(os, "link", lambda *args: (link(*args), os._exit(9)))
    if spec["kill"] == "written":
        write = api.write_memory
        setattr(api, "write_memory", lambda *args, **kwargs: (write(*args, **kwargs), os._exit(9)))
    config = load_config(cwd=spec["project"])

    def run(store: Any) -> dict[str, Any]:
        if spec["kill"] and spec["kill"][0] == "store":
            _dies_after(store, spec["kill"][1])
        try:
            action = _apply_here if spec["action"] == "apply" else getattr(recovery, spec["action"])
            found = action(config, store, **spec["options"])
        except ConsistencyError as exc:
            found = {"error": exc.code, "message": str(exc)}
        return {**found, "changes": changes[0]}

    if spec["kind"] != "pgvector-async":
        from ncp.stores.factory import create_store

        print(json.dumps(run(create_store(config))))
        return
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    async def main() -> None:
        store = AsyncPgvectorStore(
            config.pgvector_dsn, schema=config.pgvector_schema, table_prefix=config.pgvector_table_prefix,
            redis_url=os.environ["NCP_REDIS_URL"], redis_stream=f"ncp:int:{config.pgvector_schema}", config=config)
        await store.open()
        try:
            print(json.dumps(await anyio.to_thread.run_sync(run, store)))
        finally:
            await store.close()

    anyio.run(main)


# -- enrolling ---------------------------------------------------------------------


@pytest.mark.parametrize("where", ["store", "file"])
def test_enrolling_is_a_decision_of_a_reviewer_made_once(deployment, kind, where) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            config, file = _setup(d, where)
            scene = Scene(d, kind, config, file)
            with pytest.raises(StateError, match="ncp knowledge bind"):
                await scene.call(enrol)
            _bind(d)
            assert file is None or not file.exists()
            for who, options in (("alice", {}), ("nobody", {}), ("rita", {"pipeline_id": "elsewhere"})):
                await scene.refused(AccessDenied, enrol, name=who, **options)
                await scene.refused(AccessDenied, witness_status, name=who, **options)
            before = await scene.call(witness_status)
            assert (before["enrolled"], before["ok"], before["witness"]) == (False, where == "store", where)
            assert before["standing"] == ("legacy" if where == "store" else "witness_missing")
            assert file is None or not file.exists(), "looking makes nothing"

            done = await scene.call(enrol)
            assert (done["changed"], done["enrolled"], done["ok"], done["standing"]) == (True, True, True, "confirmed")
            content, record = d.state.path.read_bytes(), await scene.record()
            assert (await scene.call(enrol))["changed"] is False
            assert await scene.call(witness_status) == {k: v for k, v in done.items() if k != "changed"}
            assert (d.state.path.read_bytes(), await scene.record()) == (content, record)
            assert not await scene.paused()
            with d.state.read() as connection:
                enrolment = read_enrolment(connection)
            assert enrolment is not None and enrolment.project == scene.project

    anyio.run(main)


@pytest.mark.parametrize("breaks", ["older", "lost", "legacy", "pending"])
@pytest.mark.parametrize("where", ["store", "file"])
def test_enrolling_never_repairs(deployment, where, breaks) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d, where=where)
            if breaks == "lost":
                scene.file.unlink() if scene.file else _lost(d, None, "")
            else:
                _replace(scene, scene.legacy if breaks == "legacy" else scene.enrolled,
                         "restore" if breaks == "pending" else "copy")
            assert "ncp knowledge reopen" in str(await scene.refused(TransitionRefused, enrol))
            assert scene.file is None or scene.file.exists() is (breaks != "lost")
            found = await scene.call(witness_status)
            assert not found["ok"] and found["standing"] == {
                "older": "older_copy", "lost": "witness_missing", "legacy": "enrolment_missing",
                "pending": "older_copy"}[breaks]
            assert (found["recovery"] is not None) is (breaks == "pending")

    anyio.run(main)


@pytest.mark.parametrize("enrolled", [True, False])
def test_enrolling_does_not_replace_the_review_of_a_restored_sidecar(deployment, enrolled) -> None:
    """Here sidecar and witness agree, or there is no witness yet; only the open recovery is in the way."""
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d, enrolled=enrolled)
            _replace(scene, scene.enrolled, "restore")
            if enrolled:
                proof = await scene.proof(await scene.incident())
                await scene.call(reopen, reason="looked", evidence_ids=[proof])
            assert (await scene.call(witness_status))["standing"] == ("confirmed" if enrolled else "legacy")
            await scene.refused(TransitionRefused, enrol)
            assert await scene.paused()

    anyio.run(main)


@pytest.mark.parametrize("kill, standing", [
    (["before", 1], "legacy"), (["after", 1], "enrolment_missing"), (["before", 2], "unconfirmed"),
    (["after", 2], "confirmed"),
], ids=["started", "reserved", "committed", "confirmed"])
def test_an_enrolment_that_is_killed_is_complete_or_needs_a_review(deployment, kind, kill, standing) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind, enrolled=False)
            assert await _elsewhere(scene, "enrol", kill) == {"killed": True}
            assert (await scene.call(witness_status))["standing"] == standing
            assert await scene.paused() is (standing == "enrolment_missing")
            if standing != "enrolment_missing":
                assert (await scene.call(enrol))["changed"] is (standing == "legacy")
                return
            await scene.refused(TransitionRefused, enrol)
            await scene.close(holds=[], no_missing_holds=True)
            assert (await scene.call(witness_status))["ok"] and not await scene.paused()

    anyio.run(main)


def test_a_witness_file_of_a_killed_enrolment_is_used_by_the_next_one(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d, where="file", enrolled=False)
            assert await _elsewhere(scene, "enrol", "link") == {"killed": True}
            assert await scene.paused()
            assert (await scene.call(enrol))["changed"] and not await scene.paused()

    anyio.run(main)


def test_a_witness_file_appears_complete_or_not_at_all(tmp_path, monkeypatch) -> None:
    witness, real = FileWitness(tmp_path / "w.db"), os.link

    def fails(source: Any, target: Any) -> None:
        assert not witness.path.exists() and FileWitness(source).read("p") is None, "it can be used as it is"
        raise OSError(5, "no space")

    monkeypatch.setattr(os, "link", fails)
    with pytest.raises(StateError):
        witness.create()
    assert list(tmp_path.iterdir()) == []
    monkeypatch.setattr(os, "link", real)
    assert witness.create().read("p") is None and [p.name for p in tmp_path.iterdir()] == ["w.db"]


# -- reopening ------------------------------------------------------------------------


@pytest.mark.parametrize("how, backup, standing", [
    ("restore", "legacy", "enrolment_missing"), ("restore", "enrolled", "older_copy"),
    ("copy", "legacy", "enrolment_missing"), ("copy", "enrolled", "older_copy"),
])
@pytest.mark.parametrize("where", ["store", "file"])
def test_an_older_copy_is_reopened_with_nothing_forgotten(deployment, kind, where, how, backup, standing) -> None:
    """B, C and E of the design, each up to a real answer. ``legacy`` is a copy from before the enrolment."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind, where)
            assert await scene.read() == {HELD_LATER: False, TASK: "STALE"}
            newest = scene.rows("SELECT MAX(seq) FROM audit")[0][0]
            _replace(scene, getattr(scene, backup), how)
            assert await scene.paused()

            content, record = d.state.path.read_bytes(), await scene.record()
            report = await scene.call(reopen, dry_run=True)
            assert (d.state.path.read_bytes(), await scene.record()) == (content, record), "a dry run changes nothing"
            assert (report["closed"], report["dry_run"], report["standing"]) == (False, True, standing)
            lacks = Sidecar(getattr(scene, backup), read_only=True)
            with lacks.read() as connection:
                first = connection.execute("SELECT MAX(seq) FROM audit").fetchone()[0] + 1
            assert report["missing"] == {"from": first, "to": newest}
            assert report["still_open"] == ["reason_missing", "evidence_rejected", "missing_holds_not_stated"]
            assert report["incident"] in report["cite"]
            (pipeline,) = report["scopes"]
            assert (pipeline["held_items"], pipeline["active_contracts"], pipeline["open_holds"]) == ([HELD_BEFORE], 2, 0)
            assert [note["standing"] for note in report["notes"]] == ([standing] if how == "copy" else [])

            proof = await scene.proof(report["incident"])
            waiting = await scene.call(reopen, reason="looked", evidence_ids=[proof])
            assert (waiting["closed"], waiting["still_open"]) == (False, ["missing_holds_not_stated"])
            assert waiting["standing"] == "confirmed" and waiting["recovery"] is not None
            assert waiting["incident"] == report["incident"] and waiting["missing"] == report["missing"]
            assert await scene.paused(), "sidecar and witness agree again, but nobody has reviewed it"

            done = await scene.call(reopen, evidence_ids=[proof], **STATED)
            assert done["closed"] and done["still_open"] == [] and done["recovery"] is None
            (pipeline,) = done["scopes"]
            assert (pipeline["holds_placed"], pipeline["drifted"], pipeline["contracts_held"]) == (
                [HELD_LATER], ["other"], 2)
            assert _outcome(scene) == UNDISTURBED
            assert await scene.read() == {HELD_LATER: False, TASK: "STALE"}
            assert min(seq for (seq,) in scene.rows(
                "SELECT seq FROM audit WHERE action='recovery_pending' AND detail_json LIKE '%incident%'")) > newest

            await scene.refused(TransitionRefused, evidence_ids=[proof], **STATED)
            assert (await scene.call(witness_status))["ok"]

    anyio.run(main)


def test_answers_after_reopening_need_fresh_evidence_for_every_task(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            running = _visibility(d).guard(d.scope())
            await _call(d, running.resolve, ["open"])
            _replace(scene, scene.enrolled)
            ask = {"agent": _agent(), "turn": "kafka partitions", "config": _config(d)}
            for guard in (running, None):  # A of the design: a process that has read the newer one, and one that has not
                with pytest.raises(VisibilityUnavailable):
                    await _read(d, api.get_context, agent=_agent(), query_text="kafka", config=_config(d), guard=guard)
            pieces: list[str] = []
            with pytest.raises(VisibilityUnavailable):
                await _read(d, _drain, adapter=Provider(), out=pieces, **ask)
            assert pieces == []

            await scene.close()
            context = await _context(d)
            assert "OPENLY" in context and "SECRET" not in context and "OUTDATED" not in context
            provider = Provider()
            await _read(d, _drain, adapter=provider, out=pieces, **ask)
            assert pieces and "SECRET" not in provider.contexts[0]
            assert "open" in (await _call(d, running.resolve, ["open"])).records, "a running process goes on as well"
            with pytest.raises(RevalidationRequired):
                await _read(d, api.run, adapter=provider, task_id=TASK, **ask)

            ((contract, revision),) = scene.rows("SELECT contract_id, revision FROM contracts WHERE task=?", TASK)
            with pytest.raises(EvidenceRejected):
                await scene.act("alice", "revalidate", contract, revision, ["proof"])
            token = (await scene.act("alice", "source", "basis")).revision
            fresh = await d.write("fresh", "lag measured again", source_refs=[token])
            assert (await scene.act("alice", "revalidate", contract, revision, [fresh])).status.value == "VALID"
            assert (await _read(d, api.run, adapter=provider, task_id=TASK, **ask)).content
            assert scene.rows("SELECT count(*) FROM holds WHERE status='open'") == [(1,)], "bob's task has its own"

    anyio.run(main)


def test_a_restored_legacy_sidecar_is_reopened_without_a_witness(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind, enrolled=False)
            _replace(scene, scene.legacy, "restore")
            assert await scene.paused()
            report = await scene.call(reopen, dry_run=True)
            assert (report["standing"], report["missing"]) == ("legacy", {"from": None, "to": None})
            proof = await scene.proof(report["incident"])
            waiting = await scene.call(reopen, reason="looked", evidence_ids=[proof])
            assert waiting["still_open"] == ["missing_holds_not_stated"] and await scene.paused()
            assert (await scene.call(reopen, evidence_ids=[proof], **STATED))["closed"]
            assert _outcome(scene) == UNDISTURBED
            assert await scene.read() == {HELD_LATER: False, TASK: "STALE"}
            assert await scene.record() is None, "reopening enrols nobody"
            assert (await scene.call(enrol))["changed"]

    anyio.run(main)


def test_without_lost_rows_nothing_has_to_be_stated(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            _replace(scene, d.state.backup(d.project / "newest.db"), "restore")
            report = await scene.call(reopen, dry_run=True)
            assert (report["standing"], report["missing"]) == ("ahead", None)
            await scene.close(holds=[])

    anyio.run(main)


@pytest.mark.parametrize("enrolled", [True, False])
def test_restoring_again_is_another_incident(deployment, enrolled) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d, enrolled=enrolled)
            seen = set()
            for _ in range(2):
                _replace(scene, scene.enrolled, "restore")
                seen.add(await scene.incident())
            assert len(seen) == 2
            proof = await scene.proof(await scene.incident())
            waiting = await scene.call(reopen, reason="looked", evidence_ids=[proof])
            assert waiting["incident"] in seen and not waiting["closed"]
            # Replaced again before it was closed: the evidence is about another file.
            _replace(scene, scene.enrolled, "restore")
            again = await scene.refused(EvidenceRejected, evidence_ids=[proof], **STATED)
            assert again.report["incident"] not in seen
            await scene.close("another")  # a chunk that is written again keeps its age

    anyio.run(main)


def test_a_backup_of_an_open_recovery_still_owes_its_holds(deployment) -> None:
    """The rows that were missing then are not in the later backup either."""
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            _replace(scene, scene.enrolled)
            proof = await scene.proof(await scene.incident())
            first = await scene.call(reopen, reason="looked", evidence_ids=[proof])
            _replace(scene, d.state.backup(d.project / "open.db"), "restore")
            report = await scene.call(reopen, dry_run=True)
            assert report["standing"] == "ahead" and report["incident"] != first["incident"]
            assert report["missing"] == first["missing"] and "missing_holds_not_stated" in report["still_open"]

    anyio.run(main)


def test_an_older_copy_with_an_open_recovery_is_another_incident(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            _replace(scene, scene.enrolled)
            proof = await scene.proof(await scene.incident())
            first = await scene.call(reopen, reason="looked", evidence_ids=[proof])
            copy = d.state.backup(d.project / "open.db")
            await scene.act("rita", "transition", "open", 0, "measured wrong", to="quarantined")
            _replace(scene, copy)
            refusal = await scene.refused(EvidenceRejected, evidence_ids=[proof], **STATED)
            assert refusal.report["incident"] != first["incident"] and refusal.report["standing"] == "older_copy"
            assert refusal.report["missing"]["from"] == first["missing"]["from"], "it owes the holds of both"
            assert refusal.report["missing"]["to"] > first["missing"]["to"]

    anyio.run(main)


# -- a run that is killed ----------------------------------------------------------------


STEPS = ("rebased", "held", "polled", "contracts", "closed")


def test_reopening_has_the_steps_that_are_killed_below(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            _replace(scene, scene.enrolled)
            proof = await scene.proof(await scene.incident())
            found = await _elsewhere(scene, "reopen", evidence_ids=[proof], **STATED)
            assert found["closed"] and found["changes"] == 2 * len(STEPS)
            assert _outcome(scene) == UNDISTURBED

    anyio.run(main)


@pytest.mark.parametrize("step", range(1, 6), ids=STEPS)
@pytest.mark.parametrize("when", ["reserved", "committed", "confirmed"])
def test_a_reopening_that_is_killed_can_be_repeated(deployment, when, step) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _killed(await _scene(d), when, step)

    anyio.run(main)


@pytest.mark.parametrize("when, step", [("reserved", 1), ("committed", 3), ("reserved", 5), ("committed", 5)])
@pytest.mark.parametrize("backup", ["legacy", "enrolled"])
def test_a_reopening_that_is_killed_can_be_repeated_on_every_backend(deployment, kind, backup, when, step) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _killed(await _scene(d, kind), when, step, backup)

    anyio.run(main)


async def _killed(scene: Scene, when: str, step: int, backup: str = "enrolled") -> None:
    _replace(scene, getattr(scene, backup))
    before = await scene.call(reopen, dry_run=True)
    proof = await scene.proof(before["incident"])
    kill = {"reserved": ["after", 2 * step - 1], "committed": ["before", 2 * step], "confirmed": ["after", 2 * step]}
    assert await _elsewhere(scene, "reopen", kill[when], evidence_ids=[proof], **STATED) == {"killed": True}

    closed = step == len(STEPS) and when != "reserved"
    assert await scene.paused() is not closed
    if closed:
        await scene.refused(TransitionRefused, evidence_ids=[proof], **STATED)
    else:
        report = await scene.call(reopen, dry_run=True)
        assert report["incident"] == before["incident"], "the same evidence counts"
        assert report["missing"]["from"] <= before["missing"]["from"] < before["missing"]["to"] <= report["missing"]["to"]
        assert (await scene.call(reopen, evidence_ids=[proof], **STATED))["closed"]
    assert _outcome(scene) == UNDISTURBED
    assert await scene.read() == {HELD_LATER: False, TASK: "STALE"}


# -- races --------------------------------------------------------------------------------


@pytest.mark.parametrize("backup", ["enrolled", "legacy"])
def test_of_two_reviewers_exactly_one_closes(deployment, kind, backup) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            _replace(scene, getattr(scene, backup))
            proof = await scene.proof(await scene.incident())
            runs = [_start(scene, "reopen", evidence_ids=[proof], **STATED) for _ in range(3)]
            found = [await anyio.to_thread.run_sync(_finish, run) for run in runs]
            assert sum(run.get("closed", False) for run in found) == 1, found
            assert [action for action, _ in scene.recoveries()].count("recovery_closed") == 1
            assert (await scene.call(witness_status))["standing"] == "confirmed"
            assert _outcome(scene) == UNDISTURBED

    anyio.run(main)


@pytest.mark.parametrize("meanwhile", ["closed", "replaced"])
def test_only_the_recovery_that_was_reviewed_is_closed(deployment, monkeypatch, meanwhile) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            _replace(scene, scene.enrolled)
            given = {**STATED, "evidence_ids": [await scene.proof(await scene.incident())]}
            real = recovery._reconcile

            def reconcile(work: Any, *args: Any) -> Any:
                monkeypatch.setattr(recovery, "_reconcile", real)
                left = real(work, *args)
                if meanwhile == "closed":
                    assert reopen(scene.config, d.store, pipeline_id=PIPE, principal="rita", directory=d.directory,
                                  clock=d.clock, **given)["closed"]
                else:
                    _replace(scene, scene.enrolled, "restore")
                return left

            monkeypatch.setattr(recovery, "_reconcile", reconcile)
            with pytest.raises(TransitionRefused):
                await scene.call(reopen, **given)
            closed = [action for action, _ in scene.recoveries()].count("recovery_closed")
            assert closed == (meanwhile == "closed") and await scene.paused() is (meanwhile == "replaced")

    anyio.run(main)


def test_enrolling_twice_at_once_enrols_once(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind, enrolled=False)
            runs = [_start(scene, "enrol") for _ in range(3)]
            found = [await anyio.to_thread.run_sync(_finish, run) for run in runs]
            assert sorted(run["changed"] for run in found) == [False, False, True]
            assert scene.rows("SELECT count(*) FROM audit WHERE action='witness_enrolled'") == [(1,)]
            assert (await scene.call(witness_status))["standing"] == "confirmed"

    anyio.run(main)


def test_writers_go_on_during_a_recovery_and_are_not_lost(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            _replace(scene, scene.enrolled)
            proof = await scene.proof(await scene.incident())
            done: dict[str, Any] = {}

            async def recover() -> None:
                done.update(await scene.call(reopen, evidence_ids=[proof], **STATED))

            await scene.call(reopen, reason="looked", evidence_ids=[proof])  # from here on they agree
            async with anyio.create_task_group() as group:
                group.start_soon(recover)
                for n in range(8):
                    group.start_soon(partial(scene.act, "alice", "record_signal", "open", "contradiction",
                                             evidence_id=await d.write(f"doubt{n}", f"doubt {n}")))
            assert done["closed"], done
            assert scene.rows("SELECT count(*) FROM signals") == [(8,)]
            assert (await scene.call(witness_status))["standing"] == "confirmed"

    anyio.run(main)


# -- what is refused ------------------------------------------------------------------------


def test_whoever_is_not_entitled_learns_and_changes_nothing(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            _replace(scene, scene.enrolled)
            incident = await scene.incident()
            proof = await scene.proof(incident)
            given = {**STATED, "evidence_ids": [proof]}
            for who in ("alice", "nobody"):
                for options in (given, {"dry_run": True}):
                    refusal = await scene.refused(AccessDenied, name=who, **options)
                    assert not hasattr(refusal, "report") and incident not in str(refusal)

            refusal = await scene.refused(EvidenceRejected, **STATED)
            assert refusal.report["incident"] == incident and refusal.report["closed"] is False
            assert incident in refusal.report["cite"]
            other = await scene.proof("sidecar@" + "0" * 16, "elsewhere")
            await scene.refused(EvidenceRejected, **{**given, "evidence_ids": [other]})
            guess = await scene.proof(incident, "guess", src="agent_inferred")
            await scene.refused(EvidenceRejected, **{**given, "evidence_ids": [guess]})
            await scene.refused(EvidenceUnavailable, **{**given, "evidence_ids": ["missing"]})
            for reason in ("", "  ", "x" * 301):
                assert (await scene.refused(InvalidInput, **{**given, "reason": reason})).report["still_open"] == [
                    "reason_missing"]
            await scene.refused(InvalidInput, no_missing_holds=True, **given)
            refusal = await scene.refused(NotFound, **{**given, "holds": [(PIPE, "misspelled")]})
            assert refusal.report["still_open"] == ["hold_not_possible"]
            assert await scene.paused()
            assert (await scene.call(reopen, **given))["closed"]

    anyio.run(main)


def test_held_or_older_evidence_does_not_count(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            later = ManualClock(time.time() + 3600)
            restored = Sidecar.restore(scene.enrolled, d.project / "restored.db", clock=later)
            os.replace(restored.path, d.state.path)
            proof = await scene.proof(await scene.incident())
            refusal = await scene.refused(EvidenceRejected, evidence_ids=[proof], **STATED)
            assert "older" in str(refusal)

            _replace(scene, scene.enrolled)
            incident = await scene.incident()
            assert HELD_BEFORE in (await scene.call(reopen, dry_run=True))["scopes"][0]["held_items"]
            await scene.proof(incident, HELD_BEFORE, written_by="seed")
            await scene.refused(EvidenceUnavailable, evidence_ids=[HELD_BEFORE], **STATED)
            # Evidence that turns out to be one of the missing holds closes nothing.
            proof = await scene.proof(incident)
            report = await scene.call(reopen, reason="looked", evidence_ids=[proof], holds=[(PIPE, proof)])
            assert (report["closed"], report["still_open"]) == (False, ["evidence_unavailable"])
            assert await scene.paused()

    anyio.run(main)


def test_a_reviewer_of_one_pipeline_does_not_reopen_the_other(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            for name in ("rita", "alice"):
                d.grant(name, reviewer=name == "rita", pipelines=(PIPE, "second"))
            d.grant("rob", reviewer=True)
            scene = await _scene(d, kind)
            await d.write("theirs", "text of the other pipeline", pipeline_id="second")
            await scene.act("alice", "register", "t", [Assumption("k", "theirs")], d.clock.now() + 3600, pipeline="second")
            _replace(scene, d.state.backup(d.project / "both.db"), "restore")
            given = {**STATED, "evidence_ids": [await scene.proof(await scene.incident())]}

            refusal = await scene.refused(AccessDenied, name="rob", **given)
            assert "1 of the 2 pipelines" in str(refusal) and "second" not in str(refusal)
            report = await scene.call(reopen, **{**given, "holds": [(PIPE, HELD_LATER), ("second", "theirs")]})
            assert report["closed"] and [s["pipeline"] for s in report["scopes"]] == [PIPE, "second"]
            assert [s["holds_placed"] for s in report["scopes"]] == [[], ["theirs"]], "claim was on hold already"
            assert [s["contracts_held"] for s in report["scopes"]] == [1, 1], "alice's first task had an open hold"

            # A pipeline that only --hold names is one more the reviewer has to answer for.
            _replace(scene, scene.enrolled)
            await scene.refused(AccessDenied, name="rob", holds=[("second", "theirs")], dry_run=True)

    anyio.run(main)


def test_several_principal_scopes_are_reopened_with_a_directory_that_knows_all(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            other = Scope("other", PIPE, "rita")
            d.directory.grant("other", Principal("rita", "rita", None, frozenset({"verify"})))
            theirs = Consistency.open(d.state.path, store=d.store, directory=d.directory, scope=other, clock=d.clock)
            theirs.transition("open", 0, "measured wrong", to="quarantined")
            backup = d.state.backup(d.project / "both.db")
            theirs.transition("basis", 0, "measured wrong", to="quarantined")
            _replace(scene, backup)
            place = ("--cwd", str(d.project), "--principal", "rita", "--pipeline", PIPE)
            code, out = _json(d, "knowledge", "reopen", *place, "--dry-run")
            assert (code, out["error"]) == (2, "access_denied") and set(out) == {"error", "message"}
            assert "1 belong to other principal scopes" in out["message"] and "in Python" in out["message"]
            d.grant("bert", reviewer=True, pipelines=("elsewhere",))
            refusal = await scene.refused(AccessDenied, name="bert", pipeline_id="elsewhere", dry_run=True)
            assert "1 belong to other" in str(refusal)

            # As documented: in step first, then the holds of the other scope, then everything.
            given = {"reason": "looked", "evidence_ids": [await scene.proof(await scene.incident())]}
            assert (await scene.call(reopen, **given))["still_open"] == ["missing_holds_not_stated"]
            theirs = Consistency.open(d.state.path, store=d.store, directory=d.directory, scope=other, clock=d.clock)
            theirs.transition("basis", 0, "stated as missing", to="quarantined")
            report = await scene.call(reopen, no_missing_holds=True, **given)
            assert report["closed"] and [s["principal_scope"] for s in report["scopes"]] == ["other", "team"]
            assert report["scopes"][0]["held_items"] == ["basis", "open"]

    anyio.run(main)


def test_a_report_names_only_what_the_reviewer_may_see(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            await d.write("private", "text that was inferred", src="agent_inferred")
            await scene.act("alice", "register", "t", [Assumption("k", "private")], d.clock.now() + 3600)
            await scene.act("rita", "transition", HELD_LATER, 1, "final", to="retired")
            _replace(scene, d.state.backup(d.project / "now.db"), "restore")
            await d.write("private", "text that was inferred anew", src="agent_inferred")
            d.grant("rita", reviewer=True, access_filter=AccessFilter(allowed_src=frozenset({"tool_result"})))
            d.grant("root", reviewer=True)
            given = {"reason": "looked", "evidence_ids": [await scene.proof(await scene.incident())]}
            first = await scene.call(reopen, name="root", holds=[(PIPE, "private")], **given)
            assert first["closed"]
            (all_of_it,) = first["scopes"]
            assert (all_of_it["held_items"], all_of_it["holds_placed"], all_of_it["drifted"]) == (
                [HELD_LATER, HELD_BEFORE, "private"], ["private"], ["other", "private"])

            _replace(scene, d.state.backup(d.project / "again.db"), "restore")
            (seen,) = (await scene.call(reopen, dry_run=True))["scopes"]
            assert (seen["held_items"], seen["held_item_count"]) == ([HELD_LATER, HELD_BEFORE], 3)
            assert "private" not in json.dumps(seen)

    anyio.run(main)


def test_what_this_run_did_is_counted_but_not_named_to_who_may_not_see_it(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            _replace(scene, scene.enrolled)
            real = recovery._visible
            monkeypatch.setattr(recovery, "_visible", lambda work, grant, pipeline, ids: [
                i for i in real(work, grant, pipeline, ids) if i != HELD_LATER and i != "other"])
            (done,) = (await scene.close())["scopes"]
            assert (done["holds_placed"], done["holds_placed_count"]) == ([], 1)
            assert (done["drifted"], done["drifted_count"]) == ([], 1)
            assert scene.recoveries()[-1][1]["holds_placed"] == [[PIPE, HELD_LATER]], "the audit trail is complete"

    anyio.run(main)


def test_a_stated_hold_that_nobody_will_place_is_named(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            refusal = await scene.refused(TransitionRefused, dry_run=True, holds=[(PIPE, HELD_BEFORE), (PIPE, "open")])
            assert "nothing to reopen" in str(refusal) and f"{PIPE}/open" in str(refusal)
            assert 'to="quarantined"' in str(refusal) and f"{PIPE}/{HELD_BEFORE}" not in str(refusal)
            assert str(await scene.refused(TransitionRefused, holds=[(PIPE, HELD_BEFORE)])) == "nothing to reopen"

            _replace(scene, scene.enrolled)
            proof = await scene.proof(await scene.incident())
            real = recovery._Work.rebase

            def rebase(work: Any, seen: Any) -> None:
                monkeypatch.setattr(recovery._Work, "rebase", real)
                assert reopen(scene.config, d.store, pipeline_id=PIPE, principal="rita", directory=d.directory,
                              clock=d.clock, reason="faster", evidence_ids=[proof], no_missing_holds=True)["closed"]
                real(work, seen)

            monkeypatch.setattr(recovery._Work, "rebase", rebase)
            with pytest.raises(RevisionConflict) as caught:
                await scene.call(reopen, evidence_ids=[proof], **STATED)
            assert f"Not on hold: {PIPE}/{HELD_LATER}." in str(caught.value)
            assert (await scene.read())[HELD_LATER] is True, "nobody has placed it, so it has to be said"

    anyio.run(main)


def test_a_walk_that_starts_after_the_last_look_keeps_it_open(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            for n in range(4):
                await d.write(f"n{n}", f"step {n}")
                await d.edge(f"n{n}", f"n{n - 1}" if n else "other")
            _replace(scene, scene.enrolled)
            given = {**STATED, "evidence_ids": [await scene.proof(await scene.incident())]}
            await d.write("other", "disk is 9")
            real = recovery._reconcile

            def reconcile(work: Any, *args: Any) -> Any:
                left = real(work, *args)
                d.store.write(SubconsciousChunk(
                    chunk_id="other", layer="semantic", content="disk is 11", src="tool_result", written_by="seed",
                    pipeline_id=PIPE, base_trust=0.8, verified=True), allow_duplicate=True)
                work.guarded(d.scope("bob")).poll(limits=WalkLimits(max_nodes=1, max_depth=1))
                return left

            monkeypatch.setattr(recovery, "_reconcile", reconcile)
            report = await scene.call(reopen, **given)
            assert (report["closed"], report["still_open"]) == (False, ["impact_incomplete"]) and await scene.paused()
            monkeypatch.setattr(recovery, "_reconcile", real)
            assert (await scene.call(reopen, **given))["closed"]

    anyio.run(main)


def test_evidence_from_before_the_recovery_clears_no_task(deployment, kind) -> None:
    """E of the design: the source looks as it did, and there is evidence for that from before the backup."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            token = (await scene.act("alice", "source", "basis")).revision
            early = await d.write("early", "lag measured", source_refs=[token])
            backup = d.state.backup(d.project / "e.db")
            await scene.act("rita", "transition", "open", 0, "measured wrong", to="quarantined")
            _replace(scene, backup)
            d.clock.advance(time.time() - d.clock.now())
            await scene.close(holds=[(PIPE, "open")])
            ((contract, revision),) = scene.rows("SELECT contract_id, revision FROM contracts WHERE task=?", TASK)
            with pytest.raises(EvidenceRejected, match="older"):
                await scene.act("alice", "revalidate", contract, revision, [early])
            assert (await scene.read())[TASK] == "STALE"
            fresh = await d.write("fresh", "lag measured again", source_refs=[token])
            assert (await scene.act("alice", "revalidate", contract, revision, [fresh])).valid

    anyio.run(main)


def test_evidence_from_before_the_recovery_releases_no_hold(deployment, kind) -> None:
    """The chunk was perhaps released with it and held again since; the hold in the copy does not tell."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            token = (await scene.act("rita", "source", HELD_LATER)).revision
            old = await d.write("early", "measured again", written_by="rita", source_refs=[token])
            _replace(scene, d.state.backup(d.project / "held.db"), "restore")
            d.clock.advance(time.time() - d.clock.now())
            (pipeline,) = (await scene.close())["scopes"]
            assert pipeline["holds_placed"] == [], "it is on hold in the copy"

            with pytest.raises(EvidenceRejected, match="older"):
                await scene.act("rita", "transition", HELD_LATER, 1, "measured again", old, to="restored")
            assert (await scene.read())[HELD_LATER] is False
            new = await d.write("newer", "measured after the review", written_by="rita", source_refs=[token])
            await scene.act("rita", "transition", HELD_LATER, 1, "measured again", new, to="restored")
            assert (await scene.read())[HELD_LATER] is True

    anyio.run(main)


def test_a_new_pipeline_during_the_run_is_not_reopened_unseen(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            d.grant("alice", pipelines=(PIPE, "second"))
            scene = await _scene(d)
            _replace(scene, scene.enrolled)
            proof = await scene.proof(await scene.incident())
            await d.write("theirs", "text of the other pipeline", pipeline_id="second")
            real = recovery._reconcile

            def meanwhile(work: Any, *args: Any) -> Any:
                work.guarded(d.scope("alice", "second")).register("t", [Assumption("k", "theirs")], d.clock.now() + 60)
                return real(work, *args)

            monkeypatch.setattr(recovery, "_reconcile", meanwhile)
            report = await scene.call(reopen, evidence_ids=[proof], **STATED)
            assert (report["closed"], report["still_open"]) == (False, ["new_pipeline"]) and await scene.paused()

    anyio.run(main)


def test_the_sidecar_of_another_project_is_refused_whatever_is_said(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            raw, record = read_record(StoreWitness(d.store), scene.project)
            assert d.store.swap_sidecar_witness(scene.project, raw, raw.replace(record.sidecar_id, "sc_other"))
            for options in ({"dry_run": True}, {**STATED, "recreate_witness": True, "evidence_ids": ["open"]}):
                refusal = await scene.refused(TransitionRefused, **options)
                assert "restore the right file" in str(refusal) and refusal.report["standing"] == "wrong_identity"

    anyio.run(main)


def test_a_missing_or_new_sidecar_is_not_something_to_reopen(deployment) -> None:
    """C of the design: an empty file would report that nothing was ever held."""
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            d.state.path.unlink()
            assert await scene.paused()
            for function in (reopen, enrol, witness_status):
                with pytest.raises(StateError):
                    await scene.call(function, **({"dry_run": True} if function is reopen else {}))
            assert not d.state.path.exists()
            Sidecar(d.state.path)
            assert await scene.paused()
            await scene.refused(StateError, evidence_ids=["open"], **STATED)
            await scene.refused(StateError, enrol)

    anyio.run(main)


def test_nothing_to_reopen_and_a_change_nobody_ingested(deployment, kind) -> None:
    """D of the design: the crash was between the store and the sidecar, so nothing is restored and nothing pauses."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            await scene.refused(TransitionRefused, dry_run=True)
            await scene.refused(TransitionRefused, evidence_ids=["open"], **STATED)
            guard = _visibility(d).guard(d.scope("bob"))
            assert (await _call(d, guard.validate, OTHER)).status.value == "STALE", "the source is read again"

    anyio.run(main)


# -- what cannot be finished stays paused ---------------------------------------------------


def test_an_unfinished_walk_or_poll_keeps_it_open_and_the_next_run_goes_on(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            for n in range(6):  # a chain that rests on the changed source
                await d.write(f"n{n}", f"step {n}")
                await d.edge(f"n{n}", f"n{n - 1}" if n else "other")
            _replace(scene, scene.enrolled)
            given = {**STATED, "evidence_ids": [await scene.proof(await scene.incident())]}
            small = RecoveryLimits(walk=WalkLimits(max_nodes=1, max_depth=1), walk_passes=2)
            report = await scene.call(reopen, limits=small, **given)
            assert (report["closed"], report["still_open"]) == (False, ["impact_incomplete"])
            assert report["scopes"][0]["incomplete_walks"] == 1 and await scene.paused()
            assert (await scene.call(reopen, **given))["closed"]
            assert _outcome(scene) == UNDISTURBED

    anyio.run(main)


def test_sources_that_were_not_looked_at_keep_it_open(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            _replace(scene, scene.enrolled)
            given = {**STATED, "evidence_ids": [await scene.proof(await scene.incident())]}
            monkeypatch.setattr(recovery, "_PAGE", 1)
            report = await scene.call(reopen, limits=RecoveryLimits(max_sources=1), **given)
            assert (report["closed"], report["still_open"]) == (False, ["sources_unchecked"]) and await scene.paused()
            assert report["scopes"][0]["drifted"] == []
            report = await scene.call(reopen, **given)
            assert report["closed"] and report["scopes"][0]["drifted"] == ["other"]

    anyio.run(main)


# -- a witness that is gone or somewhere else --------------------------------------------------


@pytest.mark.parametrize("where", ["store", "file"])
def test_a_lost_witness_is_started_again_only_on_request(deployment, kind, where) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind, where)
            before = json.loads(await scene.record())["sidecar_id"]
            scene.file.unlink() if scene.file else await anyio.to_thread.run_sync(_lost, d, None, "")
            assert await scene.paused()
            incident = await scene.incident()
            given = {"reason": "looked", "evidence_ids": [await scene.proof(incident)]}
            refusal = await scene.refused(TransitionRefused, no_missing_holds=True, **given)
            assert "--recreate-witness" in str(refusal) and refusal.report["still_open"] == ["witness_missing"]
            assert scene.file is None or not scene.file.exists()

            again = {**given, "recreate_witness": True}
            kill = ["after", 1]
            assert await _elsewhere(scene, "reopen", kill, no_missing_holds=True, **again) == {"killed": True}
            assert await scene.paused() and await scene.incident() == incident
            report = await scene.call(reopen, **again)
            assert report["still_open"] == ["missing_holds_not_stated"] and report["missing"]["from"] is None
            assert (await scene.call(reopen, no_missing_holds=True, **again))["closed"]
            assert json.loads(await scene.record())["sidecar_id"] == before
            assert (await scene.call(witness_status))["standing"] == "confirmed"
            assert await scene.read() == {HELD_LATER: False, TASK: "STALE"}

    anyio.run(main)


def test_the_witness_moves_from_the_store_to_a_file_and_back(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            for n, where in enumerate(("file", "store")):
                scene.config, scene.file = _setup(d, where)
                assert await scene.paused()
                found = await scene.call(witness_status)
                # The store still has the record from before, which says nothing about this file any more.
                assert found["standing"] == ("witness_missing" if where == "file" else "wrong_identity")
                proof = await scene.proof(await scene.incident(), f"proof{n}")
                given = {"reason": "moved", "evidence_ids": [proof], "no_missing_holds": True}
                await scene.refused(TransitionRefused, **given)
                assert (await scene.call(reopen, recreate_witness=True, **given))["closed"]
                assert not await scene.paused()

    anyio.run(main)


@pytest.mark.parametrize("where", ["store", "inside", "outside"])
def test_a_moved_project_pauses_until_it_is_reopened(deployment, tmp_path, where) -> None:
    async def main() -> None:
        async with deployment() as d:
            old = d.project
            scene = await _scene(d, where="file" if where == "outside" else "store", enrolled=where != "inside")
            if where == "inside":  # a witness file that moves with the project
                scene.config = _configure(d, knowledge='access_policy = "none"\nwitness = "witness.db"')
                await scene.call(enrol)
            new = tmp_path / "moved"
            shutil.move(old, new)
            d.project, d.state = new, Sidecar(new / "state.db", clock=d.clock)
            d.store = type(d.store)(new / "ncp.db")
            scene.config = (_setup(d, "store")[0] if where == "store" else _configure(
                d, knowledge=f'access_policy = "none"\nwitness = "{scene.file or "witness.db"}"'))
            scene.file = new / "witness.db" if where == "inside" else scene.file
            assert await scene.paused()
            await scene.refused(StateError, evidence_ids=["open"], **STATED)
            bind = partial(service.bind, scene.config, d.store, pipeline_id=PIPE, principal="rita")
            with pytest.raises(TransitionRefused):
                bind()
            assert bind(replace=True) and not bind()

            found = await scene.call(witness_status)
            assert (found["standing"], found["ok"]) == ("witness_missing", False) and await scene.paused()
            before = d.state.path.read_bytes()
            with pytest.raises(StateError):  # not against the record of the old place either
                await scene.act("rita", "transition", "open", 0, "measured wrong", to="quarantined")
            assert d.state.path.read_bytes() == before

            await scene.close(recreate_witness=True, holds=[], no_missing_holds=True)
            assert await scene.read() == {HELD_LATER: False, TASK: "STALE"}
            await scene.act("rita", "transition", "open", 0, "measured wrong", to="quarantined")
            assert (await scene.call(witness_status))["standing"] == "confirmed"
            with d.state.read() as connection:
                assert read_enrolment(connection).project == scene.project

    anyio.run(main)


@pytest.mark.parametrize("behind", [False, True])
def test_a_moved_store_is_bound_whether_or_not_the_sidecar_is_in_step(deployment, behind) -> None:
    """With both restored on a new machine, nobody could reopen the sidecar if it could not be bound first."""
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            if behind:
                _replace(scene, scene.enrolled, "restore")
            with sqlite3.connect(d.store.path) as source, sqlite3.connect(d.project / "moved.db") as target:
                source.backup(target)
            d.store = type(d.store)(d.project / "moved.db")
            scene.config = _setup(d, "store")[0]
            assert await scene.paused()
            assert service.bind(scene.config, d.store, pipeline_id=PIPE, principal="rita", replace=True)
            assert await scene.paused() is behind
            if behind:
                report = await scene.close()
                assert report["missing"]["from"] and _outcome(scene) == UNDISTURBED
            assert await scene.read() == {HELD_LATER: False, TASK: "STALE"}

    anyio.run(main)


def test_the_old_place_of_a_moved_project_cannot_go_on(deployment, tmp_path) -> None:
    """The store is shared by both places. A project that was copied and not moved pauses where it came from."""
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            old = scene.config, d.project, d.state, scene.project
            new = tmp_path / "copied"
            new.mkdir()
            d.state = Sidecar(d.state.backup(new / "state.db"), clock=d.clock)
            d.project = new
            scene.config = _setup(d, "store")[0]
            assert scene.config.store_path == old[0].store_path
            assert service.bind(scene.config, d.store, pipeline_id=PIPE, principal="rita", replace=True)
            given = {"reason": "moved", "evidence_ids": [await scene.proof(await scene.incident())],
                     "recreate_witness": True, "no_missing_holds": True}
            theirs = StoreWitness(d.store).read(old[3])
            assert theirs is not None
            here = scene.config, d.project, d.state
            for kill in (["after", 1], ["before", 2], ["after", 1]):  # between the marker and the commit; twice reserved
                assert await _elsewhere(scene, "reopen", kill, **given) == {"killed": True}
                marker = StoreWitness(d.store).read(old[3])
                assert json.loads(marker) == {"moved_sidecar_id": json.loads(theirs)["sidecar_id"]}
                assert await scene.paused()
                scene.config, d.project, d.state = old[:3]
                assert await scene.paused()
                scene.config, d.project, d.state = here
            assert (await scene.call(reopen, **given))["closed"] and not await scene.paused()

            scene.config, d.project, d.state = old[:3]
            for put_back in (None, scene.enrolled, scene.legacy, "new"):
                if put_back == "new":
                    d.state.path.unlink()
                    assert service.bind(scene.config, d.store, pipeline_id=PIPE, principal="rita", create=True)
                elif put_back is not None:
                    _replace(scene, put_back)
                before = d.state.path.read_bytes()
                assert await scene.paused()
                assert (await scene.call(witness_status))["standing"] == "witness_damaged"
                await scene.refused(TransitionRefused, enrol)
                with pytest.raises(StateError, match="moved elsewhere"):
                    await scene.act("rita", "transition", "open", 0, "measured wrong", to="quarantined")
                assert d.state.path.read_bytes() == before and StoreWitness(d.store).read(old[3]) == marker

            await scene.close("again", recreate_witness=True, holds=[], no_missing_holds=True)
            assert not await scene.paused()
            scene.config, d.project, d.state = here
            assert not await scene.paused(), "NOT NOTICED: after two reviews both go on, each on its own"

    anyio.run(main)


def test_a_project_can_be_moved_back(deployment, tmp_path) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            first, away = d.project, tmp_path / "away"
            for n, (source, target) in enumerate(((first, away), (away, first), (first, away))):
                shutil.move(source, target)
                d.project, d.state = target, Sidecar(target / "state.db", clock=d.clock)
                d.store = type(d.store)(target / "ncp.db")
                scene.config = _setup(d, "store")[0]
                place = ("--cwd", str(target), "--principal", "rita", "--pipeline", PIPE)
                assert _json(d, "knowledge", "bind", *place, "--replace")[0] == 0
                code, out = _json(d, "knowledge", "witness", *place)
                assert (code, out["standing"]) == (1, "witness_damaged" if n else "witness_missing")
                assert await scene.paused()
                proof = await scene.proof(await scene.incident(), f"moved{n}")
                code, out = _json(d, "knowledge", "reopen", *place, "--reason", "moved", "--evidence", proof,
                                  "--recreate-witness", "--no-missing-holds")
                assert (code, out["closed"], out["standing"]) == (0, True, "confirmed"), out
                assert await scene.read() == {HELD_LATER: False, TASK: "STALE"}

    anyio.run(main)


def test_a_move_does_not_take_the_record_of_a_place_that_is_written_or_of_another_sidecar(
    deployment, tmp_path, monkeypatch
) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            witness, before = StoreWitness(d.store), scene.project
            d.project = tmp_path / "copied"
            d.project.mkdir()
            d.state = Sidecar(d.state.backup(d.project / "state.db"), clock=d.clock)
            scene.config = _setup(d, "store")[0]
            service.bind(scene.config, d.store, pipeline_id=PIPE, principal="rita", replace=True)
            given = {"reason": "moved", "evidence_ids": [await scene.proof(await scene.incident())],
                     "recreate_witness": True, "no_missing_holds": True}
            real, raw = StoreWitness.advance, witness.read(before)

            def written_meanwhile(self: Any, project: str, old: str | None, new: str | None) -> bool:
                return False if project == before else real(self, project, old, new)

            monkeypatch.setattr(StoreWitness, "advance", written_meanwhile)
            refusal = await scene.refused(RevisionConflict, **given)
            assert "old place" in str(refusal)
            monkeypatch.setattr(StoreWitness, "advance", real)

            other = raw.replace(json.loads(raw)["sidecar_id"], "sc_other")
            assert witness.advance(before, raw, other)
            assert (await scene.call(reopen, **given))["closed"] and witness.read(before) == other

    anyio.run(main)


@pytest.mark.parametrize("enrolled", [True, False])
@pytest.mark.parametrize("damage", ["not json", '{"sidecar_id":"sc_1"}'])
@pytest.mark.parametrize("where", ["store", "file"])
def test_a_damaged_record_is_reported_and_replaced_only_on_request(deployment, where, damage, enrolled) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d, where=where)
            raw, witness = await scene.record(), configured_witness(scene.config, d.store)
            assert witness.advance(scene.project, raw, damage)
            if not enrolled:
                _replace(scene, scene.legacy)
            assert await scene.paused()
            found = await scene.call(witness_status)
            assert (found["standing"], found["ok"], found["sequence"]["intended"]) == ("witness_damaged", False, None)
            await scene.refused(TransitionRefused, enrol)
            report = await scene.call(reopen, dry_run=True)
            assert "witness_damaged" in report["still_open"] and report["missing"] == {"from": None, "to": None}
            given = {**STATED, "evidence_ids": [await scene.proof(report["incident"])]}
            assert "--recreate-witness" in str(await scene.refused(TransitionRefused, **given))
            assert await scene.record() == damage

            kill = ["after", 1]
            assert await _elsewhere(scene, "reopen", kill, recreate_witness=True, **given) == {"killed": True}
            assert await scene.paused() and await scene.incident() == report["incident"]
            assert (await scene.call(reopen, recreate_witness=True, **given))["closed"]
            assert await scene.read() == {HELD_LATER: False, TASK: "STALE"}

    anyio.run(main)


def test_a_moved_project_with_a_damaged_record_can_be_bound_and_reopened(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            assert StoreWitness(d.store).advance(scene.project, await scene.record(), "damaged")
            with sqlite3.connect(d.store.path) as source, sqlite3.connect(d.project / "moved.db") as target:
                source.backup(target)
            d.store = type(d.store)(d.project / "moved.db")
            scene.config = _setup(d, "store")[0]
            assert service.bind(scene.config, d.store, pipeline_id=PIPE, principal="rita", replace=True)
            assert await scene.paused()
            await scene.close(recreate_witness=True, holds=[], no_missing_holds=True)
            assert not await scene.paused()

    anyio.run(main)


@pytest.mark.parametrize("made", ["not made", "by hand", "killed"])
def test_a_copy_from_before_the_enrolment_is_not_enrolled_with_a_new_file(deployment, kind, made) -> None:
    """The sidecar was enrolled in the store, and only then a file was configured. The file knows nothing of it."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            _replace(scene, scene.legacy)
            scene.config, scene.file = _setup(d, "file")
            if made == "by hand":
                FileWitness(scene.file).create()
            elif made == "killed":
                assert "error" in await _elsewhere(scene, "enrol", "link")
                assert not scene.file.exists(), "it refuses before it makes the file"
                FileWitness(scene.file).create()
            assert await scene.paused()
            assert "--recreate-witness" in str(await scene.refused(TransitionRefused, enrol))
            assert scene.file.exists() is (made != "not made") and await scene.paused()

            report = await scene.call(reopen, dry_run=True)
            assert "witness_missing" in report["still_open"] and "missing_holds_not_stated" in report["still_open"]
            given = {**STATED, "evidence_ids": [await scene.proof(report["incident"])]}
            await scene.refused(TransitionRefused, **given)
            assert (await scene.call(reopen, recreate_witness=True, **given))["closed"]
            assert await scene.read() == {HELD_LATER: False, TASK: "STALE"}
            assert (await scene.call(witness_status))["standing"] == "confirmed"

    anyio.run(main)


@pytest.mark.parametrize("where", ["store", "file"])
def test_a_copy_from_before_the_enrolment_is_not_written(deployment, kind, where) -> None:
    """It would publish what a hold that it lacks forbids."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind, where)
            _replace(scene, scene.legacy)
            tokens = {"open": (await scene.act("alice", "source", "open")).revision}
            before, record = d.state.path.read_bytes(), await scene.record()
            for attempt in (
                partial(scene.act, "alice", "fork", tokens, name="b"),
                partial(scene.act, "rita", "transition", "open", 0, "measured wrong", to="quarantined"),
            ):
                with pytest.raises(StateError, match="enrolment_missing"):
                    await attempt()
            assert (d.state.path.read_bytes(), await scene.record()) == (before, record)
            if where == "file":  # a witness that cannot be asked allows nothing either
                scene.file.write_bytes(b"not a database")
                with pytest.raises(StateError):
                    await scene.act("rita", "transition", "open", 0, "measured wrong", to="quarantined")
                assert d.state.path.read_bytes() == before

    anyio.run(main)


@pytest.mark.parametrize("enrolled, swapped", [(False, False), (True, False), (True, True)],
                         ids=["before enrolment", "older copy", "older copy during the merge"])
def test_an_approval_in_an_older_copy_publishes_nothing(deployment, monkeypatch, kind, enrolled, swapped) -> None:
    """A merge writes to the store before its first audit row, so it has to be compared before that."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind, enrolled=enrolled)
            token = (await scene.act("alice", "source", "open")).revision
            branch = await scene.act("alice", "fork", {"open": token}, name="b")
            entry = BranchEntry("e1", "published by a branch", evidence_ids=("open",))
            await scene.act("alice", "put_entry", branch.branch_id, branch.revision, entry)
            proposal = await scene.act("alice", "propose_merge", branch.branch_id, {"open": token})
            approval = await scene.act("rita", "approve", proposal.proposal_id, proposal.digest, "checked")
            copy = d.state.backup(d.project / "approved.db")
            if not enrolled:
                await scene.call(enrol)
            await scene.act("rita", "transition", HELD_BEFORE, 1, "final", to="retired")
            if swapped:
                claim = Branches._claim

                def then_swapped(self: Branches, *args: Any) -> Any:
                    done = claim(self, *args)
                    _replace(scene, copy)
                    return done

                monkeypatch.setattr(Branches, "_claim", then_swapped)
            else:
                _replace(scene, copy)
            for request in ("r1",) if swapped else ("r1", "r2"):  # the first one has not used it up
                with pytest.raises(StateError, match="older_copy" if enrolled else "enrolment_missing"):
                    await scene.act("alice", "apply", approval.approval_id, request)
            # What a branch publishes is derived from its evidence.
            assert await d.raw("get_chunk_edges", ["open"], direction="both") == []

    anyio.run(main)


class Without:
    """A store of somebody else, from before there were witness records. ``fails`` is how it says so, or what else fails."""

    def __init__(self, store: Any, fails: Exception | None) -> None:
        self._inner, self._fails = store, fails

    def __getattr__(self, name: str) -> Any:
        if "sidecar_witness" not in name:
            return getattr(self._inner, name)
        if self._fails is None:
            raise AttributeError(name)

        def call(*args: Any) -> Any:
            raise self._fails

        return call


@pytest.mark.parametrize("fails", [None, NotImplementedError("not here")], ids=["missing", "not implemented"])
def test_a_store_that_cannot_keep_a_record_has_none(deployment, fails) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d, enrolled=False)
            whole, d.store = d.store, Without(d.store, fails)
            await scene.act("rita", "transition", "open", 0, "measured wrong", to="quarantined")
            before = d.state.path.read_bytes()
            for function in (enrol, witness_status):
                with pytest.raises(StateError, match=r"\[knowledge\] witness"):
                    await scene.call(function)
            assert d.state.path.read_bytes() == before

            scene.config, scene.file = _setup(d, "file")
            assert (await scene.call(enrol))["changed"]
            await scene.act("rita", "transition", "open", 1, "final", to="retired")
            before = d.state.path.read_bytes()
            scene.config, scene.file = _setup(d, "store")  # enrolled now, and this store cannot confirm anything
            with pytest.raises(StateError):
                await scene.act("rita", "transition", "other", 0, "measured wrong", to="quarantined")
            assert d.state.path.read_bytes() == before
            d.store = whole

    anyio.run(main)


@pytest.mark.parametrize("fails", [
    ConnectionError("down"), AttributeError("a bug in there"), NCPStoreUnavailableError("down")], ids=repr)
def test_a_store_that_fails_may_have_a_record(deployment, fails) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d, enrolled=False)
            d.store = Without(d.store, fails)
            before = d.state.path.read_bytes()
            with pytest.raises(StateError):
                await scene.act("rita", "transition", "open", 0, "measured wrong", to="quarantined")
            scene.config, scene.file = _setup(d, "file")
            with pytest.raises(StateError):
                await scene.call(enrol)
            assert d.state.path.read_bytes() == before and not scene.file.exists()

    anyio.run(main)


def test_an_async_store_without_its_bridge_is_not_taken_for_one_without_records() -> None:
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    async def answer() -> str:
        return "{}"

    class Coroutines:
        def get_sidecar_witness(self, project: str) -> Any:
            return waiting

    waiting = answer()
    for store, says in ((object.__new__(AsyncPgvectorStore), "AsyncStoreBridge"), (Coroutines(), "async")):
        with pytest.raises(StateError, match=says) as caught:
            require_no_record(StoreWitness(store), ["p"])
        assert not isinstance(caught.value, RecordsUnsupported)
    waiting.close()


def test_a_copy_that_was_never_bound_can_be_bound_and_reopened(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            unbound = d.state.backup(d.project / "unbound.db")
            scene = await _scene(d)
            _replace(scene, unbound)
            for replace in (False, True):  # then, bound but still without its enrolment, once more to a moved store
                assert service.bind(scene.config, d.store, pipeline_id=PIPE, principal="rita", replace=replace)
                assert (await scene.call(witness_status))["standing"] == "enrolment_missing" and await scene.paused()
                if not replace:
                    _snapshot_store(d, "moved.db")
                    d.store = type(d.store)(d.project / "moved.db")
                    scene.config = _setup(d, "store")[0]
            await scene.close()
            assert (await scene.read())[HELD_LATER] is False

    anyio.run(main)


# -- the files on the disk --------------------------------------------------------------------------


HOT = """
import os, sqlite3, sys
c = sqlite3.connect(sys.argv[1], isolation_level=None)
c.execute("PRAGMA cache_size=1")
c.execute("BEGIN IMMEDIATE")
c.execute("UPDATE quarantines SET reason=reason")
c.execute("INSERT INTO audit SELECT NULL, principal_scope, pipeline_id, at, actor, action, entity_kind, entity_id,"
          " from_state, to_state, reason, evidence_id, detail_json FROM audit WHERE seq=1")
c.execute("CREATE TABLE junk (a)")
c.executemany("INSERT INTO junk VALUES (?)", [("x" * 3000,)] * 200)
os._exit(9)
"""


def _killed_in_a_commit(path: Path) -> Path:
    assert subprocess.run([sys.executable, "-c", HOT, str(path)]).returncode == 9
    journal = path.with_name(f"{path.name}-journal")
    assert journal.exists()
    return journal


def _documented(heading: str) -> str:
    """The first commands of the guide under a heading."""
    guide = (Path(__file__).parents[2] / "docs/integration/README.md").read_text()
    return textwrap.dedent(guide.split(f"\n{heading}\n", 1)[1].split("```bash\n", 1)[1].split("```", 1)[0])


@pytest.mark.parametrize("enrolled", [True, False])
def test_the_documented_restore_leaves_no_journal_to_undo_it(deployment, enrolled) -> None:
    async def main() -> None:
        async with deployment() as d:
            place = d.project / ".ncp" / "consistency.db"
            scene = await _scene(d, enrolled=enrolled)
            os.replace(scene.enrolled, d.project / "backup.db")
            place.parent.mkdir(exist_ok=True)
            os.replace(d.state.path, place)
            _killed_in_a_commit(place)
            done = subprocess.run(
                ["bash", "-e", "-c", _documented("### Reopen")], cwd=d.project, capture_output=True, text=True,
                env={**os.environ, "PATH": f"{Path(sys.executable).parent}{os.pathsep}{os.environ['PATH']}",
                     "PYTHONPATH": str(Path(__file__).parents[2])})
            assert done.returncode == 0, done.stderr
            d.state = Sidecar(place, clock=d.clock, create=False)
            with d.state.read() as connection:
                assert recovery_pending(connection) is not None
            assert await scene.paused()

            (old,) = [p for p in d.project.rglob("consistency.db") if p != place]
            assert old.with_name("consistency.db-journal").exists(), "both are kept"
            kept = Sidecar(old, clock=d.clock, create=False)
            assert HELD_LATER in kept.held_ids(d.scope()), "the old file still tells which holds there were"

    anyio.run(main)


def test_a_command_that_only_reads_names_what_to_do_about_a_killed_writer(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            journal = _killed_in_a_commit(d.state.path)
            for function, options in ((witness_status, {}), (reopen, {"dry_run": True})):
                with pytest.raises(StateError, match="ncp knowledge status") as caught:
                    await scene.call(function, **options)
                assert journal.name in str(caught.value) and "readonly" not in str(caught.value)
            assert not await scene.paused() and not journal.exists(), "a protected read is such an opening"
            assert (await scene.call(witness_status))["ok"]

    anyio.run(main)


# -- limits, asserted as they are ------------------------------------------------------------------


def _snapshot_store(d: Any, name: str) -> Path:
    with sqlite3.connect(d.store.path) as source, sqlite3.connect(d.project / name) as target:
        source.backup(target)
    return d.project / name


def _restore_store(d: Any, copy: Path) -> None:
    with sqlite3.connect(copy) as source, sqlite3.connect(d.store.path) as target:
        source.backup(target)


@pytest.mark.parametrize("where", ["store", "file"])
def test_control_store_and_sidecar_restored_to_one_moment(deployment, where) -> None:
    """G: only a witness that is not restored with them can tell."""
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d, where=where, enrolled=False)
            await scene.call(enrol)
            await d.write("basis", "lag is 7, as it was thought to be")
            sidecar, store = d.state.backup(d.project / "g.db"), _snapshot_store(d, "g-store.db")
            await scene.act("rita", "transition", "open", 0, "measured wrong", to="quarantined")
            _replace(scene, sidecar)
            _restore_store(d, store)
            if where == "file":
                assert await scene.paused()
                assert (await scene.call(witness_status))["standing"] == "older_copy"
                return
            assert not await scene.paused()
            assert (await scene.call(witness_status))["ok"]
            seen = await _call(d, _visibility(d).resolve, d.scope(), ["open"])
            assert "open" in seen.records, "NOT DETECTED: it was on hold"

    anyio.run(main)


@pytest.mark.parametrize("where", ["store", "file"])
def test_control_only_the_store_was_restored(deployment, where) -> None:
    """F: the sidecar is newer than a witness in that store. With a witness elsewhere nothing looks wrong."""
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d, where=where)
            store = _snapshot_store(d, "f-store.db")
            await d.write("open", "kafka partitions CORRECTED")
            await scene.act("rita", "transition", "other", 0, "measured wrong", to="quarantined")
            _restore_store(d, store)
            if where == "file":
                assert not await scene.paused()
                guard = _visibility(d, witness=FileWitness(scene.file)).guard(d.scope())
                context = await _read(d, api.get_context, agent=_agent(), query_text="kafka", config=_config(d),
                                      k=4, diversity_limit=9, guard=guard)
                assert "OPENLY" in context, "NOT DETECTED: the text from before the correction"
                assert "SECRET" not in context
                return
            assert await scene.paused()
            report = await scene.call(reopen, dry_run=True)
            assert (report["standing"], report["missing"]) == ("ahead", None), "the sidecar itself lacks nothing"
            await scene.close(holds=[])
            assert not await scene.paused()

    anyio.run(main)


# -- the other interfaces -----------------------------------------------------------------------------


def _json(d: Any, *args: str, group: Any = cli) -> tuple[int, Any]:
    result = CliRunner().invoke(group, list(args))
    try:
        return result.exit_code, json.loads(result.stdout)
    except ValueError:
        return result.exit_code, result.output


def test_the_command_line_from_enrolment_to_reopening(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind, enrolled=False)
            where = ("--cwd", str(d.project), "--pipeline", PIPE, "--principal")

            async def run(command: str, *args: str, name: str = "rita") -> tuple[int, Any]:
                return await anyio.to_thread.run_sync(partial(_json, d, "knowledge", command, *where, name, *args))

            code, out = await run("witness")
            assert (code, out["standing"], out["enrolled"]) == (0, "legacy", False)
            code, out = await run("witness", "--create", name="alice")
            assert (code, out["error"]) == (2, "access_denied")
            code, out = await run("witness", "--create")
            assert (code, out["changed"], out["standing"]) == (0, True, "confirmed")
            code, out = await run("reopen", "--dry-run")
            assert (code, out["error"], out["closed"]) == (2, "transition_refused", False)
            backup = d.state.backup(d.project / "cli.db")
            await scene.act("rita", "transition", "open", 0, "measured wrong", to="quarantined")
            _replace(scene, backup, "restore")

            server = Server(d)
            assert await server("ncp_knowledge_status", pipeline_id=PIPE) == UNAVAILABLE
            assert await run("status") == (1, UNAVAILABLE)
            code, out = await run("witness")
            assert (code, out["ok"], out["recovery"]["reason"]) == (1, False, "restored from a backup")
            code, dry = await run("reopen", "--dry-run")
            assert code == 1 and dry["still_open"][0] == "reason_missing" and dry["closed"] is False
            code, out = await run("reopen", "--dry-run", name="alice")
            assert code == 2 and set(out) == {"error", "message"}
            code, out = await run("reopen", "--reason", "looked")
            assert (code, out["error"], out["incident"]) == (2, "evidence_rejected", dry["incident"])
            proof = await scene.proof(dry["incident"])
            given = ("--reason", "looked", "--evidence", proof)
            code, out = await run("reopen", *given)
            assert (code, out["still_open"]) == (1, ["missing_holds_not_stated"])
            code, out = await run("reopen", *given, "--no-missing-holds", "--hold", PIPE, "open")
            assert (code, out["error"]) == (2, "invalid_input")
            code, out = await run("reopen", *given, "--hold", PIPE, "open")
            assert (code, out["closed"], out["scopes"][0]["holds_placed"]) == (0, True, ["open"])
            code, out = await run("reopen", *given, "--hold", PIPE, "open")
            assert (code, out["error"], out["message"]) == (2, "transition_refused", "nothing to reopen")
            assert (await server("ncp_knowledge_status", pipeline_id=PIPE))["available"]

    anyio.run(main)


@pytest.mark.parametrize("fails", ["opening", "asking"])
def test_a_store_that_cannot_be_reached_is_a_refusal_without_its_address(deployment, monkeypatch, fails) -> None:
    async def main() -> None:
        async with deployment() as d:
            await _scene(d)

            def broken(*args: Any, **kwargs: Any) -> Any:
                raise NCPStoreUnavailableError("pgvector store unavailable at postgresql://u:SECRETPW@db.internal/ncp")

            if fails == "opening":
                monkeypatch.setattr("ncp.cli.create_store", broken)
            else:
                monkeypatch.setattr(type(d.store), "get_sidecar_witness", broken)
            place = ("--cwd", str(d.project), "--principal", "rita", "--pipeline", PIPE)
            for command in (("witness",), ("witness", "--create"), ("reopen", "--dry-run"), ("reopen",)):
                code, out = _json(d, "knowledge", *command, *place)
                assert (code, out["error"]) == (2, "store_unavailable"), out
                assert "SECRETPW" not in json.dumps(out) and "db.internal" not in json.dumps(out)

    anyio.run(main)


def test_help_and_switched_off_projects(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            for command, options in (("witness", ("--create",)), ("reopen", (
                    "--reason", "--evidence", "--hold", "--no-missing-holds", "--recreate-witness", "--dry-run"))):
                code, text = _json(d, "knowledge", command, "--help")
                assert code == 0 and all(option in text for option in options)
                _configure(d, enabled=False)
                code, text = _json(d, "knowledge", command, "--cwd", str(d.project), "--pipeline", PIPE,
                                   "--principal", "rita")
                assert code == 2 and "not enabled" in text
            with pytest.raises(InvalidInput):
                enrol(load_config(cwd=d.project), d.store, pipeline_id=PIPE, principal="rita")

    anyio.run(main)


@pytest.mark.parametrize("where", ["store", "file"])
def test_operator_commands_write_to_an_enrolled_sidecar_with_its_project(deployment, where) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d, where=where)
            state = ("--state", str(d.state.path), "--scope", "team", "--pipeline", PIPE)
            for command in ("pause", "resume"):
                args = (command, *state, "--reason", "deploy")
                before = d.state.path.read_bytes()
                code, out = _json(d, *args, group=operator_cli)
                assert (code, out["error"]) == (2, "state_error") and "--project" in out["message"]
                assert d.state.path.read_bytes() == before
                code, out = _json(d, *args, "--project", str(d.project), group=operator_cli)
                assert (code, out["paused"]) == (0, command == "pause")
            code, out = _json(d, "maintain", "--apply", *state, "--project", str(d.project), "--principal", "rita",
                              "--no-access-filters", group=operator_cli)
            assert (code, out["status"]) == (0, "completed"), out
            assert (await scene.call(witness_status))["standing"] == "confirmed" and not await scene.paused()

    anyio.run(main)


def test_the_configured_witness_is_the_one_that_guards_use(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d, where="file")
            guard = KnowledgeService(scene.config, d.store).guard(PIPE, "alice")
            assert "open" in guard.resolve(["open"]).records
            kept = scene.file.with_suffix(".kept")
            scene.file.rename(kept)
            with pytest.raises(VisibilityUnavailable):
                guard.resolve(["open"])
            kept.rename(scene.file)
            assert "open" in guard.resolve(["open"]).records
            with pytest.raises(ValueError, match="witness"):
                _configure(d, knowledge='access_policy = "none"\nwitness = ""')
            plain = _configure(d)
            assert plain.knowledge.witness == "store"

    anyio.run(main)


def test_a_recovery_that_is_closed_leaves_both_rows(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            _replace(scene, scene.enrolled, "restore")
            report = await scene.close()
            assert [action for action, _ in scene.recoveries()] == ["recovery_pending"] * 2 + ["recovery_closed"]
            ((actor, reason, evidence, detail),) = scene.rows(
                "SELECT actor, reason, evidence_id, detail_json FROM audit WHERE action='recovery_closed'")
            assert (actor, reason, evidence) == ("rita", STATED["reason"], "proof")
            assert json.loads(detail)["incident"] == report["incident"]
            held = scene.rows("SELECT reason, evidence_id, actor FROM quarantines WHERE item_id=?", HELD_LATER)
            assert held == [(f"stated as missing in {report['incident']}", "proof", "rita")]
            with d.state.read() as connection:
                assert recovery_pending(connection) is None

    anyio.run(main)


# -- approvals of branches ----------------------------------------------------------------

TEXTS = {"a": "slow database writes cause the lag", "b": "skewed partition keys overload a few consumers"}


def _bridged(d: Any) -> Any:
    return AsyncStoreBridge(d.store) if d.is_async else d.store


def _apply_here(
    config: Any, store: Any, *, pipeline_id: str, principal: str, approval_id: str, request_id: str,
) -> dict[str, Any]:
    """``apply`` as a new process makes it."""
    store = AsyncStoreBridge(store) if hasattr(store, "async_get_chunk_records_by_ids") else store
    guarded = Consistency.open(
        config.project_root / config.knowledge.sidecar, store=store, directory=knowledge_directory(config),
        scope=Scope("team", pipeline_id, principal), config=config, witness=configured_witness(config, store))
    return guarded.apply(approval_id, request_id).to_dict()


async def _apply(
    scene: Scene, approval_id: str, request_id: str = "r1", *, kill: Any = None, who: str = "alice",
) -> dict[str, Any]:
    return await _elsewhere(scene, "apply", kill, principal=who, approval_id=approval_id, request_id=request_id)


async def _as(scene: Scene, scope: Scope, method: str, *args: Any, **kwargs: Any) -> Any:
    """Like ``Scene.act``, in any principal scope."""
    guarded: Any = await AsyncConsistency.open(
        scene.d.state.path, store=scene.d.store, directory=scene.d.directory, clock=scene.d.clock, scope=scope,
        witness=configured_witness(scene.config, _bridged(scene.d)))
    return await getattr(guarded, method)(*args, **kwargs)


async def _approve(scene: Scene, proposal: Any, scope: Scope | None = None) -> Any:
    return await _as(scene, scope or scene.d.scope("rita"), "approve", proposal.proposal_id, proposal.digest, "checked")


async def _proposed(
    scene: Scene, *keys: str, scope: Scope | None = None, replaces: str | None = None,
) -> tuple[Any, str]:
    """An approvable proposal of one entry per key, and its branch. The first entry may replace a source."""
    d, scope = scene.d, scope or scene.d.scope("alice")
    base = {}
    if replaces:
        await d.write(replaces, f"{replaces} is not known")
        base[replaces] = (await _as(scene, scope, "source", replaces)).revision
    branch = await _as(scene, scope, "fork", base, name="-".join(keys))
    for revision, key in enumerate(keys, start=1):
        evidence = await d.write(f"ev_{scope.principal_scope}_{scope.pipeline_id}_{key}", f"measured {key}",
                                 pipeline_id=scope.pipeline_id)
        await _as(scene, scope, "put_entry", branch.branch_id, revision, BranchEntry(
            key, TEXTS[key], evidence_ids=(evidence,), base_source_id=replaces if revision == 1 else None))
    proposal = await _as(scene, scope, "propose_merge", branch.branch_id, base)
    assert proposal.status == "pending", proposal.conflicts
    return proposal, branch.branch_id


def _stored(d: Any) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    """Every chunk and edge in the store, asked for directly."""
    chunks = "SELECT chunk_id, content FROM {}chunks ORDER BY 1"
    edges = "SELECT src_chunk_id, dst_chunk_id, edge_type FROM {}chunk_edges ORDER BY 1, 2, 3"
    if not hasattr(d.store, "dsn"):
        connection = sqlite3.connect(d.store.path)
        try:
            return tuple(connection.execute(sql.format("")).fetchall() for sql in (chunks, edges))  # type: ignore
        finally:
            connection.close()
    import psycopg

    with psycopg.connect(d.store.dsn) as connection:
        return tuple(  # type: ignore
            connection.execute(sql.format(f"{d.store.schema}.t_")).fetchall() for sql in (chunks, edges))


def _copies(d: Any) -> list[int]:
    """How often each text of an entry is stored."""
    contents = [content for _, content in _stored(d)[0]]
    return [contents.count(text) for text in TEXTS.values()]


def _left(scene: Scene) -> tuple[Any, ...]:
    """What a refused ``apply`` has to leave as it was."""
    return (_stored(scene.d), scene.rows("SELECT * FROM proposals ORDER BY proposal_id"),
            scene.rows("SELECT * FROM audit ORDER BY seq"))


async def _withdrawn(scene: Scene, approval_id: str, proposal: Any, request_id: str = "r1") -> None:
    """The old id gets a plain refusal, in a new process, and nothing is written."""
    before = _left(scene)
    found = await _apply(scene, approval_id, request_id)
    assert found.get("error") == "transition_refused", found
    for part in ("withdrawn", "approve", proposal.proposal_id, "new approval id"):
        assert part in found["message"], found
    assert _left(scene) == before


async def _refused_apply(scene: Scene, approval_id: str, request_id: str = "r1") -> None:
    """Refused one way or another: an older file may never have heard of this id."""
    before = _left(scene)
    found = await _apply(scene, approval_id, request_id)
    assert found.get("error") in ("transition_refused", "not_found"), found
    assert _left(scene) == before


@pytest.mark.parametrize("how, enrolled", [("restore", False), ("restore", True), ("copy", True)],
                         ids=["restored-legacy", "restored", "copied"])
def test_an_approval_from_before_a_recovery_publishes_nothing(deployment, kind, how, enrolled) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind, enrolled=enrolled)
            proposal, branch = await _proposed(scene, "a")
            old = await _approve(scene, proposal)
            backup = d.state.backup(d.project / "approved.db")
            await scene.act("alice", "abandon", branch, 2, "wrong idea")
            _replace(scene, backup, how)
            assert await scene.paused()
            d.clock.advance(60)
            await scene.close()
            assert d.clock.now() < old.expires_at
            await _withdrawn(scene, old.approval_id, proposal)
            await _withdrawn(scene, old.approval_id, proposal, "r2")

            fresh = await _approve(scene, proposal)
            assert fresh.approval_id != old.approval_id
            await _withdrawn(scene, old.approval_id, proposal)
            done = await _apply(scene, fresh.approval_id)
            assert (done["status"], done["replayed"]) == ("applied", False), done
            again = await _apply(scene, fresh.approval_id)
            assert (again["status"], again["replayed"]) == ("applied", True), again
            assert _copies(d) == [1, 0]
            await _withdrawn(scene, old.approval_id, proposal)

    anyio.run(main)


def test_every_recovery_withdraws_the_approvals_again(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            proposal, _ = await _proposed(scene, "a")
            first = await _approve(scene, proposal)
            backups = [d.state.backup(d.project / "first.db")]

            async def recover(backup: Path, proof: str) -> None:
                _replace(scene, backup, "restore")
                await scene.close(proof)

            await recover(backups[0], "proof1")
            second = await _approve(scene, proposal)
            await recover(d.state.backup(d.project / "second.db"), "proof2")
            await _withdrawn(scene, first.approval_id, proposal)
            await _withdrawn(scene, second.approval_id, proposal)
            third = await _approve(scene, proposal)
            assert len({first.approval_id, second.approval_id, third.approval_id}) == 3

            await recover(backups[0], "proof3")  # the first backup once more
            await _withdrawn(scene, first.approval_id, proposal)
            for stale in (second, third):
                await _refused_apply(scene, stale.approval_id)
            last = await _approve(scene, proposal)
            assert (await _apply(scene, last.approval_id))["status"] == "applied"
            assert _copies(d) == [1, 0]
            for stale in (first, second, third):
                await _refused_apply(scene, stale.approval_id)

    anyio.run(main)


@pytest.mark.parametrize("backup_when, then", [("interrupted", "nothing"), ("approved", "killed"),
                                               ("approved", "applied")])
def test_a_merge_that_began_before_a_recovery_is_published_once(deployment, kind, backup_when, then) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            proposal, _ = await _proposed(scene, "a", "b", replaces="cause")
            old = await _approve(scene, proposal)
            if backup_when == "interrupted":
                assert await _apply(scene, old.approval_id, kill="written") == {"killed": True}
            backup = d.state.backup(d.project / "merge.db")
            if then == "killed":
                assert await _apply(scene, old.approval_id, kill="written") == {"killed": True}
            elif then == "applied":
                assert (await _apply(scene, old.approval_id))["status"] == "applied"
            published = [1, 1] if then == "applied" else [1, 0]
            assert _copies(d) == published
            _replace(scene, backup, "restore")
            await scene.close()

            await _withdrawn(scene, old.approval_id, proposal, "r2" if backup_when == "approved" else "r1")
            fresh = await _approve(scene, proposal)
            if backup_when == "approved":  # the restored file does not know the request id
                before = _left(scene)
                found = await _apply(scene, fresh.approval_id, "r2")
                assert found.get("error") == "change_conflict" and "request r1 " in found["message"], found
                assert "apply it with that request id" in found["message"]
                assert _left(scene) == before and _copies(d) == published
            done = await _apply(scene, fresh.approval_id)
            assert done["status"] == "applied", done
            assert _copies(d) == [1, 1]
            assert (await _apply(scene, fresh.approval_id))["replayed"] and _copies(d) == [1, 1]

    anyio.run(main)


@pytest.mark.parametrize("approved_again", [False, True], ids=["withdrawn", "approved-again"])
@pytest.mark.parametrize("when", ["before_the_claim", "before_the_write", "after_the_first_write"])
def test_an_apply_under_way_writes_nothing_after_a_recovery(
    deployment, kind, monkeypatch, when, approved_again
) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            proposal, _ = await _proposed(scene, "a", "b")
            old = await _approve(scene, proposal)
            backup = d.state.backup(d.project / "approved.db")
            fresh: list[Any] = []
            done: list[tuple[Any, ...]] = []

            async def recover() -> None:
                _replace(scene, backup, "restore")
                await scene.close()
                if approved_again:
                    fresh.append(await _approve(scene, proposal))

            def meanwhile() -> None:
                if not done:
                    done.append(())
                    anyio.from_thread.run(recover)
                    done[0] = _stored(d)

            def apply() -> None:
                store = _bridged(d)
                guarded = Consistency.open(
                    d.state.path, store=store, directory=d.directory, scope=d.scope("alice"), clock=d.clock,
                    witness=configured_witness(scene.config, store))
                owner, name = {
                    "before_the_claim": (guarded.branches, "_claim"),
                    "before_the_write": (guarded.branches, "_evidence"),
                    "after_the_first_write": (api, "write_memory"),
                }[when]
                real = getattr(owner, name)

                def watched(*args: Any, **kwargs: Any) -> Any:
                    if when == "before_the_claim":
                        meanwhile()
                        return real(*args, **kwargs)
                    found = real(*args, **kwargs)
                    meanwhile()
                    return found

                with monkeypatch.context() as patch:
                    patch.setattr(owner, name, watched)
                    guarded.apply(old.approval_id, "r1")

            with pytest.raises(TransitionRefused, match="withdrawn"):
                await anyio.to_thread.run_sync(apply)
            assert _stored(d) == done[0], "nothing is written once the recovery is closed"
            assert _copies(d) == ([1, 0] if when == "after_the_first_write" else [0, 0])

            approval = fresh[0] if fresh else await _approve(scene, proposal)
            assert (await _apply(scene, approval.approval_id))["status"] == "applied"
            assert _copies(d) == [1, 1]

    anyio.run(main)


def test_a_merge_left_applying_can_be_abandoned_after_a_recovery(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            proposal, branch = await _proposed(scene, "a", "b")
            old = await _approve(scene, proposal)
            assert await _apply(scene, old.approval_id, kill="written") == {"killed": True}
            _replace(scene, d.state.backup(d.project / "applying.db"), "restore")
            await scene.close()
            await scene.act("alice", "abandon", branch, 3, "wrong idea")
            assert scene.rows("SELECT status FROM proposals") == [("stale",)]
            await _withdrawn(scene, old.approval_id, proposal)
            assert _copies(d) == [1, 0]

    anyio.run(main)


def test_a_recovery_withdraws_the_approvals_of_every_scope(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            for name in ("rita", "alice"):
                d.grant(name, reviewer=name == "rita", pipelines=(PIPE, "second"))
            scene = await _scene(d, kind)
            for name in ("rita", "alice"):
                d.directory.grant("other", Principal(
                    name, name, None, frozenset({"verify"} if name == "rita" else ())))
            scopes = [d.scope(), d.scope(pipeline="second"), Scope("other", PIPE, "alice")]
            waiting = []
            for scope in scopes:
                proposal, _ = await _proposed(scene, "a", scope=scope)
                reviewer = Scope(scope.principal_scope, scope.pipeline_id, "rita")
                waiting.append((scope, reviewer, proposal, await _approve(scene, proposal, reviewer)))
            applied, _ = await _proposed(scene, "b")
            used = await _approve(scene, applied)
            assert (await _apply(scene, used.approval_id, "done"))["status"] == "applied"
            _replace(scene, d.state.backup(d.project / "all.db"), "restore")
            report = await scene.close()

            for scope, reviewer, _, approval in waiting:
                for who in (scope, reviewer):
                    with pytest.raises(TransitionRefused, match="withdrawn"):
                        await _as(scene, who, "apply", approval.approval_id, "r1")

            assert [(s["principal_scope"], s["pipeline"], s["approvals_withdrawn"]) for s in report["scopes"]] == [
                ("other", PIPE, 1), ("team", PIPE, 1), ("team", "second", 1)]
            assert scene.recoveries()[-1][1]["approvals_withdrawn"] == 3
            rows = scene.rows("SELECT principal_scope, pipeline_id, actor, entity_kind, entity_id, from_state,"
                              " to_state, detail_json FROM audit WHERE action='approval_withdrawn'")
            assert sorted((*row[:7], json.loads(row[7])) for row in rows) == sorted(
                (scope.principal_scope, scope.pipeline_id, "rita", "proposal", proposal.proposal_id, "approved",
                 "pending", {"approval": approval.approval_id, "incident": report["incident"]})
                for scope, _, proposal, approval in waiting)
            assert scene.rows("SELECT approval_id, approver, approval_expires_at, status FROM proposals"
                              " WHERE proposal_id<>?", applied.proposal_id) == [(None, None, None, "pending")] * 3
            replay = await _apply(scene, used.approval_id, "done")
            assert (replay["status"], replay["replayed"]) == ("applied", True), "it keeps its id"

            d.grant("bob", pipelines=(PIPE,))
            before = _left(scene)
            found = await _apply(scene, waiting[0][3].approval_id, who="bob")
            assert found["error"] == "not_found" and "withdrawn" not in found["message"], found
            assert _left(scene) == before

    anyio.run(main)


@pytest.mark.parametrize("then", ["applied", "killed"])
@pytest.mark.parametrize("taken_after", ["approve", "propose_merge"])
def test_another_proposal_of_the_branch_does_not_publish_again(deployment, kind, taken_after, then) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            first, branch = await _proposed(scene, "a", "b")
            if taken_after == "approve":
                old = await _approve(scene, first)
            backup = d.state.backup(d.project / "branch.db")
            if taken_after == "propose_merge":
                old = await _approve(scene, first)
            if then == "killed":
                assert await _apply(scene, old.approval_id, kill="written") == {"killed": True}
            else:
                assert (await _apply(scene, old.approval_id))["status"] == "applied"
            published = [1, 1] if then == "applied" else [1, 0]
            _replace(scene, backup, "restore")
            await scene.close()

            second = await scene.act("alice", "propose_merge", branch, {})
            other = await _approve(scene, second)
            before = _left(scene)
            found = await _apply(scene, other.approval_id, "r2")
            assert found.get("error") == "transition_refused", found
            assert f"started as request r1 of proposal {first.proposal_id} before the recovery" in found["message"]
            assert "finish that one first" in found["message"]
            assert _left(scene) == before and _copies(d) == published

            fresh = await _approve(scene, first)
            done = await _apply(scene, fresh.approval_id)
            assert done["status"] == "applied", done
            assert _copies(d) == [1, 1]
            late = await _apply(scene, other.approval_id, "r2")
            assert late["status"] == "stale", late
            assert _copies(d) == [1, 1]
            assert scene.rows("SELECT status FROM proposals WHERE proposal_id=?", second.proposal_id) == [("stale",)]

    anyio.run(main)


def test_a_merge_published_under_two_request_ids_can_only_be_abandoned(deployment, kind) -> None:
    """As a write that passed its last check can leave it: going on with either id stores the other one's entries again."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            proposal, branch = await _proposed(scene, "a", "b")
            old = await _approve(scene, proposal)
            backup = d.state.backup(d.project / "twice.db")
            assert await _apply(scene, old.approval_id, kill="written") == {"killed": True}
            evidence = f"ev_team_{PIPE}_b"
            await d.write(Branches._chunk_id(d.scope(), proposal.proposal_id, "r2", "b"), TEXTS["b"],
                          source_refs=["r2", evidence], caused_by=evidence)
            _replace(scene, backup, "restore")
            await scene.close()

            fresh = await _approve(scene, proposal)
            before = _left(scene)
            for request in ("r1", "r2", "r3"):
                found = await _apply(scene, fresh.approval_id, request)
                assert found.get("error") == "change_conflict", found
                assert "several request ids" in found["message"] and "abandoned" in found["message"], found
            assert _left(scene) == before and _copies(d) == [1, 1]
            await scene.act("alice", "abandon", branch, 3, "published twice")
            assert scene.rows("SELECT status FROM branches") == [("abandoned",)]
            assert _copies(d) == [1, 1]

    anyio.run(main)


def test_a_merge_bound_to_one_request_id_and_published_under_another_can_only_be_abandoned(deployment, kind) -> None:
    """The id that published is no way out either, as the file refuses it."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            proposal, branch = await _proposed(scene, "a", "b")
            old = await _approve(scene, proposal)
            await _bind_request(scene, old.approval_id)
            backup = d.state.backup(d.project / "bound.db")
            evidence = f"ev_team_{PIPE}_b"
            await d.write(Branches._chunk_id(d.scope(), proposal.proposal_id, "r2", "b"), TEXTS["b"],
                          source_refs=["r2", evidence], caused_by=evidence)
            _replace(scene, backup, "restore")
            await scene.close()

            fresh = await _approve(scene, proposal)
            before = _left(scene)
            found = await _apply(scene, fresh.approval_id)
            assert found.get("error") == "change_conflict" and "abandoned" in found["message"], found
            assert "apply it with that request id" not in found["message"]
            assert _left(scene) == before and _copies(d) == [0, 1]
            await scene.act("alice", "abandon", branch, 3, "published twice")
            assert _copies(d) == [0, 1]

    anyio.run(main)


def test_a_call_whose_approval_was_withdrawn_does_not_end_the_merge(deployment, kind, monkeypatch) -> None:
    """It comes to its own, expired approval only after a recovery and a fresh approval."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            proposal, _ = await _proposed(scene, "a")
            old = await _approve(scene, proposal)
            backup = d.state.backup(d.project / "expired.db")
            fresh: list[Any] = []

            async def recover() -> None:
                d.clock.advance(old.expires_at - d.clock.now() + 1)
                _replace(scene, backup, "restore")
                await scene.close()
                fresh.append(await _approve(scene, proposal))

            def apply() -> None:
                store = _bridged(d)
                guarded = Consistency.open(
                    d.state.path, store=store, directory=d.directory, scope=d.scope("alice"), clock=d.clock,
                    witness=configured_witness(scene.config, store))
                real = guarded.branches._participants

                def meanwhile(*args: Any) -> Any:  # the first thing after the first transaction
                    if not fresh:
                        anyio.from_thread.run(recover)
                    return real(*args)

                with monkeypatch.context() as patch:
                    patch.setattr(guarded.branches, "_participants", meanwhile)
                    guarded.apply(old.approval_id, "r1")

            with pytest.raises(TransitionRefused, match="withdrawn"):
                await anyio.to_thread.run_sync(apply)
            assert scene.rows("SELECT status, approval_id FROM proposals") == [("approved", fresh[0].approval_id)]
            assert scene.rows("SELECT count(*) FROM audit WHERE action='merge_applied'") == [(0,)]
            assert _copies(d) == [0, 0]
            assert (await _as(scene, d.scope(), "apply", fresh[0].approval_id, "r1")).status == "applied"
            assert _copies(d) == [1, 0]

    anyio.run(main)


async def _bind_request(scene: Scene, approval_id: str) -> None:
    """An ``apply`` as r1 that publishes nothing, since publishing is off. The file knows the request id from then on."""
    def apply() -> Any:
        store = _bridged(scene.d)
        guarded = Consistency.open(
            scene.d.state.path, store=store, directory=scene.d.directory, scope=scene.d.scope("alice"),
            clock=scene.d.clock, witness=configured_witness(scene.config, store))
        guarded.branches.publishing = False
        return guarded.apply(approval_id, "r1")

    assert (await anyio.to_thread.run_sync(apply)).reason == "publication_unavailable"


def test_a_bound_proposal_that_published_after_the_backup_blocks_the_others(deployment, kind) -> None:
    """The restored file knows the request id, and that nothing had been published under it."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            first, branch = await _proposed(scene, "a")
            old = await _approve(scene, first)

            await _bind_request(scene, old.approval_id)
            backup = d.state.backup(d.project / "bound.db")
            assert (await _apply(scene, old.approval_id))["status"] == "applied"
            _replace(scene, backup, "restore")
            await scene.close()

            second = await scene.act("alice", "propose_merge", branch, {})
            other = await _approve(scene, second)
            before = _left(scene)
            found = await _apply(scene, other.approval_id, "r2")
            assert found.get("error") == "transition_refused", found
            assert f"request r1 of proposal {first.proposal_id}" in found["message"], found
            assert _left(scene) == before and _copies(d) == [1, 0]
            fresh = await _approve(scene, first)
            assert (await _apply(scene, fresh.approval_id))["status"] == "applied"
            assert _copies(d) == [1, 0]

    anyio.run(main)


@pytest.mark.parametrize("approved_again", [False, True], ids=["withdrawn", "approved-again"])
@pytest.mark.parametrize("when", ["before_the_edges", "before_the_supersede", "before_the_impact", "before_the_result"])
def test_a_retry_under_way_completes_nothing_after_a_recovery(
    deployment, kind, monkeypatch, when, approved_again
) -> None:
    """The chunk is there already; its edges, the retiring of what it replaces and the records of both are writes too."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            proposal, _ = await _proposed(scene, "a", "b", replaces="cause")
            old = await _approve(scene, proposal)
            assert await _apply(scene, old.approval_id, kill="written") == {"killed": True}
            backup = d.state.backup(d.project / "killed.db")
            fresh: list[Any] = []
            done: list[tuple[Any, ...]] = []

            async def seen() -> tuple[Any, ...]:
                replaced = (await d.raw("get_chunk_records_by_ids", ["cause"]))["cause"]["chunk"].superseded_by
                return (_stored(d), replaced, scene.rows("SELECT * FROM impacts ORDER BY 1, 2, 3"),
                        scene.rows("SELECT * FROM proposals"), scene.rows("SELECT * FROM audit ORDER BY seq"))

            async def recover() -> None:
                _replace(scene, backup, "restore")
                await scene.close()
                if approved_again:
                    fresh.append(await _approve(scene, proposal))
                done.append(await seen())

            def apply() -> None:
                store = _bridged(d)
                guarded = Consistency.open(
                    d.state.path, store=store, directory=d.directory, scope=d.scope("alice"), clock=d.clock,
                    witness=configured_witness(scene.config, store))
                owner, name = {
                    "before_the_edges": (guarded.branches, "_participants"),
                    "before_the_supersede": (store, "add_chunk_edges"),
                    "before_the_impact": (store, "supersede"),
                    "before_the_result": (guarded.branches.impacts, "ingest"),
                }[when]
                real = getattr(owner, name)

                def watched(*args: Any, **kwargs: Any) -> Any:
                    found = real(*args, **kwargs)
                    if not done:
                        anyio.from_thread.run(recover)
                    return found

                with monkeypatch.context() as patch:
                    patch.setattr(owner, name, watched)
                    guarded.apply(old.approval_id, "r1")

            with pytest.raises(TransitionRefused, match="withdrawn"):
                await anyio.to_thread.run_sync(apply)
            assert await seen() == done[0], "nothing is written once the recovery is closed"
            chunk = Branches._chunk_id(d.scope(), proposal.proposal_id, "r1", "a")
            retired = when in ("before_the_impact", "before_the_result")
            assert done[0][1] == (chunk if retired else None) and _copies(d) == [1, 0]

            approval = fresh[0] if fresh else await _approve(scene, proposal)
            assert (await _apply(scene, approval.approval_id))["status"] == "applied"
            (_, edges), replaced, *_ = await seen()
            assert replaced == chunk and _copies(d) == [1, 1]
            assert [e for e in edges if e[0] == chunk and e[2] == "derived_from"] != []

    anyio.run(main)


def test_the_store_is_asked_before_the_sidecar_is_locked(deployment, kind, monkeypatch) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            proposal, _ = await _proposed(scene, "a")
            _replace(scene, d.state.backup(d.project / "asked.db"), "restore")
            await scene.close()
            approval = await _approve(scene, proposal)
            locked: list[bool] = []

            def apply() -> str:
                store = _bridged(d)
                guarded = Consistency.open(
                    d.state.path, store=store, directory=d.directory, scope=d.scope("alice"), clock=d.clock,
                    witness=configured_witness(scene.config, store))
                real = store.get_chunk_edges

                def asked(*args: Any, **kwargs: Any) -> Any:
                    if "caused_by" in kwargs.get("edge_types", ()):
                        other = sqlite3.connect(d.state.path, timeout=0, isolation_level=None)
                        try:
                            other.execute("BEGIN IMMEDIATE")
                            other.execute("ROLLBACK")
                            locked.append(False)
                        except sqlite3.OperationalError:
                            locked.append(True)
                        finally:
                            other.close()
                    return real(*args, **kwargs)

                with monkeypatch.context() as patch:
                    patch.setattr(store, "get_chunk_edges", asked)
                    with pytest.raises(NotFound):
                        guarded.apply("apr_unknown", "r1")
                    assert locked == [], "an id that is not there costs no store read"
                    return guarded.apply(approval.approval_id, "r1").status

            assert await anyio.to_thread.run_sync(apply) == "applied"
            assert locked == [False]

    anyio.run(main)


def test_what_cannot_be_a_request_id_is_not_taken_for_one(deployment) -> None:
    """A chunk refuses whitespace itself, but not a length that no ``apply`` would take."""
    first = "r" * 257

    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            proposal, _ = await _proposed(scene, "a")
            evidence = f"ev_team_{PIPE}_a"
            await d.write(Branches._chunk_id(d.scope(), proposal.proposal_id, first, "a"), "something else",
                          source_refs=[first, evidence], caused_by=evidence)
            _replace(scene, d.state.backup(d.project / "odd.db"), "restore")
            await scene.close()
            approval = await _approve(scene, proposal)
            assert (await _apply(scene, approval.approval_id))["status"] == "applied"

    anyio.run(main)
