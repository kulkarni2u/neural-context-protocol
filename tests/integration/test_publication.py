"""Phase 5A: one entry of a branch is published once, also if the sidecar has forgotten that it was.

The backup is from before ``propose_merge``. The store keeps the published chunk, and the
restored file knows neither the proposal nor the request it was published under.
"""

from __future__ import annotations

import shutil
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from typing import Any

import anyio
import pytest

from ncp import api
from ncp.consistency import BranchEntry, Consistency, Scope, Sidecar, StoreWitness
from ncp.consistency.branches import Branches
from ncp.consistency.errors import ConsistencyError, StateError
from ncp.consistency.publication import CLAIMED, STORED, Publication, Publications, identity
from ncp.consistency.witness import RecordsUnsupported, configured_witness
from ncp.context_policy import AccessFilter

from test_recovery import (
    TEXTS, Scene, Without, _apply, _approve, _bridged, _copies, _left, _replace, _scene, _setup, _stored,
)
from test_visibility import PIPE

CLAIM = "claim"  # what ``Scene.close`` states as missing is a source of its own


async def _branch(scene: Scene, *keys: str, who: str = "alice", texts: dict[str, str] = TEXTS) -> str:
    """An open branch with one entry per key, each with evidence of its own."""
    branch = await scene.act(who, "fork", {}, name="-".join(keys))
    for revision, key in enumerate(keys, start=1):
        evidence = await scene.d.write(f"ev_{key}", f"measured {key}")
        await scene.act(who, "put_entry", branch.branch_id, revision, BranchEntry(
            key, texts[key], evidence_ids=(evidence,)))
    return branch.branch_id


async def _approved(scene: Scene, branch: str, base: dict[str, str] | None = None, who: str = "alice") -> tuple[Any, Any]:
    proposal = await scene.act(who, "propose_merge", branch, base or {})
    assert proposal.status == "pending", proposal.conflicts
    return proposal, await _approve(scene, proposal)


async def _restored(scene: Scene, backup: Path) -> None:
    _replace(scene, backup, "restore")
    await scene.close()


def _facts(d: Any) -> tuple[Any, Any]:
    """The chunks and edges, without the evidence that closes a recovery."""
    chunks, edges = _stored(d)
    return [row for row in chunks if not row[0].startswith("proof")], edges


async def _record(scene: Scene, branch: str, key: str) -> Publication | None:
    found = identity(scene.d.scope("alice"), branch, key)
    raw = await scene.d.raw("get_sidecar_witness", found)
    return None if raw is None else Publication.from_json(raw, found)


def _sql(d: Any, statement: str) -> None:
    """Directly in the store. ``{}`` is the prefix of its tables."""
    if not hasattr(d.store, "dsn"):
        with sqlite3.connect(d.store.path) as connection:
            connection.execute(statement.format(""))
        return
    import psycopg

    with psycopg.connect(d.store.dsn) as connection:
        connection.execute(statement.format(f"{d.store.schema}.t_"))


def _forget_records(d: Any) -> None:
    """As a version leaves it that keeps none."""
    _sql(d, "DELETE FROM {}sidecar_witness WHERE project LIKE 'publication%'")


async def _refusal(scene: Scene, approval: Any, *parts: str, code: str = "change_conflict", request: str = "r2") -> None:
    """In a new process, with nothing written anywhere."""
    before = _left(scene)
    found = await _apply(scene, approval.approval_id, request)
    assert found.get("error") == code, found
    for part in ("Nothing was written", *parts):
        assert part in found["message"], found
    assert _left(scene) == before


# -- the regression --------------------------------------------------------------------


@pytest.mark.parametrize("how, enrolled", [("restore", True), ("restore", False), ("copy", True)],
                         ids=["restored", "restored-legacy", "copied"])
def test_a_backup_from_before_the_proposal_does_not_publish_again(deployment, kind, how, enrolled) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind, enrolled=enrolled)
            branch = await _branch(scene, "a")
            backup = d.state.backup(d.project / "before.db")
            proposal, approval = await _approved(scene, branch)
            first = await _apply(scene, approval.approval_id, "r1")
            assert first["status"] == "applied"
            facts = _facts(d)
            _replace(scene, backup, how)
            await scene.close()

            again, fresh = await _approved(scene, branch)
            assert again.proposal_id != proposal.proposal_id and fresh.approval_id != approval.approval_id
            done = await _apply(scene, fresh.approval_id, "r2")
            assert _copies(d) == [1, 0], done
            assert _facts(d) == facts
            chunk_id = first["items"]["a"]["chunk_id"]
            assert (done["status"], done["replayed"]) == ("applied", False), done
            assert done["items"] == {"a": {"state": "reconciled", "chunk_id": chunk_id, "request_id": "r1"}}
            found = await _record(scene, branch, "a")
            assert (found.chunk_id, found.request_id, found.proposal_id, found.state) == (
                chunk_id, "r1", proposal.proposal_id, STORED)
            assert scene.rows("SELECT json_extract(detail_json, '$.published_before.a') FROM audit"
                              " WHERE action='merge_applied'") == [(chunk_id,)]
            assert (await _apply(scene, fresh.approval_id, "r2"))["replayed"] and _facts(d) == facts
            assert (await _apply(scene, approval.approval_id, "r1")).get("error") == "not_found"

    anyio.run(main)


def test_an_older_copy_that_nobody_noticed_does_not_publish_again(deployment, kind) -> None:
    """Without a witness nothing tells that the file is an old one. The record does not depend on that."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind, enrolled=False)
            branch = await _branch(scene, "a")
            backup = d.state.backup(d.project / "before.db")
            _, approval = await _approved(scene, branch)
            assert (await _apply(scene, approval.approval_id, "r1"))["status"] == "applied"
            facts = _facts(d)
            _replace(scene, backup, "copy")
            _, fresh = await _approved(scene, branch)
            assert (await _apply(scene, fresh.approval_id, "r2"))["items"]["a"]["state"] == "reconciled"
            assert _facts(d) == facts

    anyio.run(main)


def test_the_same_text_on_another_branch_is_another_addition(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            mine, theirs = await _branch(scene, "a"), await _branch(scene, "a", who="bob")
            backup = d.state.backup(d.project / "before.db")
            _, approval = await _approved(scene, mine)
            assert (await _apply(scene, approval.approval_id, "r1"))["status"] == "applied"
            await _restored(scene, backup)
            # From before the recovery, and the file does not know the merge of the first: the record tells them apart.
            _, approval = await _approved(scene, theirs, who="bob")
            done = await _apply(scene, approval.approval_id, "r2", who="bob")
            assert (done["status"], done["items"]["a"]["state"]) == ("applied", "published"), done
            assert _copies(d) == [2, 0]
            _, approval = await _approved(scene, await _branch(scene, "a"))
            assert (await _apply(scene, approval.approval_id, "r3"))["items"]["a"]["state"] == "published"
            assert _copies(d) == [3, 0]

    anyio.run(main)


# -- interruptions ---------------------------------------------------------------------

# In the order of the steps: claim, mark of the chunk, chunk, note that it is stored, edges, the end in the sidecar.
STEPS = [["before", 1], ["after", 1], ["before", 2], ["after", 2], "written", ["after", 3], ["store", "add_chunk_edges"],
         ["before", 4], ["after", 4], ["before", 5], ["after", 5]]


def _steps() -> list[Any]:
    """All of them on SQLite, and on the others around the chunk."""
    return [pytest.param(kind, step, id=f"{kind}-{step if isinstance(step, str) else '-'.join(map(str, step))}")
            for kind in ("sqlite", "pgvector-sync", "pgvector-async")
            for step in (STEPS if kind == "sqlite" else [["after", 1], "written", ["store", "add_chunk_edges"]])]


@pytest.mark.parametrize("then", ["retried", "restored"])
@pytest.mark.parametrize("kind, step", _steps(), indirect=["kind"])
def test_a_killed_publication_is_finished_once(deployment, kind, step, then) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            branch = await _branch(scene, "a", "b")
            backup = d.state.backup(d.project / "before.db")
            _, approval = await _approved(scene, branch)
            if step in (["before", 4], ["after", 4], ["before", 5], ["after", 5]):  # of both entries together
                number = step[1] + 3
                assert await _apply(scene, approval.approval_id, "r1", kill=[step[0], number]) == {"killed": True}
                assert _copies(d) == [1, 1]
            else:
                assert await _apply(scene, approval.approval_id, "r1", kill=step) == {"killed": True}
                written = step in ("written", ["after", 3], ["store", "add_chunk_edges"])
                assert _copies(d) == [int(written), 0]
            claimed = await _record(scene, branch, "a")
            assert (claimed is None) is (step == ["before", 1])
            request = "r1"
            if then == "restored":
                await _restored(scene, backup)
                _, approval = await _approved(scene, branch)
                request = "r2"
            elif step == ["after", 4]:  # announced to the witness and not committed
                await scene.close(holds=[], no_missing_holds=True)
                approval = await _approve(scene, (await _proposal(scene)))
            done = await _apply(scene, approval.approval_id, request)
            assert done["status"] == "applied", done
            assert _copies(d) == [1, 1]
            if claimed is not None:
                assert done["items"]["a"]["chunk_id"] == claimed.chunk_id
            edges = [row for row in _stored(d)[1] if row[2] == "derived_from" and row[1] in ("ev_a", "ev_b")]
            assert sorted(edges) == sorted((done["items"][k]["chunk_id"], f"ev_{k}", "derived_from") for k in "ab")
            for key in "ab":
                found = await _record(scene, branch, key)
                assert (found.state, found.chunk_id) == (STORED, done["items"][key]["chunk_id"])
            facts = _facts(d)
            assert (await _apply(scene, approval.approval_id, request))["replayed"] and _facts(d) == facts

    anyio.run(main)


async def _proposal(scene: Scene) -> Any:
    """What ``_approve`` needs of the only proposal."""
    from types import SimpleNamespace

    ((proposal_id, digest),) = scene.rows("SELECT proposal_id, digest FROM proposals")
    return SimpleNamespace(proposal_id=proposal_id, digest=digest)


@pytest.mark.parametrize("step", ["written", ["store", "add_chunk_edges"], ["store", "supersede"]],
                         ids=["written", "edges", "superseded"])
def test_a_killed_replacement_is_completed_with_one_impact(deployment, kind, step) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            await d.write("cause", "the cause is not known")
            await d.write("ev_a", "measured a")
            base = {"cause": (await scene.act("alice", "source", "cause")).revision}
            branch = (await scene.act("alice", "fork", base, name="replacing")).branch_id
            await scene.act("alice", "put_entry", branch, 1, BranchEntry(
                "a", TEXTS["a"], evidence_ids=("ev_a",), base_source_id="cause"))
            backup = d.state.backup(d.project / "before.db")
            _, approval = await _approved(scene, branch, base)
            assert await _apply(scene, approval.approval_id, "r1", kill=step) == {"killed": True}
            await _restored(scene, backup)
            head = (await scene.act("alice", "source", "cause")).chunk
            proposal = await scene.act("alice", "propose_merge", branch, base)
            assert (head.chunk_id != "cause") is (step == ["store", "supersede"])
            if head.chunk_id != "cause":  # the entry replaces something else now, and says so in the end
                assert proposal.status == "blocked" and proposal.conflicts[0]["reason"] == "base_changed"
                await scene.act("alice", "rebase", branch, 2, {
                    "cause": (await scene.act("alice", "source", "cause")).revision})
                await scene.act("alice", "put_entry", branch, 3, BranchEntry(
                    "a", TEXTS["a"], evidence_ids=("ev_a",), base_source_id="cause"))
                base = {"cause": (await scene.act("alice", "source", "cause")).revision}
                _, fresh = await _approved(scene, branch, base)
                await _refusal(scene, fresh, "with other content", head.chunk_id)
                assert _copies(d) == [1, 0]
                return
            fresh = await _approve(scene, proposal)
            done = await _apply(scene, fresh.approval_id, "r2")
            assert done["status"] == "applied" and done["items"]["a"]["state"] == "reconciled", done
            assert _copies(d) == [1, 0]
            assert (await scene.act("alice", "source", "cause")).chunk.content == TEXTS["a"]
            assert scene.rows("SELECT count(*) FROM impacts WHERE change_id LIKE 'merge:%'") == [(1,)]
            assert (await _apply(scene, fresh.approval_id, "r2"))["replayed"]
            assert scene.rows("SELECT count(*) FROM impacts WHERE change_id LIKE 'merge:%'") == [(1,)]

    anyio.run(main)


# -- what is not the same any more --------------------------------------------------------


@pytest.mark.parametrize("changed", ["content", "conditions", "evidence", "revision", "project"])
def test_another_intent_under_the_same_key_is_for_a_reviewer(deployment, kind, changed) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            branch = await _branch(scene, "a")
            backup = d.state.backup(d.project / "before.db")
            _, approval = await _approved(scene, branch)
            first = await _apply(scene, approval.approval_id, "r1")
            await _restored(scene, backup)
            entry, revision = BranchEntry("a", TEXTS["a"], evidence_ids=("ev_a",)), 2
            await d.write("ev_more", "measured more")
            edited = {"content": replace(entry, content="something else"), "conditions": replace(entry, conditions=("c",)),
                      "evidence": replace(entry, evidence_ids=("ev_a", "ev_more"))}.get(changed)
            why = "with other content"
            if edited is not None:
                revision = await scene.act("alice", "put_entry", branch, revision, edited)
            elif changed == "revision":
                await d.write("ev_a", "measured a, and corrected")
                why = "on evidence that has changed since"
            else:
                found = await _record(scene, branch, "a")
                assert await d.raw("swap_sidecar_witness", found.key, found.to_json(),
                                   replace(found, project="elsewhere").to_json())
                why = "from another project"
            _, fresh = await _approved(scene, branch)
            facts = _facts(d)
            await _refusal(scene, fresh, why, first["items"]["a"]["chunk_id"], "request r1", "new item key")
            assert _facts(d) == facts

            # What the message says is possible: the owner leaves it out, and adds something else under another key.
            revision = await scene.act("alice", "reject_entry", branch, revision, "a", "published already")
            await scene.act("alice", "put_entry", branch, revision, BranchEntry("b", TEXTS["b"], evidence_ids=("ev_a",)))
            _, fresh = await _approved(scene, branch)
            assert (await _apply(scene, fresh.approval_id, "r3"))["status"] == "applied"
            assert _copies(d) == [1, 1]

    anyio.run(main)


@pytest.mark.parametrize("how", ["tombstone", "evicted"])
def test_what_was_removed_is_not_brought_back(deployment, kind, how) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            branch = await _branch(scene, "a")
            backup = d.state.backup(d.project / "before.db")
            _, approval = await _approved(scene, branch)
            chunk_id = (await _apply(scene, approval.approval_id, "r1"))["items"]["a"]["chunk_id"]
            _sql(d, f"DELETE FROM {{}}chunks WHERE chunk_id='{chunk_id}'")
            if how == "tombstone":
                _sql(d, "INSERT INTO {}tombstones (chunk_id, tombstoned_at, expires_at)"
                        f" VALUES ('{chunk_id}', 0, 1e12)")
            await _restored(scene, backup)
            _, fresh = await _approved(scene, branch)
            await _refusal(scene, fresh, "removed since", "not brought back", chunk_id)
            assert _copies(d) == [0, 0]

    anyio.run(main)


def test_a_publication_on_hold_waits_for_a_reviewer(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            branch = await _branch(scene, "a")
            backup = d.state.backup(d.project / "before.db")
            _, approval = await _approved(scene, branch)
            chunk_id = (await _apply(scene, approval.approval_id, "r1"))["items"]["a"]["chunk_id"]
            _replace(scene, backup, "restore")
            await scene.close(holds=[(PIPE, CLAIM), (PIPE, chunk_id)])
            _, fresh = await _approved(scene, branch)
            facts = _facts(d)
            done = await _apply(scene, fresh.approval_id, "r2")
            assert (done["status"], done["items"]["a"]["state"]) == ("pending", "publication_held"), done
            assert _facts(d) == facts

    anyio.run(main)


def test_an_expired_approval_does_not_reconcile(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            branch = await _branch(scene, "a")
            backup = d.state.backup(d.project / "before.db")
            _, approval = await _approved(scene, branch)
            assert (await _apply(scene, approval.approval_id, "r1"))["status"] == "applied"
            await _restored(scene, backup)
            _, fresh = await _approved(scene, branch)
            d.clock.advance(2 * 86400)
            found = await scene.act("alice", "apply", fresh.approval_id, "r2")
            assert (found.status, found.reason) == ("stale", "approval_expired")
            assert scene.rows("SELECT status FROM branches WHERE branch_id=?", branch) == [("open",)]

    anyio.run(main)


# -- versions and stores that keep no records -----------------------------------------------


@pytest.mark.parametrize("gone", [False, True], ids=["there", "deleted"])
def test_a_publication_without_a_record_is_for_a_reviewer(deployment, kind, gone) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            branch, other = await _branch(scene, "a"), await _branch(scene, "b")
            backup = d.state.backup(d.project / "before.db")
            _, approval = await _approved(scene, branch)
            chunk_id = (await _apply(scene, approval.approval_id, "r1"))["items"]["a"]["chunk_id"]
            _forget_records(d)
            if gone:
                _sql(d, f"DELETE FROM {{}}chunks WHERE chunk_id='{chunk_id}'")
            await _restored(scene, backup)

            _, fresh = await _approved(scene, branch)
            await _refusal(scene, fresh, "may have been published before the recovery", "new branch",
                           "gone or hidden" if gone else chunk_id, code="transition_refused")
            # Nothing rests on the evidence of the other one, so it is known to be new.
            _, approval = await _approved(scene, other)
            assert (await _apply(scene, approval.approval_id, "r3"))["status"] == "applied"
            # A branch from after the recovery cannot have been published before it.
            _, approval = await _approved(scene, await _branch(scene, "a"))
            assert (await _apply(scene, approval.approval_id, "r4"))["status"] == "applied"
            assert _copies(d) == [1 if gone else 2, 1]

    anyio.run(main)


def test_a_merge_that_an_older_version_began_is_finished_and_recorded(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            branch = await _branch(scene, "a", "b")
            backup = d.state.backup(d.project / "before.db")
            proposal, approval = await _approved(scene, branch)
            assert await _apply(scene, approval.approval_id, "r1", kill="written") == {"killed": True}
            _forget_records(d)
            assert await _record(scene, branch, "a") is None
            done = await _apply(scene, approval.approval_id, "r1")
            assert (done["status"], done["items"]["a"]["state"]) == ("applied", "reconciled"), done
            assert _copies(d) == [1, 1]
            for key in "ab":
                found = await _record(scene, branch, key)
                assert (found.chunk_id, found.state) == (
                    Branches._chunk_id(d.scope(), proposal.proposal_id, "r1", key), STORED)
            facts = _facts(d)
            await _restored(scene, backup)
            _, fresh = await _approved(scene, branch)
            assert (await _apply(scene, fresh.approval_id, "r2"))["status"] == "applied"
            assert _facts(d) == facts

    anyio.run(main)


@pytest.mark.parametrize("fails", [None, NotImplementedError("not here")], ids=["missing", "not implemented"])
def test_a_store_that_keeps_no_records_is_read_but_not_published_to(deployment, fails) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d, enrolled=False)
            whole, d.store = d.store, Without(d.store, fails)
            branch = await _branch(scene, "a")
            assert (await scene.act("alice", "source", "open")).available
            _, approval = await _approved(scene, branch)
            found = await scene.act("alice", "apply", approval.approval_id, "r1")
            assert (found.status, found.reason) == ("pending", "publication_records_unsupported")
            assert _copies(d) == [0, 0]
            # With a witness file the records are kept there.
            scene.config, scene.file = _setup(d, "file")
            configured_witness(scene.config, d.store).create()  # type: ignore[attr-defined]
            backup = d.state.backup(d.project / "before.db")
            assert (await scene.act("alice", "apply", approval.approval_id, "r1")).status == "applied"
            _replace(scene, backup, "copy")
            assert (await scene.act("alice", "apply", approval.approval_id, "r1")).status == "applied"
            d.store = whole
            assert _copies(d) == [1, 0]
            assert await d.raw("get_sidecar_witness", identity(d.scope(), branch, "a")) is None

    anyio.run(main)


def test_control_store_and_sidecar_restored_together_publish_again(deployment) -> None:
    """The boundary: with the store its records are gone too, and so is the chunk they were about."""
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)
            branch = await _branch(scene, "a")
            backup, store = d.state.backup(d.project / "before.db"), d.project / "store.copy"
            with sqlite3.connect(d.store.path) as source, sqlite3.connect(store) as target:
                source.backup(target)
            _, approval = await _approved(scene, branch)
            assert (await _apply(scene, approval.approval_id, "r1"))["status"] == "applied"
            with sqlite3.connect(store) as source, sqlite3.connect(d.store.path) as target:
                source.backup(target)
            await _restored(scene, backup)
            _, fresh = await _approved(scene, branch)
            assert (await _apply(scene, fresh.approval_id, "r2"))["items"]["a"]["state"] == "published"
            assert _copies(d) == [1, 0]

    anyio.run(main)


# -- several writers -------------------------------------------------------------------------


@pytest.mark.parametrize("when", ["before_the_claim", "after_the_claim", "after_the_write"])
def test_a_writer_from_before_the_restore_does_not_publish_beside_the_new_one(deployment, kind, monkeypatch, when) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            branch = await _branch(scene, "a")
            backup = d.state.backup(d.project / "before.db")
            _, approval = await _approved(scene, branch)
            done: list[dict[str, Any]] = []

            async def meanwhile() -> None:
                await _restored(scene, backup)
                _, fresh = await _approved(scene, branch)
                done.append(await _apply(scene, fresh.approval_id, "r2"))

            def apply() -> str:
                store = _bridged(d)
                guarded = Consistency.open(
                    d.state.path, store=store, directory=d.directory, scope=d.scope("alice"), clock=d.clock,
                    witness=configured_witness(scene.config, store))
                owner, name = (Publications, "claim") if when != "after_the_write" else (Publications, "stored")
                real = getattr(owner, name)

                def paused(self: Any, record: Any) -> Any:
                    if done:
                        return real(self, record)
                    if when == "after_the_claim":
                        found = real(self, record)
                        anyio.from_thread.run(meanwhile)
                        return found
                    anyio.from_thread.run(meanwhile)
                    return real(self, record)

                with monkeypatch.context() as patch:
                    patch.setattr(owner, name, paused)
                    with pytest.raises(ConsistencyError) as caught:
                        guarded.apply(approval.approval_id, "r1")
                return caught.value.code

            assert await anyio.to_thread.run_sync(apply) in ("not_found", "transition_refused", "state_error")
            assert done[0]["status"] == "applied", done
            assert _copies(d) == [1, 0]
            found = await _record(scene, branch, "a")
            assert (found.state, found.chunk_id) == (STORED, done[0]["items"]["a"]["chunk_id"])

    anyio.run(main)


def test_of_writers_with_their_own_copies_of_the_sidecar_one_wins(deployment, kind) -> None:
    """Nobody notices these copies: only the store sees all of the writers."""
    writers = 4

    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind, enrolled=False)
            branch = await _branch(scene, "a", "b")
            backup = d.state.backup(d.project / "before.db")
            barrier = threading.Barrier(writers)
            loop: list[Any] = []

            async def attempt(number: int) -> Any:
                path = Path(shutil.copy(backup, d.project / f"copy{number}.db"))

                def run() -> Any:
                    store = _bridged(d)

                    def as_(who: str) -> Consistency:
                        return Consistency(Sidecar(path, clock=d.clock), store=store, directory=d.directory,
                                           scope=d.scope(who), clock=d.clock)

                    proposal = as_("alice").propose_merge(branch, {})
                    approval = as_("rita").approve(proposal.proposal_id, proposal.digest, "checked")
                    barrier.wait(timeout=30)
                    return as_("alice").apply(approval.approval_id, f"r{number}")

                loop.append(await anyio.to_thread.run_sync(run))

            async with anyio.create_task_group() as group:
                for number in range(writers):
                    group.start_soon(attempt, number)
            assert _copies(d) == [1, 1], loop
            for key in "ab":
                assert len({found.items[key]["chunk_id"] for found in loop}) == 1, loop
            assert {found.status for found in loop} == {"applied"}, loop

    anyio.run(main)


@pytest.mark.parametrize("then", ["evidence changed", "chunk removed"])
def test_a_followed_entry_of_an_unfinished_merge_stays_what_it_was(deployment, kind, monkeypatch, then) -> None:
    """The first attempt reported the original chunk. A later one must not look for a chunk of its own instead."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            branch = await _branch(scene, "a", "b")
            backup = d.state.backup(d.project / "before.db")
            _, approval = await _approved(scene, branch)
            assert await _apply(scene, approval.approval_id, "r1", kill=["after", 3]) == {"killed": True}
            assert _copies(d) == [1, 0]
            await _restored(scene, backup)
            _, fresh = await _approved(scene, branch)
            write = api.write_memory
            monkeypatch.setattr(
                api, "write_memory", lambda chunk, **more: chunk.content != TEXTS["b"] and write(chunk, **more))
            first = (await scene.act("alice", "apply", fresh.approval_id, "r2")).to_dict()
            original = first["items"]["a"]
            assert first["status"] == "partial" and original["state"] == "reconciled" and original["request_id"] == "r1"
            assert first["items"]["b"]["state"] == "refused_by_store"
            monkeypatch.setattr(api, "write_memory", write)
            if then == "evidence changed":
                await d.write("ev_a", "measured a, corrected")
            else:
                _sql(d, f"DELETE FROM {{}}chunks WHERE chunk_id='{original['chunk_id']}'")
            done = (await scene.act("alice", "apply", fresh.approval_id, "r2")).to_dict()
            if then == "evidence changed":
                assert done["items"]["a"] == original and done["items"]["b"]["state"] == "published", done
                assert done["status"] == "applied" and _copies(d) == [1, 1]
            else:
                assert done["items"]["a"] == {**original, "state": "withdrawn"}, done
                assert done["status"] == "partial" and _copies(d) == [0, 1]

    anyio.run(main)


def test_an_entry_that_was_only_announced_is_not_called_published(deployment, kind, monkeypatch) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            branch = await _branch(scene, "a")
            _, approval = await _approved(scene, branch)
            write = api.write_memory
            monkeypatch.setattr(api, "write_memory", lambda chunk, **more: False)
            first = await scene.act("alice", "apply", approval.approval_id, "r1")
            assert (first.status, first.items["a"]["state"]) == ("pending", "refused_by_store")
            monkeypatch.setattr(api, "write_memory", write)
            for key, revision in (("a", 2), ("again", 4)):
                await scene.act("alice", "put_entry", branch, revision, BranchEntry(
                    key, "said in other words", evidence_ids=("ev_a",)))
                if key == "a":
                    _, fresh = await _approved(scene, branch)
                    await _refusal(scene, fresh, "was to be published before and is not in the store",
                                   first.items["a"]["chunk_id"], "with other content")
                    await scene.act("alice", "reject_entry", branch, 3, "a", "goes on under another key")
            _, fresh = await _approved(scene, branch)
            done = await _apply(scene, fresh.approval_id, "r3")
            assert done["status"] == "applied" and list(done["items"]) == ["again"], done

    anyio.run(main)


@pytest.mark.parametrize("who", ["alice", "bob"])
def test_who_lost_access_is_not_told_what_was_published(deployment, who) -> None:
    async def main() -> None:
        async with deployment("sqlite") as d:
            scene = await _scene(d)
            d.grant("bob", reviewer=True)
            branch = await _branch(scene, "a")
            backup = d.state.backup(d.project / "before.db")
            _, approval = await _approved(scene, branch)
            assert (await _apply(scene, approval.approval_id, "r1"))["status"] == "applied"
            await _restored(scene, backup)
            _, fresh = await _approved(scene, branch)
            await d.write("ev_a", "measured a, corrected", base_trust=0.6)
            facts = _facts(d)
            with pytest.raises(ConsistencyError, match="on evidence that has changed since"):
                await scene.act(who, "apply", fresh.approval_id, "r2")
            d.grant(who, reviewer=who == "bob", access_filter=AccessFilter(min_trust=0.7))
            told = await scene.act(who, "apply", fresh.approval_id, "r2")
            assert (told.status, told.reason) == (
                "pending", "proposer_not_authorized" if who == "alice" else "caller_not_authorized")
            assert _facts(d) == facts

    anyio.run(main)


# -- the records -------------------------------------------------------------------------------


def _publication(**fields: Any) -> Publication:
    return Publication(**{
        "principal_scope": "team", "pipeline_id": PIPE, "branch_id": "brn_1", "item_key": "a", "project": None,
        "proposal_id": "prp_1", "request_id": "r1", "chunk_id": "sub_1", "entry": "e", "evidence": "v", **fields})


def test_one_claim_counts_and_a_late_writer_does_not_undo_a_later_note(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            def run() -> None:
                records = Publications(_bridged(d))
                mine, theirs = _publication(), _publication(proposal_id="prp_2", request_id="r2", chunk_id="sub_2")
                assert records.claim(mine) == mine and records.claim(theirs) == mine
                records.stored(mine)
                after = replace(mine, state=STORED)
                records.stored(mine)  # once more, by somebody who read it before
                records.stored(replace(theirs, state=CLAIMED))
                assert records.find([mine.key, "publication:other"]) == {mine.key: after}
                assert records.claim(mine) == after
                assert records.owners(["sub_1", "sub_2"]) == {"sub_1": mine.key}
                with pytest.raises(StateError):
                    records.claim(_publication(item_key="b"))  # another entry with the same chunk

            await anyio.to_thread.run_sync(run)

    anyio.run(main)


def test_a_record_of_another_scope_or_a_damaged_one_decides_nothing(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            mine = _publication()
            assert mine.key == identity(Scope("team", PIPE, "anybody"), "brn_1", "a")
            for other in ("principal_scope", "pipeline_id", "branch_id", "item_key"):
                foreign = replace(mine, **{other: "x"})
                assert foreign.key != mine.key
                with pytest.raises(StateError, match="damaged"):
                    Publication.from_json(foreign.to_json(), mine.key)
            for text in ("", "[]", "{}", '{"v":1}', mine.to_json().replace('"v":1', '"v":2'),
                         mine.to_json().replace("claimed", "maybe"), mine.to_json().replace('"r1"', "7")):
                with pytest.raises(StateError, match="damaged"):
                    Publication.from_json(text, mine.key)
            assert Publication.from_json(mine.to_json(), mine.key) == mine
            with pytest.raises(RecordsUnsupported):
                Publications(Without(d.store, None), StoreWitness(d.store)).find([])

    anyio.run(main)


def test_one_claim_per_race_on_sqlite(tmp_path: Path) -> None:
    from ncp.stores.sqlite import SQLiteStore

    records = [Publications(SQLiteStore(tmp_path / "ncp.db")) for _ in range(8)]
    with ThreadPoolExecutor(8) as pool:
        for turn in range(20):
            found = list(pool.map(lambda i: records[i].claim(_publication(
                item_key=f"i{turn}", chunk_id=f"sub_{turn}_{i}")).chunk_id, range(8)))
            assert len(set(found)) == 1
