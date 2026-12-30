"""Phase 6.5: what a task's readings are about, when the revision number does not say it.

A new contract starts at revision 1, so one that replaces another can have the
same number. ``contract_set_id`` names the whole agreement: whoever saved a plan
or an approval compares it, and never the number alone.
"""

from __future__ import annotations

import json
import re
from typing import Any

import anyio
import pytest

from ncp.consistency import Assumption, Comparison
from ncp.consistency.contracts import contract_set_id
from ncp.consistency.errors import AccessDenied
from ncp.integration import VisibilityUnavailable
from ncp.mcp import server
from ncp.principals import Principal

from test_interfaces import Server, _cli, _configure, mcp_principal
from test_recovery import OTHER, TASK, _replace, _scene
from test_visibility import PIPE, _bind, _call, _visibility

OPAQUE = re.compile(r"cset_[0-9a-f]{64}")


async def _register(d: Any, source: str, value: int, *, task: str = "resize", who: str = "alice",
                    pipeline: str = PIPE) -> Any:
    return await d.do(who, "register", task, [
        Assumption("p", source, Comparison.equals("partitions", value))], d.clock.now() + 3600, pipeline=pipeline)


async def _ask(d: Any, task: str = "resize", *, who: str = "alice", pipeline: str = PIPE) -> Any:
    return await _call(d, _visibility(d).guard(d.scope(who, pipeline)).validate, task)


async def _valid(d: Any, *args: Any, **kwargs: Any) -> str:
    """The identity of a reading that has to be VALID."""
    found = await _ask(d, *args, **kwargs)
    assert found.status.value == "VALID" and found.registered, found
    assert found.contract_set_id is not None and OPAQUE.fullmatch(found.contract_set_id)
    return found.contract_set_id


def test_a_replacement_at_the_same_revision_is_another_agreement(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("topic", {"partitions": 250})
            first = await _register(d, "topic", 250)
            before = await _ask(d)
            # Reading changes nothing, and nor does time or another process that asks.
            d.clock.advance(60)
            assert await _valid(d) == await _valid(d) == before.contract_set_id

            await d.write("topic", {"partitions": 500})
            await d.do("alice", "retire", first.contract_id, first.revision, "replaced")
            second = await _register(d, "topic", 500)
            after = await _ask(d)
            assert before.status is after.status and before.revision == after.revision == second.revision == 1
            assert after.contract_set_id != before.contract_set_id

            # The caller's number is right, and so it cannot tell that the contract is not the one it means.
            held = await _call(d, _visibility(d).guard(d.scope()).validate, "resize", first.revision)
            assert held.status.value == "VALID" and held.contract_set_id == after.contract_set_id

    anyio.run(main)


def test_every_active_contract_counts(deployment, kind) -> None:
    """The number is only that of the newest one: the others can come, go and change without it."""
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            for source in ("a", "b", "c"):
                await d.write(source, {"partitions": 250})
            seen = []

            async def note(expected_revision: int = 1) -> None:
                seen.append(await _valid(d))
                assert (await _ask(d)).revision == expected_revision

            a = await _register(d, "a", 250)
            await note()
            b = await _register(d, "b", 250)
            await note()
            c = await _register(d, "c", 250)
            await note()
            renewed = await d.do("alice", "renew", a.contract_id, 1, d.clock.now() + 7200)
            await note()
            await d.do("alice", "retire", a.contract_id, renewed.contract_revision, "done")
            await note()
            # The newest one leaves; the number that is left is the same again.
            await d.do("alice", "retire", c.contract_id, 1, "done")
            await note()
            await d.do("alice", "retire", b.contract_id, 1, "done")
            assert len(set(seen)) == len(seen) == 6

            gone = await _ask(d)
            assert (gone.registered, gone.status.value, gone.contract_set_id) == (False, "UNKNOWN", None)

    anyio.run(main)


def test_only_a_valid_answer_has_one(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("topic", {"partitions": 250})
            contract = await _register(d, "topic", 250)
            before = await _valid(d)
            older = await _call(d, _visibility(d).guard(d.scope()).validate, "resize", 7)
            assert older.status.value == "STALE" and older.contract_set_id is None

            # There and back again: the same source and the same value, but the hold has to be cleared.
            await d.write("topic", {"partitions": 500})
            assert (await _ask(d)).contract_set_id is None
            await d.write("topic", {"partitions": 250})
            stale = await _ask(d)
            assert stale.status.value == "STALE" and stale.contract_set_id is None

            token = (await d.do("alice", "source", "topic")).revision
            await d.write("proof", "measured again", source_refs=[token])
            cleared = await d.do("alice", "revalidate", contract.contract_id, stale.revision, ["proof"])
            assert cleared.status.value == "VALID"
            assert await _valid(d) != before

            d.clock.advance(7200)
            expired = await _ask(d)
            assert expired.status.value == "EXPIRED" and expired.contract_set_id is None

    anyio.run(main)


def test_it_is_bound_to_the_principal_the_pipeline_and_the_task(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            for name in ("alice", "bob"):
                d.grant(name, pipelines=(PIPE, "second"))
            await d.write("topic", {"partitions": 250})
            await d.write("elsewhere", {"partitions": 250}, pipeline_id="second")
            await _register(d, "topic", 250)
            mine = await _valid(d)
            # Somebody else's contract is not announced and does not change mine.
            assert (await _ask(d, who="bob")).contract_set_id is None
            await _register(d, "topic", 250, who="bob")
            await _register(d, "topic", 250, task="other")
            await _register(d, "elsewhere", 250, pipeline="second")
            assert await _valid(d) == mine
            found = {mine, await _valid(d, who="bob"), await _valid(d, "other"), await _valid(d, pipeline="second")}
            assert len(found) == 4

            # The rows can only be told apart by the scope if the contract is the same one.
            with d.state.read() as connection:
                assert contract_set_id(connection, d.scope(), "resize") == mine
                assert contract_set_id(connection, d.scope("nobody"), "resize") is None

    anyio.run(main)


def test_a_revoked_principal_gets_nothing(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("topic", {"partitions": 250})
            await _register(d, "topic", 250)
            guard = _visibility(d).guard(d.scope())
            mine = (await _call(d, guard.validate, "resize")).contract_set_id
            d.directory.revoke("team", "alice")
            with pytest.raises(AccessDenied) as refused:
                await _call(d, guard.validate, "resize")
            assert str(mine) not in str(refused.value)
            # Let in to another pipeline only: still nothing about this one.
            d.grant("alice", pipelines=("second",))
            with pytest.raises(AccessDenied):
                await _call(d, guard.validate, "resize")

    anyio.run(main)


@pytest.mark.parametrize("how", ["restore", "copy"])
def test_a_restored_sidecar_does_not_bring_the_old_identity_back(deployment, kind, how) -> None:
    """The backup has the same contracts at the same revisions as when the identity was read."""
    async def main() -> None:
        async with deployment(kind) as d:
            scene = await _scene(d, kind)
            store = d.store

            async def ask(task: str = TASK, who: str = "alice") -> Any:
                return await _call(d, _visibility(d, store=store).guard(d.scope(who)).validate, task)

            _replace(scene, scene.enrolled, how)
            with pytest.raises(VisibilityUnavailable):
                await ask()
            with d.state.read() as connection:
                unreviewed = contract_set_id(connection, d.scope(), TASK)
            await scene.close()
            # The review held the contract, so there is no VALID answer until it is revalidated.
            held = await ask()
            assert held.status.value == "STALE" and held.contract_set_id is None
            source = (await scene.act("alice", "source", "basis")).revision
            await d.write("again", "measured after the recovery", source_refs=[source])
            row = scene.rows("SELECT contract_id, revision FROM contracts WHERE task=?", TASK)[0]
            assert (await scene.act("alice", "revalidate", *row, ["again"])).status.value == "VALID"
            assert (await ask()).contract_set_id not in (None, unreviewed)

    anyio.run(main)


def test_a_recovery_changes_it_even_if_no_contract_changed(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            scene = await _scene(d)

            def identities() -> tuple[str | None, str | None]:
                with d.state.read() as connection:
                    return (contract_set_id(connection, d.scope(), TASK),
                            contract_set_id(connection, d.scope("bob"), OTHER))

            _replace(scene, scene.enrolled)  # copied by hand: the rows are those of the backup
            copied = identities()
            _replace(scene, scene.enrolled, "restore")
            restored = identities()
            assert None not in (*copied, *restored)
            assert copied[0] != restored[0] and copied[1] != restored[1], "a restore is written down in the copy"

    anyio.run(main)


def test_an_answer_about_two_agreements_is_none(deployment, monkeypatch) -> None:
    """Replaced at the same revision while it is being checked: the first contract's answer is not given for the second."""
    from ncp.consistency.contracts import ContractRegistry

    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            await d.write("topic", {"partitions": 250})
            current = [(await _register(d, "topic", 250)).contract_id]
            real = ContractRegistry.validate
            busy = {"times": 0, "limit": 1}

            def validate(self: Any, contract_id: str, revision: int, **kwargs: Any) -> Any:
                found = real(self, contract_id, revision, **kwargs)
                if busy["times"] < busy["limit"]:
                    busy["times"] += 1
                    monkeypatch.setattr(ContractRegistry, "validate", real)
                    registry = ContractRegistry(d.state, self.sources, d.directory, d.clock)
                    registry.retire(current[-1], 1, "replaced", scope=d.scope())
                    current.append(registry.register("resize", [Assumption("p", "topic")], d.clock.now() + 3600,
                                                     d.scope()).contract_id)
                    monkeypatch.setattr(ContractRegistry, "validate", validate)
                return found

            monkeypatch.setattr(ContractRegistry, "validate", validate)
            guard = _visibility(d).guard(d.scope())
            once = guard.validate("resize")
            with d.state.read() as connection:
                assert once.status.value == "VALID"
                assert once.contract_set_id == contract_set_id(connection, d.scope(), "resize")
            busy.update(times=0, limit=9)
            always = guard.validate("resize")
            assert always.status.value == "UNKNOWN" and always.contract_set_id is None
            assert ("state_changed", None) in always.warnings

    anyio.run(main)


def test_every_interface_reports_it_and_no_contract_id(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            _bind(d)
            await d.write("topic", {"partitions": 250})
            contract = await _register(d, "topic", 250)
            expected = await _valid(d)
            mcp = Server(d)

            async def tool(name: str) -> dict[str, Any]:
                token = server._CURRENT_PRINCIPAL.set(mcp_principal(mcp, name))
                try:
                    return await mcp("ncp_knowledge_status", pipeline_id=PIPE, task_id="resize")
                finally:
                    server._CURRENT_PRINCIPAL.reset(token)

            found = await tool("alice")
            code, printed = await anyio.to_thread.run_sync(
                lambda: _cli(d, "status", "--pipeline", PIPE, "--task", "resize"))
            assert code == 0
            assert found["task"]["contract_set_id"] == printed["task"]["contract_set_id"] == expected
            assert contract.contract_id not in json.dumps([found, printed])
            assert found["task"]["authorizes_write"] is False
            # A reviewer is not the owner, and learns neither that there is a contract nor its name.
            other = await tool("rita")
            assert other["task"]["registered"] is False and other["task"]["contract_set_id"] is None

    anyio.run(main)


def test_principal_objects_do_not_matter(deployment) -> None:
    """The same grant given again, for example after a restart, is the same scope."""
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            await d.write("topic", {"partitions": 250})
            await _register(d, "topic", 250)
            before = await _valid(d)
            d.directory.grant("team", Principal("alice", "somebody-else", frozenset({PIPE, "x"}), frozenset()))
            assert await _valid(d) == before

    anyio.run(main)


def test_rows_that_look_alike_are_told_apart(deployment) -> None:
    """A file put back by hand can reach the same revision of the same contract by another change."""
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            await d.write("topic", {"partitions": 250})
            contract = await _register(d, "topic", 250)
            backup = d.state.backup(d.project / "backup.db")
            await d.do("alice", "renew", contract.contract_id, 1, d.clock.now() + 7200)
            first = await _valid(d)
            backup.replace(d.state.path)
            d.clock.advance(1)
            await d.do("alice", "renew", contract.contract_id, 1, d.clock.now() + 7200)
            assert (await _ask(d)).revision == 2 and await _valid(d) != first

            with d.state.transaction() as connection:
                mine = contract_set_id(connection, d.scope(), "resize")
                connection.execute("UPDATE contracts SET principal='bob'")
                assert contract_set_id(connection, d.scope("bob"), "resize") not in (None, mine)
                connection.execute("UPDATE contracts SET principal='alice'")

    anyio.run(main)
