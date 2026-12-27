"""PR 3A: one visibility decision, on every backend.

The first test is the reason this package exists: a hold placed through the
existing wrapper, on a chunk nobody edited, has to change the next snapshot.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import anyio
import pytest

from ncp.consistency import Assumption, Comparison, Sidecar
from ncp.consistency.errors import AccessDenied, StateError, TransitionRefused
from ncp.context_policy import AccessFilter
from ncp.insights.consensus import assess_support
from ncp.insights.coverage import Checklist, RequirementSpec, coverage
from ncp.insights.models import PolicyContextError, Snapshot
from ncp.insights.snapshot import UNRESOLVED_REFERENCE, capture_snapshot_async, capture_snapshot_sync
from ncp.integration import AsyncVisibility, Visibility, VisibilityUnavailable, bind_sidecar, store_identity
from ncp.integration.visibility import MAX_LINKS, Facts, Reason, decide, intersect_filters
from ncp.types import OutcomeRecord, SubconsciousChunk, TaskRecord

PIPE = "pipe"


def _bind(d: Any, **kwargs: Any) -> bool:
    return bind_sidecar(d.state, store=d.store, project=d.project, directory=d.directory,
                        scope=d.scope("rita"), **kwargs)


def _visibility(d: Any, **kwargs: Any) -> Any:
    options = {"store": d.store, "project": d.project, "directory": d.directory, "clock": d.clock, **kwargs}
    path = options.pop("path", d.state.path)
    return (AsyncVisibility if d.is_async else Visibility)(path, **options)


async def _call(d: Any, method: Any, *args: Any, **kwargs: Any) -> Any:
    return await method(*args, **kwargs) if d.is_async else method(*args, **kwargs)


async def _snapshot(d: Any, name: str = "alice", *, guarded: bool = True, pipeline: str = PIPE, **kwargs: Any) -> Snapshot:
    options = {"scope_id": pipeline, "policy_revision": "p1", "as_of": datetime.now(timezone.utc), **kwargs}
    if guarded:
        options["guard"] = _visibility(d).guard(d.scope(name, pipeline))
    else:
        options |= {"pipeline_id": pipeline, "visible_pipelines": (pipeline,)}
    if d.is_async:
        return await capture_snapshot_async(d.store, **options)
    return capture_snapshot_sync(d.store, **options)


def _ids(snapshot: Snapshot) -> list[str]:
    return sorted(o.id for o in snapshot.observations)


async def _outcome(d: Any, outcome_id: str, *chunk_ids: str, **fields: Any) -> None:
    await d.raw("record_outcome", OutcomeRecord(
        outcome_id=outcome_id, turn_id=f"t_{outcome_id}", chunk_ids=list(chunk_ids), success=True, **fields))


# -- the boundary ---------------------------------------------------------


def test_hold_through_the_wrapper_changes_the_next_snapshot(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            # Independently collected, so together they are two sources.
            await d.write("claim", "SECRET-TEXT partitions=250", conditions=["key:partitions", "source_event:e1"])
            await d.write("other", "partitions=250 too", conditions=["key:partitions", "source_event:e2"])
            await d.write("copy", "partitions=250 short", raw_ref="claim", conditions=["source_event:e3"])
            await d.write("citing", "cites it", source_refs=["claim"], conditions=["source_event:e4"])
            await _outcome(d, "good", "other")
            await _outcome(d, "tainted", "claim", "other")

            before = await _snapshot(d)
            assert _ids(before) == ["citing", "claim", "copy", "other"]
            assert assess_support("c", ["claim", "other"], before).status == "INDEPENDENT"
            text = await d.content("claim")

            revision = await d.quarantine("claim")
            held = await _snapshot(d)
            assert _ids(held) == ["citing", "other"]
            assert [o.outcome_id for o in held.outcomes] == ["good"]
            support = assess_support("c", ["claim", "other"], held)
            assert support.roots == ("other",) and support.supporting_count == 1
            # No text, id, count or reason of what was left out.
            dumped = held.model_dump_json()
            assert '"claim"' not in dumped and "copy" not in dumped and "SECRET" not in dumped
            assert "quarantine" not in dumped.replace('"quarantined":false', "") and "held" not in dumped
            assert await d.content("claim") == text, "the evidence itself is untouched"
            # Somebody who bypasses the integration sees what they saw before.
            assert "claim" in _ids(await _snapshot(d, guarded=False))

            proof = await d.release("claim", revision)
            restored = await _snapshot(d)
            assert _ids(restored) == sorted(["citing", "claim", "copy", "other", proof])
            assert {o.outcome_id for o in restored.outcomes} == {"good", "tainted"}
            assert assess_support("c", ["claim", "other"], restored).status == "INDEPENDENT"
            assert await d.content("claim") == text

    anyio.run(main)


def test_resolve_agrees_for_every_way_to_name_a_held_chunk(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("original", "long text", )
            await d.write("filtered", "short text", raw_ref="original")
            await d.write("twice", "shorter", raw_ref="filtered")
            await d.write("free", "unrelated")
            guard = _visibility(d).guard(d.scope())
            names = ["original", "filtered", "twice", "free", "missing"]
            seen = await _call(d, guard.resolve, names)
            assert set(seen.records) == {"original", "filtered", "twice", "free"} and seen.complete

            await d.quarantine("original")
            seen = await _call(d, guard.resolve, names)
            assert set(seen.records) == {"free"} and seen.complete
            assert seen.internal_reasons["twice"] is Reason.HELD
            assert "held" not in repr(seen) and "original" not in repr(seen)

    anyio.run(main)


def test_hold_follows_a_merge(deployment, kind) -> None:
    """The held chunk is merged away afterwards: neither its id nor the keeper's gets it back."""
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            for name in ("a", "b"):
                await d.write(name, "identical text about kafka partitions", layer="semantic")
            await d.write("free", "nothing to do with it at all")
            await d.quarantine("a")
            await _merge(d, "a", "b")
            guard = _visibility(d).guard(d.scope())
            seen = await _call(d, guard.resolve, ["a", "b", "free"])
            assert set(seen.records) == {"free"}
            assert _ids(await _snapshot(d)) == ["free"]

    anyio.run(main)


def test_merged_id_resolves_to_its_keeper(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("a", "identical text about kafka partitions")
            await d.write("b", "identical text about kafka partitions")
            await _merge(d, "a", "b")
            seen = await _call(d, _visibility(d).guard(d.scope()).resolve, ["a"])
            assert seen.records["a"].chunk.chunk_id == "b"

    anyio.run(main)


async def _merge(d: Any, loser: str, keeper: str) -> None:
    """What consolidation leaves behind: a tombstoned row and an alias."""
    if type(d.store).__name__ == "SQLiteStore":
        import sqlite3

        with sqlite3.connect(d.store.path) as connection:
            connection.execute("INSERT INTO chunk_aliases (alias_id, target_id, reason, created_at) VALUES (?,?,'merged',0)", (loser, keeper))
            connection.execute("DELETE FROM chunks WHERE chunk_id=?", (loser,))
        return
    import psycopg

    table = f"{d.store.schema}.{d.store.table_prefix}"
    with psycopg.connect(d.store.dsn, autocommit=True) as connection:
        connection.execute(
            f"INSERT INTO {table}chunk_aliases (alias_id, target_id, reason, created_at) VALUES (%s,%s,'merged',0)", (loser, keeper))
        connection.execute(f"DELETE FROM {table}chunks WHERE chunk_id=%s", (loser,))


def test_held_source_cannot_be_laundered_through_a_derived_chunk(deployment, kind) -> None:
    """The derivation is known only from a typed edge, which a snapshot does not otherwise follow."""
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("root", "observed", conditions=["source_event:e1"])
            await d.write("derived", "concluded", conditions=["source_event:e2"])
            await d.write("other", "observed", conditions=["source_event:e3"])
            await d.edge("derived", "root")
            await d.quarantine("root")
            snapshot = await _snapshot(d)
            assert _ids(snapshot) == ["derived", "other"]
            support = assess_support("c", ["derived", "other"], snapshot)
            assert support.status == "UNKNOWN" and support.incomplete
            assert "root" not in json.dumps(support.to_dict()).replace("roots", "")

    anyio.run(main)


def test_hidden_references_are_replaced_by_one_marker(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("held_one", "x")
            await d.write("foreign", "y", pipeline_id="elsewhere")
            await d.write("objection", "no", written_by="mallory")
            token = f"held_one@{'0' * 16}"
            await d.write("claim", "z", source_refs=[token, "foreign", "never-existed", "https://example.com/a?b=c"],
                          conditions=["dissent_from:held_one"])
            await d.edge("objection", "claim", "contradicts")
            await d.quarantine("held_one")
            await d.quarantine("objection")
            [claim] = (await _snapshot(d)).observations
            assert claim.id == "claim"
            assert claim.parent_ids == (UNRESOLVED_REFERENCE,)
            assert claim.contradicted_by == () and claim.dissent_from is None

    anyio.run(main)


def test_enabled_without_holds_gives_the_same_snapshot(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("root", "observed", conditions=["source_event:e1", "key:k"])
            await d.write("derived", "concluded", caused_by="root", source_refs=["root"])
            await d.write("against", "no", conditions=["dissent_from:root"])
            await d.edge("against", "root", "contradicts")
            await _outcome(d, "o", "root", "derived")
            as_of = datetime.now(timezone.utc)
            plain = await _snapshot(d, guarded=False, as_of=as_of, principal_id="alice")
            protected = await _snapshot(d, as_of=as_of)
            # The async loader derives observed_at from the clock, so two captures differ slightly.
            ignore = {"observations": {"__all__": {"observed_at"}}} if d.is_async else None
            assert protected.model_dump(exclude=ignore) == plain.model_dump(exclude=ignore)

    anyio.run(main)


def test_tasks_do_not_name_unreadable_results(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            for name in ("claim", "free"):
                await d.write(name, name)
            await d.raw("create_task", TaskRecord(task_id="job", pipeline_id=PIPE, slot="s", title="t",
                                                  status="done", created_by="seed", result_chunk_ids=["claim", "free"]))
            assert [set(t.affected_ids) for t in (await _snapshot(d)).tasks] == [{"claim", "free"}]
            await d.quarantine("claim")
            assert [t.affected_ids for t in (await _snapshot(d)).tasks] == [("free",)]

    anyio.run(main)


# -- isolation ------------------------------------------------------------


def test_two_principals_and_two_visible_pipelines(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            d.grant("alice", pipelines=("pipe", "side"))
            d.grant("carol", pipelines=("side",))
            d.grant("rita", reviewer=True, pipelines=("pipe", "side"))
            await d.write("mine", "a")
            await d.write("beside", "b", pipeline_id="side")
            await d.write("shared", "c", pipeline_id="side", scope="global")
            await _outcome(d, "ok", "mine", "shared")
            await _outcome(d, "mixed", "mine", "beside")
            await _outcome(d, "foreign", "beside")

            # Alice may read both pipelines but asked for one.
            asked = await _snapshot(d)
            assert _ids(asked) == ["mine"] and [o.outcome_id for o in asked.outcomes] == ["ok"]
            seen = await _call(d, _visibility(d).guard(d.scope()).resolve, ["mine", "beside", "shared"])
            assert set(seen.records) == {"mine", "shared"}
            theirs = await _call(d, _visibility(d).guard(d.scope("carol", "side")).resolve, ["mine", "beside", "shared"])
            assert set(theirs.records) == {"beside", "shared"}
            with pytest.raises(AccessDenied):
                await _snapshot(d, "carol")

            # A hold is an act of one pipeline: it does not reach into the other.
            await d.quarantine("beside", pipeline="side")
            assert _ids(await _snapshot(d)) == ["mine"]
            assert _ids(await _snapshot(d, "carol", pipeline="side")) == ["shared"]

    anyio.run(main)


def test_access_is_looked_up_again_and_filters_only_narrow(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            await d.write("strong", "a", base_trust=0.8)
            await d.write("weak", "b", base_trust=0.3)
            visibility = _visibility(d)
            guard = visibility.guard(d.scope(), access_filter=AccessFilter(min_trust=0.1))
            assert set(guard.resolve(["strong", "weak"]).records) == {"strong", "weak"}
            d.grant("alice", access_filter=AccessFilter(min_trust=0.5))
            assert set(guard.resolve(["strong", "weak"]).records) == {"strong"}
            assert guard.boundary().access_filter.min_trust == 0.5
            d.directory.revoke("team", "alice")
            with pytest.raises(AccessDenied):
                guard.resolve(["strong"])

    anyio.run(main)


def test_snapshot_arguments_cannot_change_the_guards_scope(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            await d.write("a", "a")
            for wrong in ({"principal_id": "bob"}, {"pipeline_id": "side"}):
                with pytest.raises(PolicyContextError):
                    await _snapshot(d, **wrong)
            assert _ids(await _snapshot(d, visible_pipelines=("side",))) == []
            assert _ids(await _snapshot(d, access_filter=AccessFilter(min_trust=0.9))) == []

    anyio.run(main)


def test_marker_adds_a_hold_and_clearing_it_lifts_none(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            await d.write("marked", "a", conditions=["status:quarantined"])
            await d.write("claim", "b", conditions=["status:quarantined"])
            guard = _visibility(d).guard(d.scope())
            assert not guard.resolve(["marked", "claim"]).records
            await d.quarantine("claim")
            await d.write("claim", "b", conditions=[])
            await d.write("marked", "a", conditions=[])
            assert set(guard.resolve(["marked", "claim"]).records) == {"marked"}

    anyio.run(main)


# -- task validation ------------------------------------------------------


def test_a_stale_contract_warns_its_task_and_hides_nothing(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("topic", {"partitions": 250})
            contract = await d.do("alice", "register", "resize", [
                Assumption("p", "topic", Comparison.equals("partitions", 250))], d.clock.now() + 3600)
            alice = _visibility(d).guard(d.scope())
            check = await _call(d, alice.validate, "resize", contract.revision)
            assert (check.status.value, check.registered, check.requires_revalidation) == ("VALID", True, False)
            assert check.authorizes_write is False

            await d.write("topic", {"partitions": 500})
            check = await _call(d, alice.validate, "resize", contract.revision)
            assert check.status.value == "STALE" and check.requires_revalidation
            assert ("comparison_failed", "p") in check.warnings
            # The new fact is valid; nobody else's work is affected.
            bob = _visibility(d).guard(d.scope("bob"))
            assert "topic" in (await _call(d, bob.resolve, ["topic"]))
            assert "topic" in _ids(await _snapshot(d, "bob"))
            other = await _call(d, bob.validate, "resize", 1)
            assert (other.status.value, other.registered, other.requires_revalidation) == ("UNKNOWN", False, False)

    anyio.run(main)


def test_task_validation_does_not_say_a_source_is_held(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            for source in ("held", "gone"):
                await d.write(source, "x")
                await d.do("alice", "register", f"uses_{source}", [Assumption("s", source)], d.clock.now() + 3600)
            await d.quarantine("held")
            await d.raw("tombstone", "gone")
            guard = _visibility(d).guard(d.scope())
            held, gone = (guard.validate(f"uses_{s}") for s in ("held", "gone"))
            assert held.warnings == gone.warnings == (("evidence_unavailable", "s"),)
            assert held.status is gone.status and held.requires_revalidation

    anyio.run(main)


# -- a sidecar that cannot be trusted ----------------------------------------


def test_reads_stop_without_the_right_sidecar_and_recover(deployment, tmp_path: Path) -> None:
    async def main() -> None:
        async with deployment() as d:
            await d.write("claim", "x")
            guard = _visibility(d).guard(d.scope())
            with pytest.raises(VisibilityUnavailable) as unbound:
                guard.resolve(["claim"])
            assert str(d.project) not in str(unbound.value), "the message names no path"
            _bind(d)
            await d.quarantine("claim")
            assert not guard.resolve(["claim"]).records

            path, away = d.state.path, d.state.path.with_suffix(".away")
            os.rename(path, away)
            for read in (lambda: guard.resolve(["claim"]), lambda: guard.validate("t")):
                with pytest.raises(VisibilityUnavailable):
                    read()
            with pytest.raises(VisibilityUnavailable):
                await _snapshot(d)
            assert not path.exists(), "a protected read never creates a sidecar"

            # An empty new one is not bound, so it is not mistaken for "nothing is held".
            Sidecar(path)
            with pytest.raises(VisibilityUnavailable):
                guard.resolve(["claim"])
            path.write_bytes(b"not a database" * 100)
            with pytest.raises(VisibilityUnavailable):
                guard.resolve(["claim"])

            os.replace(away, path)
            assert not guard.resolve(["claim"]).records
            os.chmod(path, 0o644)
            with pytest.raises(VisibilityUnavailable):
                guard.resolve(["claim"])
            os.chmod(path, 0o600)
            assert not guard.resolve(["claim"]).records

    anyio.run(main)


def test_binding_is_checked_against_project_and_store(deployment, tmp_path: Path) -> None:
    async def main() -> None:
        async with deployment() as d:
            await d.write("claim", "x")
            with pytest.raises(AccessDenied):
                bind_sidecar(d.state, store=d.store, project=d.project, directory=d.directory, scope=d.scope("alice"))
            assert _bind(d) is True and _bind(d) is False
            with pytest.raises(VisibilityUnavailable):
                _visibility(d, project=tmp_path).guard(d.scope()).resolve(["claim"])
            elsewhere = type(d.store)(tmp_path / "other.db")
            with pytest.raises(VisibilityUnavailable):
                _visibility(d, store=elsewhere).guard(d.scope()).resolve(["claim"])
            with pytest.raises(TransitionRefused):
                bind_sidecar(d.state, store=elsewhere, project=d.project, directory=d.directory, scope=d.scope("rita"))
            assert bind_sidecar(d.state, store=elsewhere, project=d.project, directory=d.directory,
                                scope=d.scope("rita"), replace=True)
            with pytest.raises(VisibilityUnavailable):
                _visibility(d).guard(d.scope()).resolve(["claim"])

    anyio.run(main)


def test_binding_adds_no_schema(deployment) -> None:
    """A package without this module can still open the file, so a rollback keeps the holds."""
    async def main() -> None:
        async with deployment() as d:
            version = d.state.schema_version()
            _bind(d)
            assert Sidecar(d.state.path, read_only=True).schema_version() == version == 1

    anyio.run(main)


def test_import_starts_nothing(tmp_path: Path) -> None:
    code = "import threading, ncp.integration; print(threading.active_count())"
    done = subprocess.run([sys.executable, "-c", code], cwd=tmp_path, capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "1" and not list(tmp_path.iterdir())


def test_store_identity_ignores_credentials() -> None:
    class Store:
        schema, table_prefix = "ncp", "ncp_"

        def __init__(self, dsn: str) -> None:
            self.dsn = dsn

    pytest.importorskip("psycopg")
    one = store_identity(Store("postgresql://a:one@db:5432/ncp"))
    assert one == store_identity(Store("host=db dbname=ncp user=b password=two"))
    assert one != store_identity(Store("postgresql://a:one@db:5432/other"))


def test_opening_without_create_never_makes_a_file(tmp_path: Path) -> None:
    path = tmp_path / "s.db"
    with pytest.raises(StateError):
        Sidecar(path, create=False)
    state = Sidecar(path)
    again = Sidecar(path, create=False)
    os.unlink(path)
    with pytest.raises(StateError):
        again.schema_version()
    assert not path.exists()
    assert state.path == path


# -- the pure decision ----------------------------------------------------


def _facts(chunks: list[SubconsciousChunk], aliases: dict[str, str] | None = None, held: set[str] = frozenset()) -> Facts:
    records = {c.chunk_id: {"chunk": c, "tombstoned": False} for c in chunks}
    return Facts(records, aliases or {}, frozenset(records) | frozenset(aliases or {}), frozenset(held))


def _chunk(chunk_id: str, **fields: Any) -> SubconsciousChunk:
    return SubconsciousChunk(**{"chunk_id": chunk_id, "layer": "semantic", "content": "x", "src": "tool_result",
                                "pipeline_id": PIPE, **fields})


def test_decide_guards_cycles_and_unfollowed_links(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            grant = d.directory.lookup("team", "alice")
            options: dict[str, Any] = {"grant": grant, "pipeline_id": PIPE, "access_filter": None, "as_of": 100.0}
            loop = _facts([_chunk("c")], {"a": "b", "b": "a"})
            assert decide("a", loop, **options) == (None, Reason.UNRESOLVED, False)
            copies = _facts([_chunk("x", raw_ref="y"), _chunk("y", raw_ref="x")], held={"z"})
            assert decide("x", copies, **options)[0] is not None, "a cycle of copies ends the walk"
            unread = replace(_facts([_chunk("x", raw_ref="far")], held={"z"}))
            assert decide("x", unread, **options) == (None, Reason.UNRESOLVED, False)
            old = _facts([_chunk("x", valid_to=50.0), _chunk("y", superseded_by="z")])
            assert decide("x", old, **options)[0].stale and decide("y", old, **options)[0].stale
            assert not decide("x", old, **{**options, "as_of": 40.0})[0].stale

    anyio.run(main)


def test_long_chain_is_left_out_and_reported_incomplete(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            await d.write("c0", "x")
            for n in range(1, MAX_LINKS + 3):
                await d.write(f"c{n}", f"x{n}", raw_ref=f"c{n - 1}")
            await d.write("bad", "y")
            guard = _visibility(d).guard(d.scope())
            far = f"c{MAX_LINKS + 2}"
            assert far in guard.resolve([far]), "copies matter only while something is held"
            await d.quarantine("bad")
            seen = guard.resolve([far])
            assert not seen.records and not seen.complete
            seen = guard.resolve(["c3"])
            assert set(seen.records) == {"c3"} and seen.complete

    anyio.run(main)


def test_store_reads_do_not_grow_with_the_number_of_ids(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            names = [await d.write(f"n{i}", f"fact {i}") for i in range(60)]
            await d.quarantine("n0")
            calls: list[str] = []

            class Counting:
                path, config = d.store.path, d.store.config

                def __getattr__(self, name: str) -> Any:
                    def call(*args: Any, **kwargs: Any) -> Any:
                        calls.append(name)
                        return getattr(d.store, name)(*args, **kwargs)
                    return call

            guard = _visibility(d, store=Counting()).guard(d.scope())
            guard.resolve(names[:2])
            few = len(calls)
            calls.clear()
            assert len(guard.resolve(names).records) == 59
            assert len(calls) == few

    anyio.run(main)


def test_intersected_filters_allow_only_what_both_allow() -> None:
    left = AccessFilter(pipelines=frozenset({"a", "b"}), min_trust=0.2)
    right = AccessFilter(pipelines=frozenset({"b"}), min_trust=0.6, require_verified=True)
    both = intersect_filters(left, right)
    assert both == AccessFilter(pipelines=frozenset({"b"}), min_trust=0.6, require_verified=True)
    assert intersect_filters(None, right) is right
    nothing = intersect_filters(AccessFilter(pipelines=frozenset({"a"})), AccessFilter(pipelines=frozenset({"b"})))
    assert nothing.pipelines == frozenset() and not nothing.allows_pipeline("a")


def test_coverage_reports_a_held_requirement_as_missing(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            await d.write("claim", "x", conditions=["key:partitions", "source_event:e1"])
            checklist = Checklist(checklist_id="cl", version="1", requirements=(RequirementSpec(key="partitions", scope_id=PIPE),))
            assert not coverage(checklist, await _snapshot(d), datetime.now(timezone.utc)).missing
            await d.quarantine("claim")
            result = coverage(checklist, await _snapshot(d), datetime.now(timezone.utc))
            assert [f.key for f in result.missing] == ["partitions"]
            assert "claim" not in json.dumps(result.to_dict())

    anyio.run(main)
