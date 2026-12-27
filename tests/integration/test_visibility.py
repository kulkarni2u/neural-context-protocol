"""PR 3A: one visibility decision, on every backend.

The first test is the reason this package exists: a hold placed through the
existing wrapper, on a chunk nobody edited, has to change the next snapshot.
"""

from __future__ import annotations

import hashlib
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
from ncp.consistency.errors import AccessDenied, InvalidInput, StateError, TransitionRefused
from ncp.context_policy import AccessFilter
from ncp.insights.consensus import assess_support
from ncp.insights.coverage import Checklist, RequirementSpec, coverage
from ncp.insights.models import PolicyContextError, Snapshot
from ncp.insights.snapshot import UNRESOLVED_REFERENCE, capture_snapshot_async, capture_snapshot_sync
from ncp.integration import AsyncVisibility, Visibility, VisibilityUnavailable, bind_sidecar, store_identity
from ncp.integration.visibility import MAX_LINKS, Facts, Reason, decide, intersect_filters
from ncp.types import ChunkEdge, OutcomeRecord, SubconsciousChunk, TaskRecord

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


async def _merge(d: Any, loser: str, keeper: str | None) -> None:
    """What consolidation leaves behind: no row, and an alias. Without ``keeper``, a plain deletion."""
    if type(d.store).__name__ == "SQLiteStore":
        import sqlite3

        with sqlite3.connect(d.store.path) as connection:
            if keeper:
                connection.execute("INSERT INTO chunk_aliases (alias_id, target_id, reason, created_at) VALUES (?,?,'merged',0)", (loser, keeper))
            connection.execute("DELETE FROM chunks WHERE chunk_id=?", (loser,))
        return
    import psycopg

    table = f"{d.store.schema}.{d.store.table_prefix}"
    with psycopg.connect(d.store.dsn, autocommit=True) as connection:
        if keeper:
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


def test_hold_reaches_every_descendant(deployment, kind) -> None:
    """Typed edges only, two hops, by way of a chunk that is not in the snapshot itself."""
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("root", "observed", conditions=["source_event:e0"])
            await d.write("between", "x", source_refs=["root"])
            for n, name in enumerate(("far", "refined", "other"), 1):
                await d.write(name, name, conditions=[f"source_event:e{n}"])
            await d.edge("far", "between")
            await d.edge("refined", "root", "refines")
            # The newest three only: the chunk in between is not listed.
            before = await _snapshot(d, limit=3)
            assert _ids(before) == ["far", "other", "refined"]
            assert assess_support("c", ["far", "other"], before).status == "INDEPENDENT"
            await d.quarantine("root")
            held = await _snapshot(d, limit=3)
            for name in ("far", "refined"):
                support = assess_support("c", [name, "other"], held)
                assert support.status == "UNKNOWN" and support.incomplete, name

    anyio.run(main)


def test_a_hold_covers_every_copy_there_is(deployment, kind) -> None:
    """Also one that later loses its link to the held chunk by a deletion, a merge or a rewrite."""
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("original", "long text")
            await d.write("filtered", "short text", raw_ref="original")
            for name in ("orphan", "merged", "rewritten"):
                await d.write(name, f"text {name}", raw_ref="filtered")
            await d.write("keeper", "text merged")
            guard = _visibility(d).guard(d.scope())
            names = ["original", "filtered", "orphan", "merged", "rewritten"]
            # Held at the far end of the chain: the original is the same text.
            revision = await d.quarantine("orphan")
            assert not (await _call(d, guard.resolve, names)).records
            await _merge(d, "merged", "keeper")
            await d.write("rewritten", "text rewritten", raw_ref=None)
            await _merge(d, "filtered", None)
            assert not (await _call(d, guard.resolve, [*names, "keeper"])).records
            await d.release("orphan", revision)
            assert set((await _call(d, guard.resolve, names)).records) == {"original", "orphan", "merged", "rewritten"}

    anyio.run(main)


def test_a_limited_snapshot_does_not_tell_that_something_was_left_out(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            for n in range(6):
                await d.write(f"n{n}", f"fact {n}")
            for name in ("n5", "n2"):
                await d.quarantine(name)
            seen = [((await _snapshot(d, limit=limit)).search_complete, _ids(await _snapshot(d, limit=limit)))
                    for limit in (1, 3, 4, 5, 6)]
            assert seen == [(False, ["n4"]), (False, ["n1", "n3", "n4"])] + [(True, ["n0", "n1", "n3", "n4"])] * 3

    anyio.run(main)


def test_metadata_cannot_name_a_held_chunk(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("held_one", "x")
            await d.write("claim", "y", conditions=[
                f"{name}:held_one" for name in ("claim_id", "source_event", "key", "provider", "revision", "value_digest")])
            await d.write("odd", "z", caused_by="held_one", evidence_id="held_one")
            assert "held_one" in (await _snapshot(d)).model_dump_json()
            await d.quarantine("held_one")
            snapshot = await _snapshot(d)
            assert _ids(snapshot) == ["claim", "odd"] and "held_one" not in snapshot.model_dump_json()

    anyio.run(main)


def test_a_chunk_cannot_pose_as_the_marker(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            await d.write("held_one", "x")
            await d.write("derived", "y", source_refs=["held_one"], conditions=["source_event:e1"])
            await d.write("other", "z", conditions=["source_event:e2"])
            await d.write(UNRESOLVED_REFERENCE, "forged", conditions=["source_event:e9"])
            await d.quarantine("held_one")
            snapshot = await _snapshot(d)
            assert _ids(snapshot) == ["derived", "other"]
            assert assess_support("c", ["derived", "other"], snapshot).status == "UNKNOWN"

    anyio.run(main)


def test_the_version_that_was_judged_is_the_one_shown(deployment, kind) -> None:
    """A copy that is rewritten between loading and judging must not get its old text published."""
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("original", "long text")
            await d.write("late", "copied text", conditions=["key:old"])
            await d.quarantine("original")
            guard = _visibility(d).guard(d.scope())
            target = guard.sync.visibility if d.is_async else guard.visibility
            load = target._load
            rewritten = SubconsciousChunk(chunk_id="late", layer="semantic", content="new text", src="tool_result",
                                          written_by="seed", pipeline_id=PIPE, conditions=["key:new"])

            def rewrite_first(*args: Any) -> Any:
                target.sources.store.write(rewritten, allow_duplicate=True)
                return load(*args)

            target._load = rewrite_first
            options = {"scope_id": PIPE, "policy_revision": "p1", "as_of": datetime.now(timezone.utc),
                       "seed_ids": ["late"], "guard": guard}
            snapshot = await capture_snapshot_async(d.store, **options) if d.is_async else capture_snapshot_sync(
                d.store, **options)
            # The new key was not checked with the others, so it is withheld, not shown.
            assert [o.key for o in snapshot.observations] == [UNRESOLVED_REFERENCE]
            assert [o.value_digest for o in snapshot.observations] == [hashlib.sha256(b"new text").hexdigest()[:16]]

    anyio.run(main)


def test_a_snapshot_of_another_store_is_refused(deployment, tmp_path: Path) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            other = type(d.store)(tmp_path / "copy.db")
            with pytest.raises(VisibilityUnavailable):
                capture_snapshot_sync(other, scope_id=PIPE, policy_revision="p1", as_of=datetime.now(timezone.utc),
                                      guard=_visibility(d).guard(d.scope()))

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
            assert protected.model_dump() == plain.model_dump()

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


def test_a_stricter_request_leaves_no_trace_of_what_it_excludes(deployment, kind) -> None:
    """One decision for observations and for everything that names them (review finding P3A-01)."""
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("weak", "partitions=250", base_trust=0.1, conditions=["key:partitions", "source_event:e1"])
            good = {"base_trust": 0.9, "conditions": ["key:partitions", "source_event:e2"]}
            await d.write("strong", "partitions=250 again", source_refs=["weak"], **good)
            await d.write("grandchild", "partitions=250 later", source_refs=["strong"], **good)
            await d.write("linked", "partitions=250 by edge", **good)
            await d.edge("linked", "weak", "refines")
            await d.write("disputed", "partitions=250 disputed", **good)
            await d.edge("weak", "disputed", "contradicts")
            await d.write("everywhere", "partitions=250 global", scope="global", source_refs=["strong"], **good)
            await _outcome(d, "mixed", "strong", "weak")
            await _outcome(d, "clean", "disputed")
            await d.raw("create_task", TaskRecord(task_id="work", pipeline_id=PIPE, slot="s", title="t", status="open",
                                                  created_by="seed", result_chunk_ids=["disputed", "weak"]))
            spec = Checklist(checklist_id="c", version="1", requirements=[
                RequirementSpec(key="partitions", scope_id=PIPE, min_roots=2)])

            def report(snapshot: Snapshot) -> str:
                return json.dumps(coverage(spec, snapshot, datetime.now(timezone.utc)).to_dict())

            strict = await _snapshot(d, access_filter=AccessFilter(min_trust=0.8))
            seen = {o.id: o for o in strict.observations}
            assert '"weak"' not in strict.model_dump_json() and '"weak"' not in report(strict)
            for child in ("strong", "linked", "grandchild"):
                assert UNRESOLVED_REFERENCE in seen[child].parent_ids
                support = assess_support("c", [child], strict)
                assert support.independent_count == 0 and support.status == "UNKNOWN", f"{child} is not independent"
            assert seen["disputed"].contradicted_by == ()
            assert [t.affected_ids for t in strict.tasks] == [("disputed",)]
            assert [o.outcome_id for o in strict.outcomes] == ["clean"]

            # What was excluded cannot be counted either: it takes no place in a bounded listing.
            exact = await _snapshot(d, access_filter=AccessFilter(min_trust=0.8), limit=len(seen))
            assert set(_ids(exact)) == set(seen) and exact.search_complete

            # Leaving the pipeline out narrows in the same way.
            elsewhere = await _snapshot(d, visible_pipelines=("other",), seed_ids=["everywhere", "strong"])
            assert _ids(elsewhere) == ["everywhere"]
            assert '"strong"' not in elsewhere.model_dump_json()

            full = {o.id: o for o in (await _snapshot(d)).observations}
            assert set(full) == {*seen, "weak"}
            assert full["strong"].parent_ids == ("weak",) and full["disputed"].contradicted_by == ("weak",)
            assert [t.affected_ids for t in (await _snapshot(d)).tasks] == [("disputed", "weak")]
            assert '"weak"' in report(await _snapshot(d))

    anyio.run(main)


@pytest.mark.parametrize("hide", ["filter", "hold"])
def test_hidden_items_do_not_push_out_readable_ones(deployment, kind, hide) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            for n, name in enumerate(("claim", "other", "objector")):
                await d.write(name, f"text of {name}", conditions=[f"source_event:e{n}"])
            await d.edge("objector", "claim", "contradicts")
            await _outcome(d, "good", "claim")
            await d.write("hidden", "hidden", base_trust=0.1)
            copies = [await d.write(f"copy{n}", f"hidden {n}", base_trust=0.1, raw_ref="hidden") for n in range(8)]
            # More, and newer, than any bounded read of a snapshot takes.
            await d.raw("add_chunk_edges", [
                ChunkEdge(src_chunk_id=c, dst_chunk_id="claim", edge_type="contradicts", edge_id=f"{c}_{n}")
                for n in range(30) for c in copies])
            for n in range(5):
                await _outcome(d, f"bad{n}", "hidden")
            if hide == "hold":
                await d.quarantine("hidden")
            strict = AccessFilter(min_trust=0.5) if hide == "filter" else None
            seen = await _snapshot(d, access_filter=strict, limit=3)
            assert {o.id: o for o in seen.observations}["claim"].contradicted_by == ("objector",)
            assert assess_support("c", ["claim", "other"], seen).status == "CONTESTED"
            assert [o.outcome_id for o in seen.outcomes] == ["good"] and seen.search_complete

    anyio.run(main)


@pytest.mark.parametrize("change", ["delete", "touch", "always"])
def test_a_listing_that_shifts_between_two_pages_is_started_again(deployment, monkeypatch, change) -> None:
    async def main() -> None:
        async with deployment() as d:
            _bind(d)
            await d.write("last", "on the second page")
            for n in range(205):
                await d.write(f"n{n:03d}", f"fact {n}")
            real, pages = d.store.list_chunks, []

            def listing(**kwargs: Any) -> Any:
                page = real(**kwargs)
                pages.append(kwargs["offset"])
                if change == "touch" and len(pages) == 1:
                    page["chunks"][0] = {"chunk_id": "n004"}  # stands for: moved to the front since
                elif change != "touch" and kwargs["offset"] == 0 and (change == "always" or len(pages) == 1):
                    d.store.tombstone(page["chunks"][0]["chunk_id"])
                return page

            monkeypatch.setattr(d.store, "list_chunks", listing)
            seen = await _snapshot(d)
            if change == "always":
                assert not seen.search_complete and seen.search_reasons == ("bounded_chunk_scan",)
            else:
                assert "last" in _ids(seen) and seen.search_complete and pages.count(0) == 2

    anyio.run(main)


def test_a_chunk_left_out_for_its_long_chain_makes_the_snapshot_incomplete(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("claim", "claim")
            await d.write("c0", "x", pipeline_id="elsewhere")
            for n in range(1, MAX_LINKS + 2):
                await d.write(f"c{n}", f"x{n}", raw_ref=f"c{n - 1}", pipeline_id="elsewhere")
            await d.write("objector", "I object", raw_ref=f"c{MAX_LINKS + 1}")
            seen = await _snapshot(d)
            assert _ids(seen) == ["claim"]
            assert not seen.search_complete and seen.search_reasons == ("unresolved_references",)

    anyio.run(main)


def test_a_held_seed_looks_like_a_missing_one_whatever_is_behind_it(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("p0", "x")
            for n in range(1, 70):
                await d.write(f"p{n}", f"x{n}", source_refs=[f"p{n - 1}"])
            await d.write("top", "secret", source_refs=["p69"])
            await d.write("child", "cites it", source_refs=["top"])
            await d.write("orphan", "cites nothing real", source_refs=["never-there"])
            await d.quarantine("top")
            for held, missing in (("top", "never-there"), ("child", "orphan")):
                one, two = [await _snapshot(d, seed_ids=[seed]) for seed in (held, missing)]
                assert (one.search_complete, one.search_reasons) == (two.search_complete, two.search_reasons)
                assert [o.parent_ids for o in one.observations] == [o.parent_ids for o in two.observations]

    anyio.run(main)


def test_the_marker_reaches_a_child_through_a_merged_id(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            await d.write("source", "the source")
            await d.write("keeper", "same text", source_refs=["source"])
            await d.write("old", "same text")
            await d.write("child", "cites old", source_refs=["old"])
            await _merge(d, "old", "keeper")
            await d.quarantine("source")
            seen = {o.id: o for o in (await _snapshot(d)).observations}
            assert UNRESOLVED_REFERENCE in seen["keeper"].parent_ids and UNRESOLVED_REFERENCE in seen["child"].parent_ids

    anyio.run(main)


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
            await d.quarantine("shared", pipeline="side")
            seen = await _call(d, _visibility(d).guard(d.scope()).resolve, ["mine", "shared"])
            assert set(seen.records) == {"mine", "shared"}
            assert _ids(await _snapshot(d, "carol", pipeline="side")) == ["beside"]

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
            assert (other.status.value, other.registered, other.requires_revalidation) == ("UNKNOWN", False, True)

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

            # A correctly bound copy from before a later hold would lift that hold.
            d.state.backup(tmp_path / "backup.db")
            await d.write("later", "y")
            await d.quarantine("later")
            assert not guard.resolve(["later"]).records
            os.replace(tmp_path / "backup.db", path)
            with pytest.raises(VisibilityUnavailable):
                guard.resolve(["later"])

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
    for vague in ("service=production", "dbname=ncp", "host=db"):
        with pytest.raises(InvalidInput):
            store_identity(Store(vague))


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
            around = _facts([_chunk("x", raw_ref="y"), _chunk("y", raw_ref="x")], held={"y"})
            assert decide("x", around, **options)[:2] == (None, Reason.HELD)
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
            for _ in range(2):  # the same whether or not something else is held
                seen = guard.resolve([f"c{MAX_LINKS + 2}"])
                assert not seen.records and not seen.complete
                assert "c3" in guard.resolve(["c3"])
                if _ == 0:
                    await d.quarantine("bad")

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
