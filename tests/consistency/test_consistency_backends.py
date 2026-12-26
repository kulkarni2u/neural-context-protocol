"""The same behaviour on SQLite, pgvector and async pgvector, by both adapters.

Each scenario runs on SQLite first and must give the same transcript on every
other backend. The PostgreSQL cases are live tests and are skipped unless
NCP_RUN_PGVECTOR_INTEGRATION=1, NCP_PGVECTOR_DSN and NCP_REDIS_URL are set
(NCP whispers on pgvector need Redis).
"""

from __future__ import annotations

import importlib.util
import json
import os
import threading
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from functools import partial
from pathlib import Path
from typing import Any
from uuid import uuid4

import anyio
import anyio.to_thread
import pytest

from ncp import api
from ncp.config import load_config
from ncp.consistency import (
    Assumption, AsyncConsistency, BranchEntry, Comparison, Consistency, FacadeOntologyPaths, Lease, ManualClock, Scope, Sidecar,
    StaticDirectory,
)
from ncp.consistency.errors import ConsistencyError
from ncp.principals import CAP_VERIFY, Principal
from ncp.stores.sqlite import SQLiteStore
from ncp.types import ChunkEdge, SubconsciousChunk

DSN = os.getenv("NCP_PGVECTOR_DSN")
REDIS_URL = os.getenv("NCP_REDIS_URL")
live = pytest.mark.skipif(
    os.getenv("NCP_RUN_PGVECTOR_INTEGRATION") != "1" or not DSN or not REDIS_URL
    or importlib.util.find_spec("psycopg") is None or importlib.util.find_spec("redis") is None,
    reason="set NCP_RUN_PGVECTOR_INTEGRATION=1, NCP_PGVECTOR_DSN and NCP_REDIS_URL to run live pgvector tests",
)
BACKENDS = [
    pytest.param("sqlite-async-adapter"), pytest.param("pgvector-sync", marks=live),
    pytest.param("pgvector-sync-async-adapter", marks=live), pytest.param("pgvector-async", marks=live),
]
PIPE = "pipe"
HOUR = 3600.0


class Backend:
    """One store behind one adapter, with the same awaitable calls whichever they are."""

    def __init__(self, store: Any, state: Sidecar, *, adapter: str) -> None:
        self.store = store
        self.state = state
        self.clock = state.clock
        self.adapter = adapter
        self.directory = StaticDirectory()
        for name, capabilities in (("alice", ()), ("bob", ()), ("rita", (CAP_VERIFY,))):
            self.directory.grant("team", Principal(name, name, frozenset({PIPE}), frozenset(capabilities)))
        self._open: dict[str, Any] = {}

    async def do(self, principal: str, method: str, *args: Any, **kwargs: Any) -> Any:
        if principal not in self._open:
            options = {"store": self.store, "directory": self.directory, "clock": self.clock,
                       "scope": Scope("team", PIPE, principal)}
            self._open[principal] = (
                await AsyncConsistency.open(self.state.path, **options) if self.adapter == "async"
                else Consistency.open(self.state.path, **options))
        target = getattr(self._open[principal], method)
        if self.adapter == "async":
            return await target(*args, **kwargs)
        return await anyio.to_thread.run_sync(partial(target, *args, **kwargs))

    async def raw(self, method: str, *args: Any, **kwargs: Any) -> Any:
        """A bare store call, the way a caller that bypasses the overlay makes it."""
        native = getattr(self.store, f"async_{method}", None) if type(self.store).__name__.startswith("Async") else None
        if native is not None:
            return await native(*args, **kwargs)
        return await anyio.to_thread.run_sync(partial(getattr(self.store, method), *args, **kwargs))

    async def write(self, chunk_id: str, content: object, **fields: Any) -> str:
        chunk = SubconsciousChunk(**{
            "chunk_id": chunk_id, "layer": "semantic", "src": "tool_result", "written_by": "seed",
            "pipeline_id": PIPE, "base_trust": 0.8,
            "content": content if isinstance(content, str) else json.dumps(content), **fields,
        })
        assert await self.raw("write", chunk, allow_duplicate=True)
        return chunk_id

    async def replace(self, old: str, new: str, content: object) -> str:
        await self.write(new, content, supersedes=old)
        assert await self.raw("supersede", old, new)
        return new

    async def revision(self, chunk_id: str) -> str:
        return (await self.do("alice", "source", chunk_id)).revision


@asynccontextmanager
async def _backend(kind: str, folder: Path) -> AsyncIterator[Backend]:
    folder.mkdir(exist_ok=True)
    state = Sidecar(folder / "state.db", clock=ManualClock())
    adapter = "async" if kind.endswith(("async-adapter", "-async")) else "sync"
    if kind.startswith("sqlite"):
        yield Backend(SQLiteStore(folder / "ncp.db"), state, adapter=adapter)
        return
    import psycopg

    from ncp.stores.pgvector import PgvectorStore
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    schema = f"ncp_cons_{uuid4().hex[:8]}"
    options = {"schema": schema, "table_prefix": "t_", "redis_url": REDIS_URL,
               "redis_stream": f"ncp:cons:{schema}", "config": load_config(cwd=folder)}
    try:
        if kind == "pgvector-async":
            store = AsyncPgvectorStore(DSN, **options)
            await store.open()
            try:
                yield Backend(store, state, adapter=adapter)
            finally:
                await store.close()
        else:
            yield Backend(PgvectorStore(DSN, **options), state, adapter=adapter)
    finally:
        with psycopg.connect(DSN, autocommit=True) as connection:
            connection.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        import redis

        client = redis.Redis.from_url(REDIS_URL)
        for key in client.scan_iter(f"*{schema}*"):
            client.delete(key)
        client.close()


Scenario = Callable[[Backend], Awaitable[Any]]


def _same_everywhere(scenario: Scenario, kind: str, tmp_path: Path) -> Any:
    async def run(which: str) -> Any:
        async with _backend(which, tmp_path / which) as backend:
            return await scenario(backend)

    expected = anyio.run(run, "sqlite-sync")
    assert anyio.run(run, kind) == expected
    return expected


async def _refused(call: Awaitable[Any]) -> str:
    try:
        await call
    except ConsistencyError as exc:
        return exc.code
    return "accepted"


# -- scenarios ------------------------------------------------------------


async def _change_warn_recover(b: Backend) -> dict[str, Any]:
    out: dict[str, Any] = {}
    now = b.clock.now()
    await b.write("topic", {"partitions": 250})
    await b.write("other", "unrelated")
    contract = await b.do("alice", "register", "size", [
        Assumption("p", "topic", Comparison.equals("partitions", 250))], now + HOUR)
    other = await b.do("bob", "register", "tidy", [Assumption("o", "other")], now + HOUR)
    await b.write("notes", "sized for 250")
    await b.raw("add_chunk_edges", [ChunkEdge(src_chunk_id="notes", dst_chunk_id="topic", edge_type="derived_from")])
    old = await b.revision("topic")
    await b.replace("topic", "topic2", {"partitions": 500})
    new = await b.revision("topic")
    out["tokens"] = [old, new]
    impact = await b.do("rita", "ingest", "c1", "topic", old, new)
    out["impact"] = [impact.affected_revisions, len(impact.impacted_contracts), impact.incomplete]
    out["replayed"] = (await b.do("rita", "ingest", "c1", "topic", old, new)).replayed
    out["conflict"] = await _refused(b.do("rita", "ingest", "c1", "topic", new, old))
    report = await b.do("rita", "deliver_due")
    out["sent"] = len(report.sent)
    whisper = await b.raw("get_whisper", report.sent[0])
    out["whisper"] = [whisper.target, whisper.whisper_type, json.loads(whisper.payload)]
    out["received"] = [await b.do("alice", "receive", whisper) for _ in range(2)]
    stale = await b.do("alice", "validate", contract.contract_id, 1)
    out["stale"] = [stale.status.value, [r.to_dict() for r in stale.reasons]]
    out["other"] = (await b.do("bob", "validate", other.contract_id, 1)).status.value
    # Rewritten in place, by somebody who does not use the overlay.
    follow = await b.do("bob", "register", "follow", [
        Assumption("p", "topic2", Comparison.minimum("partitions", 250))], now + HOUR)
    await b.write("topic2", {"partitions": 600}, supersedes="topic")
    found, cursor = await b.do("rita", "poll")
    out["polled"] = [sorted(i.source_id for i in found), cursor]
    held = await b.do("bob", "validate", follow.contract_id, 1)
    out["held"] = held.status.value
    out["no_evidence"] = await _refused(b.do("bob", "revalidate", follow.contract_id, held.contract_revision, []))
    await b.write("probe", "saw 600", source_refs=[await b.revision("topic2")])
    out["recovered"] = (await b.do(
        "bob", "revalidate", follow.contract_id, held.contract_revision, ["probe"])).status.value
    b.clock.advance(2 * HOUR)
    out["expired"] = (await b.do("bob", "validate", follow.contract_id, 1)).status.value
    b.directory.revoke("team", "bob")
    out["revoked"] = (await b.do("bob", "validate", other.contract_id, 1)).reasons[0].code
    return out


async def _quarantine_and_memo(b: Backend) -> dict[str, Any]:
    out: dict[str, Any] = {}
    await b.write("claim", "consumer lag never exceeds ten seconds")
    await b.write("fact", "brokers run in three zones")
    signature = "sig-" + "a" * 60
    await b.raw("record_memo", signature, "lag question", ["claim", "fact"], "ten seconds")
    await b.raw("update_memo_outcome", signature, 1.0, True)
    opaque = "sig-" + "b" * 60
    await b.raw("record_memo", opaque, "other question", [], "no sources")
    await b.raw("update_memo_outcome", opaque, 1.0, True)

    async def visible() -> list[Any]:
        found = await b.do("alice", "search", "consumer lag seconds", k=5)
        return ["claim" in {g.chunk.chunk_id for g in found},
                [g.chunk.chunk_id for g in await b.do("alice", "read", ["claim"])],
                (await b.do("alice", "lookup_memo", signature)) is not None]

    out["before"] = await visible()
    out["opaque"] = await b.do("alice", "lookup_memo", opaque)
    out["not_reviewer"] = await _refused(b.do("alice", "transition", "claim", 0, "no", to="quarantined"))
    await b.do("rita", "transition", "claim", 0, "contradicted", to="quarantined")
    out["held"] = await visible()
    bare = await b.raw("get_chunk_records_by_ids", ["claim"])
    out["bare_store"] = [bare["claim"]["chunk"].content, bare["claim"]["chunk"].base_trust]
    out["stale_release"] = await _refused(b.do("rita", "transition", "claim", 0, "ok", "x", to="restored"))
    out["no_evidence"] = await _refused(b.do("rita", "transition", "claim", 1, "ok", to="restored"))
    await b.write("measure", "lag is 8 s", written_by="ci", source_refs=[await b.revision("claim")])
    released = await b.do("rita", "transition", "claim", 1, "measured", "measure", to="restored")
    out["released"] = [released.state, released.revision]
    out["after"] = await visible()
    return out


async def _branches_and_maintenance(b: Backend) -> dict[str, Any]:
    out: dict[str, Any] = {}
    now = b.clock.now()
    await b.write("cause", "cause unknown")
    await b.write("trace", "keys are skewed", written_by="ci")
    contract = await b.do("bob", "register", "report", [Assumption("c", "cause")], now + HOUR)
    base = {"cause": await b.revision("cause")}
    skew = await b.do("alice", "fork", base, name="partition-skew")
    slow = await b.do("alice", "fork", base, name="slow-database")
    for branch, text in ((skew, "partition skew causes the lag"), (slow, "slow database causes the lag")):
        await b.do("alice", "put_entry", branch.branch_id, 1, BranchEntry("h", text, "cause", ("trace",)))
    out["compare"] = [d.status for d in await b.do("alice", "compare", skew.branch_id, slow.branch_id)]
    out["main"] = [g.chunk.content for g in await b.do("alice", "read", ["cause"])]
    approvals = []
    for branch in (skew, slow):
        proposal = await b.do("alice", "propose_merge", branch.branch_id, base)
        approvals.append(await b.do("rita", "approve", proposal.proposal_id, proposal.digest, "ok"))
    first = await b.do("alice", "apply", approvals[0].approval_id, "merge-1")
    out["first"] = [first.status, first.items["h"]["state"]]
    out["again"] = (await b.do("alice", "apply", approvals[0].approval_id, "merge-1")).replayed
    second = await b.do("alice", "apply", approvals[1].approval_id, "merge-2")
    out["second"] = [second.status, second.reason]
    out["promoted"] = [g.chunk.content for g in await b.do("alice", "read", ["cause"])]
    head = (await b.do("alice", "source", "cause")).chunk
    out["promoted_as"] = [head.src, head.base_trust, head.supersedes]
    out["reader"] = (await b.do("bob", "validate", contract.contract_id, 1)).status.value

    await b.write("same1", "identical words")
    await b.write("same2", "identical words")
    await b.do("bob", "register", "dupes", [Assumption("a", "same1"), Assumption("b", "same2")], now + HOUR)
    await b.replace("trace", "trace2", "keys are very skewed")
    planned = await b.do("rita", "run_once")
    out["planned"] = [planned.status, planned.checkpoint, planned.actions]
    done = await b.do("rita", "run_once", dry_run=False)
    out["done"] = [done.status, done.actions, done.backlog]
    out["idle"] = (await b.do("rita", "run_once", dry_run=False)).actions
    out["advice"] = sorted(r["kind"] for r in await b.do("rita", "recommendations"))
    return out


async def _register_against_update(b: Backend) -> list[str]:
    """Contracts registered while the source changes never stay VALID on the old revision."""
    await b.write("cfg", {"v": 1})
    old = await b.revision("cfg")
    made: list[Any] = []

    async def register(i: int) -> None:
        made.append(await b.do("alice", "register", f"t{i}", [Assumption("a", "cfg")], b.clock.now() + HOUR))

    async def change() -> None:
        await b.replace("cfg", "cfg2", {"v": 2})
        await b.do("rita", "ingest", "c", "cfg", old, await b.revision("cfg"))

    async with anyio.create_task_group() as group:
        for i in range(8):
            group.start_soon(register, i)
        group.start_soon(change)
        for i in range(8, 16):
            group.start_soon(register, i)
    new = await b.revision("cfg")
    wrong = []
    for contract in made:
        result = await b.do("alice", "validate", contract.contract_id, contract.revision)
        bound_to_new = contract.assumptions[0].expected_revision == new
        if result.valid != bound_to_new:
            wrong.append(contract.contract_id)
    assert len(made) == 16
    return wrong


async def _parallel_applies(b: Backend) -> dict[str, Any]:
    await b.write("base", "old")
    await b.write("ev", "seen", written_by="ci")
    base = {"base": await b.revision("base")}
    branch = await b.do("alice", "fork", base, name="n")
    await b.do("alice", "put_entry", branch.branch_id, 1, BranchEntry("h", "promoted text", "base", ("ev",)))
    proposal = await b.do("alice", "propose_merge", branch.branch_id, base)
    approval = await b.do("rita", "approve", proposal.proposal_id, proposal.digest, "ok")
    results: list[Any] = []

    async def apply() -> None:
        results.append(await b.do("alice", "apply", approval.approval_id, "one-request"))

    async with anyio.create_task_group() as group:
        for _ in range(6):
            group.start_soon(apply)
    ids = {r.items["h"]["chunk_id"] for r in results}
    found = await b.do("alice", "search", "promoted text", k=20)
    return {"statuses": sorted({r.status for r in results}), "ids": len(ids),
            "visible": sum(g.chunk.content == "promoted text" for g in found)}


async def _partial_merge(b: Backend) -> list[Any]:
    """Expiry, renewal and moved pins of a merge whose first entry landed."""
    for chunk_id in ("cause", "dep", "ev", "ev2"):
        await b.write(chunk_id, f"text of {chunk_id}")
    base = {source: await b.revision(source) for source in ("cause", "dep")}
    branch = await b.do("alice", "fork", base, name="n")
    await b.do("alice", "put_entry", branch.branch_id, 1, BranchEntry("a", "first finding", "cause", ("ev",)))
    await b.do("alice", "put_entry", branch.branch_id, 2, BranchEntry("b", "second finding", None, ("ev2",)))
    proposal = await b.do("alice", "propose_merge", branch.branch_id, base)
    approval = await b.do("rita", "approve", proposal.proposal_id, proposal.digest, "ok")
    await b.do("rita", "transition", "ev2", 0, "doubtful", to="quarantined")
    out: list[Any] = []

    async def apply() -> None:
        result = await b.do("alice", "apply", approval.approval_id, "r1")
        out.append((result.status, result.reason, {k: v["state"] for k, v in sorted(result.items.items())}))

    await apply()
    b.clock.advance(approval.expires_at - b.clock.now())
    await apply()
    await b.do("rita", "approve", proposal.proposal_id, proposal.digest, "still ok")
    await apply()  # its own replacement of "cause" does not count as a moved pin
    await b.replace("dep", "dep-new", "moved")
    await apply()
    return out


@pytest.mark.parametrize("kind", BACKENDS)
def test_partial_merge_expiry_renewal_and_moved_pins(kind: str, tmp_path: Path) -> None:
    first, expired, renewed, moved = _same_everywhere(_partial_merge, kind, tmp_path)
    assert first == renewed
    assert (first[0], first[1], first[2]["a"]) == ("partial", "some_entries_not_published", "published")
    assert (expired[:2], moved[:2]) == (("partial", "approval_expired"), ("partial", "base_changed"))


async def _ontology_and_trust(b: Backend) -> dict[str, Any]:
    """Recipients over the baseline ontology itself, not a stand-in."""
    from ncp.ontology.facade import OntologyFacade, auth_context_for
    from ncp.config import OntologyConfig

    now = b.clock.now()
    facade = OntologyFacade.from_config(OntologyConfig(enabled=True), b.store)
    writer = auth_context_for(
        Principal("rita", "rita", None, frozenset({CAP_VERIFY})), PIPE, config=facade.config)
    observed = "2026-01-01T00:00:00Z"
    ids = {}
    for kind, key in (("Service", "shop"), ("Database", "ledger"), ("Service", "blog"), ("Service", "wiki")):
        ids[key] = facade.assert_entity(writer, {
            "entity_type": kind, "canonical_key": key, "display_name": key,
            "attributes": {"name": key, **({"environment": "prod"} if kind == "Service" else {})},
        })["entity"]["entity_id"]
    proof = [{"evidence_type": "external_attestation", "evidence_id": "cmdb", "source_revision": "1",
              "observed_at": observed}]
    for source, status in (("shop", "verified"), ("wiki", "candidate")):
        facade.assert_relation(writer, {
            "src_entity_id": ids[source], "dst_entity_id": ids["ledger"], "relation_type": "DEPENDS_ON",
            "confidence": 0.9, "observed_at": observed, "status": status, "evidence": proof,
        }, idempotency_key=source)
    await b.write("schema", {"version": 42})
    options = {"ontology": FacadeOntologyPaths(facade)}

    def subscribe(who: str, key: str, relation: str) -> Any:
        return b.do(who, "subscribe", role="owner", expires_at=now + HOUR, entity_id=ids[key],
                    relation_types=[relation], max_hops=2)

    await b.do("rita", "describe_source", "schema", ids["ledger"])
    b.directory.grant("team", Principal("carol", "carol", frozenset({PIPE}), frozenset()))
    b.directory.grant("team", Principal("dave", "dave", frozenset({PIPE}), frozenset()))
    await subscribe("alice", "shop", "DEPENDS_ON")
    await subscribe("bob", "blog", "DEPENDS_ON")  # no path
    await subscribe("carol", "shop", "OWNS")  # a path, but not of this type
    await subscribe("dave", "wiki", "DEPENDS_ON")  # a path nobody verified
    old = await b.revision("schema")
    await b.replace("schema", "schema2", {"version": 43})
    planner = Consistency(b.state, store=b.store, directory=b.directory,
                          scope=Scope("team", PIPE, "rita"), **options)
    new = await b.revision("schema")
    await anyio.to_thread.run_sync(partial(planner.ingest, "c", "schema", old, new))
    decisions = {d["recipient"]: d["reason"] for d in planner.decision_log("c")}

    jumps = {}
    for item, trust, src in (("sure", 0.9, "tool_result"), ("same", 0.5, "tool_result"),
                             ("told", 0.9, "user_verified")):
        await b.write(f"{item}-0", f"{item}: a guess", base_trust=0.4)
        await b.write(item, f"{item}: a claim", base_trust=trust, src=src, written_by="booster",
                      supersedes=f"{item}-0")
        assert await b.raw("supersede", f"{item}-0", item)
        jumps[item] = (await b.do("rita", "assess", item)).origins
    return {"decisions": decisions, "trust_jumps": jumps}


@pytest.mark.parametrize("kind", BACKENDS[:-1])  # the baseline ontology refuses AsyncPgvectorStore
def test_ontology_recipients_and_trust_jump(kind: str, tmp_path: Path) -> None:
    out = _same_everywhere(_ontology_and_trust, kind, tmp_path)
    assert out["decisions"] == {
        "alice": "ontology_path:owner", "bob": "no_matching_path", "carol": "no_matching_path",
        "dave": "no_matching_path"}
    assert out["trust_jumps"] == {"sure": {"trust_jump": ("booster",)}, "same": {}, "told": {}}


@pytest.mark.parametrize("kind", BACKENDS)
def test_change_warning_and_recovery(kind: str, tmp_path: Path) -> None:
    out = _same_everywhere(_change_warn_recover, kind, tmp_path)
    assert out["stale"][0] == "STALE" and out["other"] == "VALID"
    assert out["sent"] == 1 and out["received"] == [True, False]
    assert out["polled"] == [["topic", "topic2"], None]
    assert [out["held"], out["no_evidence"], out["recovered"]] == ["STALE", "evidence_rejected", "VALID"]
    assert [out["expired"], out["revoked"], out["conflict"]] == ["EXPIRED", "contract_unavailable", "change_conflict"]


@pytest.mark.parametrize("kind", BACKENDS)
def test_quarantine_and_memo(kind: str, tmp_path: Path) -> None:
    out = _same_everywhere(_quarantine_and_memo, kind, tmp_path)
    assert out["before"] == out["after"] == [True, ["claim"], True]
    assert out["held"] == [False, [], False]
    assert out["opaque"] is None
    assert [out["not_reviewer"], out["stale_release"], out["no_evidence"]] == [
        "access_denied", "revision_conflict", "evidence_rejected"]


@pytest.mark.parametrize("kind", BACKENDS)
def test_branches_and_maintenance(kind: str, tmp_path: Path) -> None:
    out = _same_everywhere(_branches_and_maintenance, kind, tmp_path)
    assert out["main"] == ["cause unknown"] and out["promoted"] == ["partition skew causes the lag"]
    assert out["first"] == ["applied", "published"] and out["again"]
    assert out["second"] == ["stale", "base_changed"]
    assert out["planned"][:2] == ["planned", 0] and out["done"][0] == "completed"
    assert out["advice"] == ["consolidate", "revalidate"]


@pytest.mark.parametrize("kind", ["sqlite-sync", *BACKENDS])
def test_register_against_update(kind: str, tmp_path: Path) -> None:
    async def run() -> list[str]:
        async with _backend(kind, tmp_path / kind) as backend:
            return await _register_against_update(backend)

    assert anyio.run(run) == []


@pytest.mark.parametrize("kind", ["sqlite-sync", *BACKENDS])
def test_parallel_applies_publish_once(kind: str, tmp_path: Path) -> None:
    async def run() -> dict[str, Any]:
        async with _backend(kind, tmp_path / kind) as backend:
            return await _parallel_applies(backend)

    assert anyio.run(run) == {"statuses": ["applied"], "ids": 1, "visible": 1}


# -- the async adapter ------------------------------------------------------


def _async_run(tmp_path: Path, body: Callable[[Backend, AsyncConsistency], Awaitable[None]]) -> None:
    async def run() -> None:
        async with _backend("sqlite-async-adapter", tmp_path / "s") as backend:
            await body(backend, await AsyncConsistency.open(
                backend.state.path, store=backend.store, directory=backend.directory, clock=backend.clock,
                scope=Scope("team", PIPE, "rita")))

    anyio.run(run)


def test_async_worker_stops_on_cancellation_and_releases_the_lease(tmp_path: Path) -> None:
    async def body(backend: Backend, guarded: AsyncConsistency) -> None:
        reports: list[Any] = []
        ended = anyio.Event()

        async def work() -> None:
            try:
                await guarded.worker(30.0, Lease("w"), dry_run=False, on_report=reports.append)
            finally:
                ended.set()

        with anyio.fail_after(10):
            async with anyio.create_task_group() as group:
                group.start_soon(work)
                while not reports:
                    await anyio.sleep(0.01)
                group.cancel_scope.cancel()
        assert ended.is_set() and reports[0].status == "completed"
        assert (await guarded.maintenance_status())["leased_to"] is None

    _async_run(tmp_path, body)


def test_async_worker_stops_on_its_stop_token(tmp_path: Path) -> None:
    async def body(backend: Backend, guarded: AsyncConsistency) -> None:
        stop = threading.Event()
        with anyio.fail_after(10):
            report = await guarded.worker(30.0, Lease("w"), stop, on_report=lambda _: stop.set())
        assert (report.ended, report.passes, report.audit[0].dry_run) == ("stopped", 1, True)

    _async_run(tmp_path, body)


def test_async_adapter_offers_only_the_wrapper_methods(tmp_path: Path) -> None:
    async def body(backend: Backend, guarded: AsyncConsistency) -> None:
        for name in ("open_everything", "contracts", "_grant", "state"):
            with pytest.raises(AttributeError):
                getattr(guarded, name)
        assert guarded.scope.principal == "rita"

    _async_run(tmp_path, body)


def test_ncp_subscribe_is_only_a_wake_up(tmp_path: Path) -> None:
    """The documented pattern: a doorbell asks for a poll; the poll finds the change."""
    async def body(backend: Backend, guarded: AsyncConsistency) -> None:
        await backend.write("cfg", "one")
        await guarded.register("t", [Assumption("a", "cfg")], backend.clock.now() + HOUR)
        config = load_config(cwd=tmp_path)
        with api.subscribe(agent_id="rita", pipeline_id=PIPE, config=config, store=backend.store) as doorbell:
            await backend.replace("cfg", "cfg2", "two")
            assert await anyio.to_thread.run_sync(doorbell.poll, 0.05) == []  # nobody rang
            found, _ = await guarded.poll()
            assert [i.source_id for i in found] == ["cfg"]
            await guarded.deliver_due()
            assert await anyio.to_thread.run_sync(doorbell.poll, 5.0)

    _async_run(tmp_path, body)
