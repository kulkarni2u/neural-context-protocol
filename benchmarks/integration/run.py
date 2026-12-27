#!/usr/bin/env python3
"""What protected reads cost and whether they hold, on synthetic data.

    python -m benchmarks.integration.run --output benchmarks/integration/results-sqlite.json
    python -m benchmarks.integration.run --backend pgvector --output benchmarks/integration/results-pgvector.json

One project with 100, 1,000 and 10,000 dependencies is read in three arms:
without a guard, with a guard and no holds, and with a guard and 10% of the
dependent chunks held. "Warm" repeats requests in one process state; "cold"
builds the store and the guard anew for each request. The model is a local
function that repeats its context; nothing is sent to a provider.

Timings depend on the machine and are reported, not gated. The exit status is
1 if held text reached an output, a stale memo was used, a stream went on after
its source was corrected, a readable chunk was left out, or a change was not
reported. ``--backend pgvector`` needs NCP_PGVECTOR_DSN and NCP_REDIS_URL.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import tracemalloc
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from itertools import count as count_from
from pathlib import Path
from typing import Any
from uuid import uuid4

import ncp.api as api
from ncp.adapters.base import BaseAdapter
from ncp.config import NCPConfig
from ncp.consistency import Assumption, Consistency, Scope, Sidecar, StaticDirectory, WalkLimits
from ncp.integration import ReadInterrupted, Visibility, bind_sidecar, service
from ncp.principals import CAP_VERIFY, Principal
from ncp.stores.sqlite import SQLiteStore
from ncp.tokens import estimate_tokens
from ncp.types import ConsciousBlock, SubconsciousChunk

SIZES = (100, 1_000, 10_000)
PER_SOURCE = 10  # dependent chunks per source
HELD_EVERY = 10
PIPE = "bench"
TEAM = "bench"
PIECES = 21  # of one streamed answer


class Statements:
    """Counts what is sent to SQLite and PostgreSQL, the store and the sidecar apart."""

    def __init__(self) -> None:
        self.store = self.sidecar = 0

    @contextmanager
    def installed(self) -> Iterator[Statements]:
        connect = sqlite3.connect

        def traced(database: Any, *args: Any, **kwargs: Any) -> sqlite3.Connection:
            connection = connect(database, *args, **kwargs)
            sidecar = "state.db" in str(database)

            def count(statement: str) -> None:
                if statement.startswith(("PRAGMA", "--")):
                    return
                if sidecar:
                    self.sidecar += 1
                else:
                    self.store += 1

            connection.set_trace_callback(count)
            return connection

        sqlite3.connect = traced  # type: ignore[assignment]
        try:
            import psycopg
        except ImportError:
            psycopg = None  # type: ignore[assignment]
        execute = None if psycopg is None else psycopg.Cursor.execute
        if psycopg is not None:
            def executed(cursor: Any, *args: Any, **kwargs: Any) -> Any:
                self.store += 1
                return execute(cursor, *args, **kwargs)  # type: ignore[misc]

            psycopg.Cursor.execute = executed  # type: ignore[method-assign]
        try:
            yield self
        finally:
            sqlite3.connect = connect  # type: ignore[assignment]
            if psycopg is not None:
                psycopg.Cursor.execute = execute  # type: ignore[method-assign,assignment]

    def of(self, action: Callable[[], Any]) -> dict[str, int]:
        self.store = self.sidecar = 0
        with self.installed():
            action()
        return {"store": self.store, "sidecar": self.sidecar}


class Pieces(BaseAdapter):
    """Streams its pieces without a pause, so what is measured is NCP. ``between(n)`` runs before piece ``n``."""

    ctx_window = 200_000

    def __init__(self, count: int = PIECES, between: Callable[[int], None] | None = None) -> None:
        self.count, self.between = count, between

    def call(self, ncp_context: str, user_turn: str) -> str:
        raise NotImplementedError

    def stream(self, ncp_context: str, user_turn: str) -> Iterator[str]:
        for number in range(self.count):
            if self.between is not None:
                self.between(number)
            yield f"piece {number} "


class Echo(BaseAdapter):
    ctx_window = 200_000

    def call(self, ncp_context: str, user_turn: str) -> str:
        return ncp_context


@contextmanager
def _stores(backend: str, folder: Path, size: int, config: NCPConfig) -> Iterator[Callable[[], Any]]:
    """A factory, so that a cold request can start with a new store object."""
    room = {"max_working_chunks": size * 4 + 1000, "gc_threshold": size * 4, "config": config}
    if backend == "sqlite":
        yield lambda: SQLiteStore(folder / "ncp.db", **room)
        return
    import psycopg

    from ncp.stores.pgvector import PgvectorStore

    dsn, schema = os.environ["NCP_PGVECTOR_DSN"], f"ncp_bench_{uuid4().hex[:8]}"
    try:
        yield lambda: PgvectorStore(
            dsn, schema=schema, table_prefix="b_", redis_url=os.environ["NCP_REDIS_URL"],
            redis_stream=f"ncp:bench:{schema}", **room)
    finally:
        with psycopg.connect(dsn, autocommit=True) as connection:
            connection.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        import redis

        client = redis.Redis.from_url(os.environ["NCP_REDIS_URL"])
        for key in client.scan_iter(f"*{schema}*"):
            client.delete(key)
        client.close()


def _percentiles(seconds: list[float]) -> dict[str, float]:
    """Nearest-rank percentiles in milliseconds."""
    ordered = sorted(seconds)

    def rank(p: int) -> float:
        return round(1000 * ordered[max(0, -(-len(ordered) * p // 100) - 1)], 2)

    return {"p50_ms": rank(50), "p95_ms": rank(95), "n": len(ordered)}


def _timed(action: Callable[[], Any]) -> tuple[float, Any]:
    started = time.perf_counter()
    result = action()
    return time.perf_counter() - started, result


def _peak_kib(action: Callable[[], Any]) -> int:
    tracemalloc.start()
    try:
        action()
        return tracemalloc.get_traced_memory()[1] // 1024
    finally:
        tracemalloc.stop()


def _code(index: int) -> str:
    """The one word that shows a chunk's text is in an output."""
    return f"VALUE{index:06d}X"


class World:
    """One project: sources, the chunks that depend on them, a sidecar, two principals."""

    def __init__(self, new_store: Callable[[], Any], folder: Path, size: int, config: NCPConfig) -> None:
        self.new_store = new_store
        self.folder = folder
        self.size = size
        self.config = config
        self.store = new_store()
        self.directory = StaticDirectory()
        self.directory.grant(TEAM, Principal("agent", "agent", frozenset({PIPE}), frozenset()))
        self.directory.grant(TEAM, Principal("ops", "ops", frozenset({PIPE}), frozenset({CAP_VERIFY})))
        self.state = Sidecar(folder / "state.db")
        self.held: set[int] = set()
        ops = self.as_("ops")
        for index in range(size):
            if index % PER_SOURCE == 0:
                self.write(f"src{index}", f"origin document {index}")
            self.write(f"dep{index}", f"service{index:06d} runs with setting {_code(index)}", conditions=[
                f"key:service.{index}"])
            ops.add_dependency(f"src{index - index % PER_SOURCE}", f"dep{index}", required=True, justification="uses")
        bind_sidecar(self.state, store=self.store, project=folder, directory=self.directory,
                     scope=Scope(TEAM, PIPE, "ops"))

    def write(self, chunk_id: str, content: str, *, store: Any = None, **fields: Any) -> None:
        (store or self.store).write(SubconsciousChunk(
            chunk_id=chunk_id, layer="semantic", content=content, src="tool_result", pipeline_id=PIPE,
            written_by="seed", base_trust=0.8, verified=True, **fields), allow_duplicate=True)

    def as_(self, principal: str) -> Consistency:
        return Consistency(self.state, store=self.store, directory=self.directory, scope=Scope(TEAM, PIPE, principal),
                           limits=WalkLimits(max_nodes=1000))

    def guard(self, store: Any = None) -> Any:
        return Visibility(self.state.path, store=store or self.store, project=self.folder, directory=self.directory,
                          config=self.config).guard(Scope(TEAM, PIPE, "agent"))

    def hold(self, index: int) -> float:
        took, _ = _timed(lambda: self.as_("ops").transition(f"dep{index}", 0, "measured wrong", to="quarantined"))
        self.held.add(index)
        return took

    def reader(self, arm: str, *, cold: bool) -> Callable[..., Any]:
        """``read(function, **arguments)`` as one arm does it."""
        def options() -> dict[str, Any]:
            store = self.new_store() if cold else self.store
            return {"store": store} if arm == "disabled" else {"guard": self.guard(store)}

        fixed = None if cold else options()

        def read(function: Callable[..., Any], **arguments: Any) -> Any:
            return function(config=self.config, k=4, **(fixed or options()), **arguments)

        return read

    @staticmethod
    def ask(index: int) -> dict[str, Any]:
        return {"agent": ConsciousBlock(
            agent_id="agent", role="engineer", owns=["ops"], must_not=["billing"], task=f"service{index:06d}",
            slot="setting", intent="read_setting", pipeline_id=PIPE), "query_text": f"service{index:06d} setting"}


def _context(world: World, arm: str, questions: list[int], *, cold: bool) -> dict[str, Any]:
    read = world.reader(arm, cold=cold)
    times, tokens, right, missed, leaked = [], [], 0, 0, 0
    answerable = [q for q in questions if q not in world.held]
    if not cold:
        read(api.get_context, **world.ask(questions[0]))
    for question in questions:
        took, text = _timed(lambda: read(api.get_context, **world.ask(question)))  # noqa: B023
        times.append(took)
        tokens.append(estimate_tokens(text))
        found = _code(question) in text
        right += found and question in answerable
        missed += question in answerable and not found
        leaked += sum(_code(index) in text for index in world.held)
    probe = world.ask(questions[0])
    return {
        **_percentiles(times), "tokens_mean": round(sum(tokens) / len(tokens), 1),
        "answerable": len(answerable), "answered": right, "not_answered": missed, "held_texts_in_output": leaked,
        "statements": Statements().of(lambda: read(api.get_context, **probe)),
        "peak_kib": _peak_kib(lambda: read(api.get_context, **probe)),
    }


def _answers(world: World, arm: str, questions: list[int]) -> dict[str, Any]:
    """``run`` with a memo: the first call asks the model, the second one finds the answer."""
    read = world.reader(arm, cold=False)

    def run(question: int) -> Any:
        return read(api.run, turn="what is the setting?", adapter=Echo(), **world.ask(question))

    first, again, hits = [], [], 0
    for question in questions:
        first.append(_timed(lambda: run(question))[0])  # noqa: B023
        took, response = _timed(lambda: run(question))  # noqa: B023
        again.append(took)
        hits += response.cost_source == "memoized"
    return {"first": _percentiles(first), "repeated": _percentiles(again), "memo_hits": hits}


def _streams(world: World, arm: str, questions: list[int]) -> dict[str, Any]:
    """Time and statements for each further piece of a stream, alone and while others write."""
    read = world.reader(arm, cold=False)
    task = {}
    if arm != "disabled":
        world.as_("agent").register(f"stream-{arm}", [Assumption("origin", "src0")], time.time() + 3600)
        task = {"task_id": f"stream-{arm}"}
    asked = count_from()

    def stream(question: int, adapter: Pieces, **options: Any) -> list[float]:
        arrived = []
        # Never the same turn twice: a memo would be delivered as one piece.
        for _ in read(api.stream, turn=f"{arm} question {next(asked)}", adapter=adapter, **world.ask(question), **options):
            arrived.append(time.perf_counter())
        return arrived

    def gaps(**options: Any) -> dict[str, Any]:
        runs = [stream(question, Pieces(), **options) for question in questions]
        return {**_percentiles([b - a for run in runs for a, b in zip(run, run[1:])]),
                "finished": sum(len(run) == PIECES for run in runs), "streams": len(runs)}

    def statements(**options: Any) -> dict[str, float]:
        few, many = (Statements().of(lambda: stream(questions[0], Pieces(n), **options)) for n in (1, 11))  # noqa: B023
        return {where: (many[where] - few[where]) / 10 for where in few}

    out = {"alone": gaps(), "statements_per_piece": statements()}
    if task:
        out |= {"with_task": gaps(**task), "statements_per_piece_with_task": statements(**task)}
    stop, written = threading.Event(), count_from()

    def others() -> None:
        store = world.new_store()
        while not stop.wait(0.005):
            world.write("unrelated", f"nobody asked for revision {next(written)}", store=store)

    writer = threading.Thread(target=others)
    writer.start()
    try:
        out["while_others_write"] = gaps()
    finally:
        stop.set()
        writer.join()
    out["writes_meanwhile"] = next(written)

    # The chunk the answer rests on is corrected before piece 5 is made.
    after, stopped = 0, 0
    question = questions[0]
    text = world.store.get_chunk_records_by_ids([f"dep{question}"])[f"dep{question}"]["chunk"].content
    for number in range(5):
        def correct(piece: int) -> None:
            if piece == 5:
                world.write(f"dep{question}", f"{text} corrected {number}", conditions=[f"key:service.{question}"])  # noqa: B023

        pieces = 0
        try:
            for _ in read(api.stream, turn=f"{arm} question {next(asked)}", adapter=Pieces(between=correct),
                          **world.ask(question)):
                pieces += 1
        except ReadInterrupted:
            stopped += 1
        after += max(0, pieces - 5)
    world.write(f"dep{question}", text, conditions=[f"key:service.{question}"])
    out["source_corrected"] = {"streams": 5, "stopped": stopped, "pieces_after_the_correction": after}
    return out


def _reports(world: World, samples: int) -> dict[str, Any]:
    guard = world.guard()
    wanted = [{"key": f"service.{index}"} for index in range(20)]
    out: dict[str, Any] = {}
    for name, report in (
        ("status", lambda: service.status(guard=guard)),
        ("coverage_20_keys", lambda: service.coverage(wanted, guard=guard)),
        ("debt", lambda: service.debt(guard=guard)),
    ):
        report()
        found = [_timed(report) for _ in range(samples)]
        text = json.dumps(found[-1][1])
        out[name] = {
            **_percentiles([took for took, _ in found]), "bytes": len(text), "complete": found[-1][1]["complete"],
            "statements": Statements().of(report), "peak_kib": _peak_kib(report),
            "held_texts_in_output": sum(_code(index) in text or f'"dep{index}"' in text for index in world.held),
        }
    return out


def _batches(world: World) -> list[dict[str, Any]]:
    """One ``resolve`` for more and more ids: statements must follow batches, not ids."""
    guard = world.guard()
    out = []
    for count in (1, 10, 100, 1000):
        if count > world.size:
            break
        ids = [f"dep{index}" for index in range(count)]
        guard.resolve(ids)
        times = [_timed(lambda: guard.resolve(ids))[0] for _ in range(10)]  # noqa: B023
        out.append({"ids": count, **_percentiles(times),
                    "statements": Statements().of(lambda: guard.resolve(ids))})  # noqa: B023
    return out


def _after_a_hold(world: World, indexes: list[int]) -> dict[str, Any]:
    """Memoized answers and contexts right after one of their sources is held."""
    guarded, bare = world.reader("enabled", cold=False), world.reader("disabled", cold=False)

    def run(read: Callable[..., Any], index: int) -> Any:
        return read(api.run, turn="what is the setting?", adapter=Echo(), **world.ask(index))

    holds, delays, stale, bare_stale, shown = [], [], 0, 0, 0
    for index in indexes:
        run(guarded, index)
        run(bare, index)
        holds.append(world.hold(index))
        took, text = _timed(lambda: guarded(api.get_context, **world.ask(index)))  # noqa: B023
        delays.append(took)
        shown += _code(index) in text
        stale += _code(index) in run(guarded, index).content
        bare_stale += _code(index) in run(bare, index).content
    return {
        "hold": _percentiles(holds), "next_request_without_it": _percentiles(delays), "requests_until_it_applied": 1,
        "still_shown": shown, "stale_memo_hits": stale, "stale_answers_without_guard": bare_stale,
    }


def _after_a_change(world: World, rounds: int) -> dict[str, Any]:
    """From recording a change to a status that tells the task to check its source again."""
    guard, ops, agent = world.guard(), world.as_("ops"), world.as_("agent")
    times, seen, before = [], 0, 0
    for number in range(rounds):
        source, task = f"src{number * PER_SOURCE}", f"task-{number}"
        agent.register(task, [Assumption("origin", source)], time.time() + 3600)
        before += service.status(guard=guard, task_id=task)["requires_revalidation"]
        old = ops.source(source).revision
        world.write(source, f"origin document {number} changed")
        new = ops.source(source).revision
        took, status = _timed(lambda: (  # noqa: B023
            ops.ingest(f"change-{number}", source, old, new), service.status(guard=guard, task_id=task))[1])
        times.append(took)
        seen += status["requires_revalidation"]
    after = service.status(guard=guard)
    return {**_percentiles(times), "changes": rounds, "seen_by_the_next_status": seen, "false_alarms_before": before,
            "unresolved_impacts": after["unresolved_impacts"], "complete": after["complete"]}


def run_size(backend: str, size: int, *, samples: int) -> dict[str, Any]:
    config = NCPConfig(values={"memoization": {"enabled": True, "allow_unverified": True}}, project_root=Path.cwd())
    with tempfile.TemporaryDirectory(prefix="ncp-integration-bench-") as name:
        folder = Path(name)
        with _stores(backend, folder, size, config) as new_store:
            setup, world = _timed(lambda: World(new_store, folder, size, config))
            # Spread over the project; one in five asks for something that is held later.
            step = max(1, size // samples)
            questions = [min(size - 1, n * step - (n * step) % HELD_EVERY + (0 if n % 5 == 0 else 1 + n % 9))
                         for n in range(samples)]
            cold = questions[: max(3, samples // 5)]
            arms: dict[str, Any] = {}
            for arm in ("disabled", "enabled", "enabled_10pct_held"):
                if arm == "enabled_10pct_held":
                    holding, _ = _timed(lambda: [world.hold(i) for i in range(0, size, HELD_EVERY)])
                arms[arm] = {
                    "context_warm": _context(world, arm, questions, cold=False),
                    "context_cold": _context(world, arm, cold, cold=True),
                    "run": _answers(world, arm, [q for q in cold if q not in world.held]),
                    "stream": _streams(world, arm, [q for q in cold if q not in world.held]),
                }
                if arm != "disabled":
                    arms[arm]["reports"] = _reports(world, max(3, samples // 5))
                    arms[arm]["resolve"] = _batches(world)
            without = _context(world, "disabled", questions, cold=False)
            return {
                "dependencies": size, "chunks": size + size // PER_SOURCE, "held": len(world.held),
                "setup_seconds": round(setup, 1), "holding_seconds": round(holding, 1), "arms": arms,
                "bare_store_while_held": {"held_texts_in_output": without["held_texts_in_output"]},
                # Chunks that were not held before: the last one in each of these groups.
                "after_a_hold": _after_a_hold(world, [n * PER_SOURCE + 9 for n in range(10)]),
                "after_a_change": _after_a_change(world, 10),
            }


def problems(result: dict[str, Any]) -> list[str]:
    found = []
    for size in result["sizes"]:
        where = f"{size['dependencies']} dependencies"
        for arm, measured in size["arms"].items():
            for part in ("context_warm", "context_cold"):
                if measured[part]["not_answered"]:
                    found.append(f"{where}, {arm}, {part}: a readable chunk was left out")
                if measured[part]["held_texts_in_output"]:
                    found.append(f"{where}, {arm}, {part}: held text in the output")
            stream = measured["stream"]
            for part in ("alone", "with_task", "while_others_write"):
                if part in stream and stream[part]["finished"] < stream[part]["streams"]:
                    found.append(f"{where}, {arm}: a stream was interrupted by something unrelated")
            corrected = stream["source_corrected"]
            if arm != "disabled" and (corrected["pieces_after_the_correction"]
                                      or corrected["stopped"] < corrected["streams"]):
                found.append(f"{where}, {arm}: a stream went on after its source was corrected")
            if arm == "disabled" and not corrected["pieces_after_the_correction"]:
                found.append(f"{where}: control failed, an unguarded stream stopped as well")
            for name, report in measured.get("reports", {}).items():
                if report["held_texts_in_output"]:
                    found.append(f"{where}, {arm}, {name}: held text or id in the output")
        if size["after_a_hold"]["stale_memo_hits"] or size["after_a_hold"]["still_shown"]:
            found.append(f"{where}: used after it was held")
        change = size["after_a_change"]
        if change["seen_by_the_next_status"] < change["changes"] or change["false_alarms_before"]:
            found.append(f"{where}: a change was reported wrongly")
        if change["unresolved_impacts"] < change["changes"]:
            found.append(f"{where}: ingesting a change recorded no impact")
        # Controls: without the guard these happen. If they do not, the zeros above mean nothing.
        if not size["bare_store_while_held"]["held_texts_in_output"]:
            found.append(f"{where}: control failed, held text is not found without the guard either")
        if not size["after_a_hold"]["stale_answers_without_guard"]:
            found.append(f"{where}: control failed, no stale answer without the guard either")
        if not all(measured["run"]["memo_hits"] for measured in size["arms"].values()):
            found.append(f"{where}: control failed, no answer was reused from a memo")
    return found


def _git(*args: str) -> str:
    return subprocess.run(["git", *args], capture_output=True, text=True, check=False,
                          cwd=Path(__file__).parent).stdout.strip()


def _cpu() -> str:
    try:
        lines = Path("/proc/cpuinfo").read_text().splitlines()
        return next(line.partition(":")[2].strip() for line in lines if line.startswith("model name"))
    except (OSError, StopIteration):
        return platform.processor()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--backend", choices=("sqlite", "pgvector"), default="sqlite")
    parser.add_argument("--sizes", type=int, nargs="+", default=list(SIZES))
    parser.add_argument("--samples", type=int, default=50, help="warm requests per arm; a fifth of it cold")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    result = {
        "benchmark": "protected reads", "backend": args.backend, "samples": args.samples,
        "revision": _git("rev-parse", "HEAD"),
        "uncommitted_changes": bool(_git("status", "--porcelain", "--", "../../ncp", ".")),
        "machine": {"cpu": _cpu(), "cpus": os.cpu_count(), "platform": platform.platform(),
                    "python": platform.python_version(), "sqlite": sqlite3.sqlite_version},
        "sizes": [run_size(args.backend, size, samples=args.samples) for size in args.sizes],
    }
    result["problems"] = problems(result)
    text = json.dumps(result, indent=1)
    if args.output:
        args.output.write_text(text + "\n", encoding="utf-8")
    else:
        print(text)
    for problem in result["problems"]:
        print(problem, file=sys.stderr)
    return 1 if result["problems"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
