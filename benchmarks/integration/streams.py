#!/usr/bin/env python3
"""What one check of a guarded stream costs, compared between two source trees on the same data.

    git worktree add /tmp/ncp-main origin/main
    python -m benchmarks.integration.streams --baseline /tmp/ncp-main --output streams-sqlite.json
    python -m benchmarks.integration.streams --baseline /tmp/ncp-main --backend pgvector --output streams-pgvector.json

The sidecar is a legacy one unless ``--enrolled`` is given: then it has a
witness, which this tree compares it with and a baseline from before the witness
ignores. Run both, into files of their own, since a check can cost differently:

    python -m benchmarks.integration.streams --baseline /tmp/ncp-main --enrolled --output streams-sqlite-enrolled.json

Every size is seeded once. Each arm then reads that data in a process of its
own: the baseline tree and this tree, in alternating order, and once this tree
with its strict checks. The provider is local and never waits, so the time
between two pieces is the check. ``reference`` times the same loop after every
stream: if it varies, so did the speed of the machine.

``profile`` in the output splits a check into hold lookup, policy evaluation,
task validation and the rest of the basis. In the new path the first store reads
serve all of them, so they are listed apart, and reading the sidecar counts as
task validation. It holds counts and times only: no text, no id and no
principal. ``total`` includes the last check and what is stored after it.
``candidate_strict`` runs once, in the first pair: compare it with that pair.

Timings are reported, not gated. ``regressions`` lists where the median over the
runs of p50 or p95 is more than 10% above the baseline's. The exit status is 1 if
a stream did not finish or a stream went on after its source changed.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import tracemalloc
from collections import defaultdict
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

import benchmarks.integration  # noqa: F401  this benchmark, whichever tree is measured

if "--tree" in sys.argv:  # before ncp is imported: which tree this process measures
    sys.path.insert(0, sys.argv[sys.argv.index("--tree") + 1])

import ncp
import ncp.api as api
from ncp.config import NCPConfig
from ncp.consistency import Assumption, Sidecar, StaticDirectory
from ncp.integration import ReadInterrupted, Visibility
from ncp.integration import reads, visibility
from ncp.consistency import sources as source_reads
from ncp.principals import CAP_VERIFY, Principal

from benchmarks.integration.run import (
    HELD_EVERY, PIPE, SIZES, TEAM, Pieces, Statements, World, _cpu, _git, _stores, _timed,
)

ARMS = ("baseline", "candidate", "candidate_strict")
TASK = "stream-task"
SHORT, LONG = 21, 500
MEASURES, RANKS = ("between_pieces", "first_piece", "total"), ("p50_ms", "p95_ms", "p99_ms")
SLOWER = 0.1  # a change above this is listed


def _config() -> NCPConfig:
    return NCPConfig(values={"memoization": {"enabled": True, "allow_unverified": True}}, project_root=Path.cwd())


def _open(new_store: Callable[[], Any], folder: Path, size: int) -> World:
    """The world that another process seeded."""
    world = object.__new__(World)
    world.new_store, world.folder, world.size, world.config = new_store, folder, size, _config()
    world.store, world.directory, world.state = new_store(), StaticDirectory(), Sidecar(folder / "state.db")
    world.directory.grant(TEAM, Principal("agent", "agent", frozenset({PIPE}), frozenset()))
    world.directory.grant(TEAM, Principal("ops", "ops", frozenset({PIPE}), frozenset({CAP_VERIFY})))
    world.held = set()
    return world


# -- the witness -----------------------------------------------------------


def _enrol(world: World) -> None:
    """What a reviewer's enrolment leaves behind. Later writes through ``world.state`` move the witness too."""
    from ncp.consistency.witness import ENROLMENT, Position, Record, StoreWitness, sidecar_scope
    from ncp.integration.binding import expected_binding

    witness = StoreWitness(world.store)
    project = expected_binding(world.store, world.folder)["project"]

    def reserve(before: Position, after: Position) -> tuple[str, str | None, str]:
        return project, witness.read(project), Record("sc_bench", after, before).to_json()

    world.state.witness = witness
    with world.state.transaction(reserve=reserve) as connection:
        world.state.audit(connection, sidecar_scope("ops"), "witness_enrolled", *ENROLMENT, to_state="enrolled",
                          sidecar_id="sc_bench", project=project, location=witness.location)


def _seen(world: World) -> tuple[tuple[int, str], str]:
    """Where the audit of the sidecar is, and how that compares with the witness."""
    from ncp.consistency.witness import StoreWitness, position, read_enrolment, read_record, standing
    from ncp.integration.binding import expected_binding

    witness = StoreWitness(world.store)
    record = read_record(witness, expected_binding(world.store, world.folder)["project"])[1]
    with world.state.read() as connection:
        at = position(connection)
        return at, standing(read_enrolment(connection), at, record, witness).value


# -- one arm, in its own process -------------------------------------------


class Phases:
    """Own time and calls of each part of a check, without what it was called for."""

    PARTS = (
        (visibility.Visibility, "held_ids", "hold_lookup"), (source_reads.Sources, "held", "hold_lookup"),
        (Sidecar, "held_ids", "hold_lookup"),
        (visibility.Visibility, "validate", "task_validation"), (reads.ProtectedStore, "basis_of", "basis_reads"),
        (visibility, "decide", "policy_evaluation"), (visibility, "authorize", "policy_evaluation"),
    )

    def __init__(self) -> None:
        self.seconds: dict[str, float] = defaultdict(float)
        self.calls: dict[str, int] = defaultdict(int)
        self._open: list[float] = []

    def _timed(self, name: str, function: Callable[..., Any]) -> Callable[..., Any]:
        def timed(*args: Any, **kwargs: Any) -> Any:
            self._open.append(0.0)
            started = time.perf_counter()
            try:
                return function(*args, **kwargs)
            finally:
                took = time.perf_counter() - started
                self.seconds[name] += took - self._open.pop()
                self.calls[name] += 1
                if self._open:
                    self._open[-1] += took

        return timed

    @contextmanager
    def installed(self) -> Iterator[Phases]:
        parts = [*self.PARTS]
        try:
            from ncp.integration import checks
        except ImportError:  # the baseline
            pass
        else:
            parts += [
                (checks, "hold_rows", "hold_lookup"), (checks, "ids_of_holds", "hold_lookup"),
                (checks.FactsOnce, "held_now", "hold_lookup"), (checks.FactsOnce, "load", "batched_store_reads"),
                (checks, "authorize", "policy_evaluation"), (reads, "still_supported", "task_validation"),
            ]
        before = [(owner, name, getattr(owner, name)) for owner, name, _ in parts]
        for owner, name, phase in parts:
            setattr(owner, name, self._timed(phase, getattr(owner, name)))
        try:
            yield self
        finally:
            for owner, name, function in before:
                setattr(owner, name, function)

    def per_check(self, checks: int) -> dict[str, Any]:
        return {name: {"ms": round(1000 * self.seconds[name] / checks, 3), "calls": round(self.calls[name] / checks, 1)}
                for name in sorted(self.seconds)}


def _spread(seconds: list[float]) -> dict[str, float]:
    ordered = sorted(seconds)

    def rank(p: int) -> float:
        return round(1000 * ordered[max(0, -(-len(ordered) * p // 100) - 1)], 3)

    return {"p50_ms": rank(50), "p95_ms": rank(95), "p99_ms": rank(99), "n": len(ordered)}


def _arm(world: World, *, strict: bool, streams: int) -> dict[str, Any]:
    made = {"strict": True} if strict else {}
    guard = Visibility(world.state.path, store=world.store, project=world.folder, directory=world.directory,
                       config=world.config, **made).guard(world.as_("agent").scope)
    questions = [i for i in range(world.size) if i % HELD_EVERY][:: max(1, world.size // streams)][:streams]
    asked = (uuid4().hex for _ in iter(int, 1))  # never the same turn: a memo is delivered as one piece

    def stream(question: int, adapter: Pieces) -> tuple[float, list[float], float]:
        """When it started, when each piece arrived, and when it was over: the last check comes after the last piece."""
        started, arrived = time.perf_counter(), []
        for _ in api.stream(turn=next(asked), adapter=adapter, guard=guard, config=world.config, k=4,
                            task_id=TASK, **world.ask(question)):
            arrived.append(time.perf_counter())
        return started, arrived, time.perf_counter()

    reference: list[float] = []

    def measured(pieces: int, count: int) -> dict[str, Any]:
        runs = []
        for question in questions[:count]:
            runs.append(stream(question, Pieces(pieces)))
            reference.append(_timed(lambda: sum(range(200_000)))[0])
        return {
            "between_pieces": _spread([b - a for _, run, _ in runs for a, b in zip(run, run[1:])]),
            "first_piece": _spread([run[0] - started for started, run, _ in runs]),
            "after_last_piece": _spread([over - run[-1] for _, run, over in runs]),
            "total": _spread([over - started for started, _, over in runs]),
            "finished": sum(len(run) == pieces for _, run, _ in runs), "streams": len(runs),
        }

    stream(questions[0], Pieces(2))
    out: dict[str, Any] = {"idle": {SHORT: measured(SHORT, streams), LONG: measured(LONG, 1)}}
    stop, writes = threading.Event(), [0]

    def others() -> None:
        store = world.new_store()
        while not stop.wait(0.005):
            writes[0] += 1
            world.write("unrelated", f"nobody asked for revision {writes[0]}", store=store)

    writer = threading.Thread(target=others)
    writer.start()
    try:
        out["others_write"] = {SHORT: measured(SHORT, streams), LONG: measured(LONG, 1)}
    finally:
        stop.set()
        writer.join()
    out["writes_meanwhile"], out["reference"] = writes[0], _spread(reference)

    sent = {n: Statements().of(lambda: stream(questions[0], Pieces(n))) for n in (1, SHORT, LONG)}  # noqa: B023
    out["statements"] = sent
    out["statements_per_piece"] = {n: {where: (sent[n][where] - sent[1][where]) / (n - 1) for where in sent[1]}
                                   for n in (SHORT, LONG)}
    with Phases().installed() as phases:
        started: list[tuple[dict[str, float], dict[str, int]]] = []

        def note(piece: int) -> None:  # the first check is over, so only whole checks between pieces count
            if piece in (1, 101):
                started.append((dict(phases.seconds), dict(phases.calls)))

        stream(questions[0], Pieces(102, between=note))
        (seconds, calls), (seconds_after, calls_after) = started
    phases.seconds = defaultdict(float, {n: seconds_after[n] - seconds.get(n, 0) for n in seconds_after
                                         if calls_after[n] > calls.get(n, 0)})
    phases.calls = defaultdict(int, {n: calls_after[n] - calls.get(n, 0) for n in calls_after})
    out["profile_per_check"] = phases.per_check(100)
    tracemalloc.start()
    stream(questions[0], Pieces(SHORT))
    out["peak_kib"] = tracemalloc.get_traced_memory()[1] // 1024
    tracemalloc.stop()

    # A correction while piece 5 is made. The same chunk is put back afterwards.
    question, got = questions[0], 0
    text = world.store.get_chunk_records_by_ids([f"dep{question}"])[f"dep{question}"]["chunk"].content

    def correct(piece: int) -> None:
        if piece == 5:
            world.write(f"dep{question}", f"{text} corrected", conditions=[f"key:service.{question}"])

    try:
        for _ in api.stream(turn=next(asked), adapter=Pieces(between=correct), guard=guard,
                            config=world.config, k=4, task_id=TASK, **world.ask(question)):
            got += 1
        stopped = False
    except ReadInterrupted:
        stopped = True
    world.write(f"dep{question}", text, conditions=[f"key:service.{question}"])
    out["source_corrected"] = {"stopped": stopped, "pieces_after_the_correction": max(0, got - 5)}
    out["package"] = str(Path(ncp.__file__).resolve().parent.parent)
    return out


# -- all arms --------------------------------------------------------------


def _work(args: argparse.Namespace) -> int:
    folder, size = Path(args.folder), args.sizes[0]
    if args.backend == "sqlite":
        from ncp.stores.sqlite import SQLiteStore as Store

        options: dict[str, Any] = {}
        where: tuple[Any, ...] = (folder / "ncp.db",)
    else:
        from ncp.stores.pgvector import PgvectorStore as Store  # type: ignore[assignment]

        where = (os.environ["NCP_PGVECTOR_DSN"],)
        options = {"schema": args.schema, "table_prefix": "b_", "redis_url": os.environ["NCP_REDIS_URL"],
                   "redis_stream": f"ncp:bench:{args.schema}"}
    room = {"max_working_chunks": size * 4 + 1000, "gc_threshold": size * 4, "config": _config()}
    world = _open(lambda: Store(*where, **options, **room), folder, size)  # type: ignore[arg-type]
    print(json.dumps(_arm(world, strict=args.strict, streams=args.streams)))
    return 0


def _run(args: argparse.Namespace, size: int) -> list[dict[str, Any]]:
    out = []
    with tempfile.TemporaryDirectory(prefix="ncp-streams-bench-") as name:
        folder = Path(name)
        with _stores(args.backend, folder, size, _config()) as new_store:
            seeding, world = _timed(lambda: World(new_store, folder, size, _config()))
            world.as_("agent").register(TASK, [Assumption("origin", "src0")], time.time() + 86400)
            if args.enrolled:
                _enrol(world)
            for held in args.held:
                if held:
                    for index in range(0, size, HELD_EVERY):
                        world.hold(index)
                runs: dict[str, list[dict[str, Any]]] = {arm: [] for arm in ARMS}
                for pair in range(args.pairs):
                    order = ARMS if pair % 2 == 0 else ARMS[::-1]
                    for arm in order if pair == 0 else [a for a in order if a != "candidate_strict"]:
                        tree = args.baseline if arm == "baseline" else Path(__file__).resolve().parents[2]
                        command = [
                            sys.executable, __file__, "--tree", str(tree), "--work", "--folder", str(folder),
                            "--backend", args.backend, "--sizes", str(size), "--streams", str(args.streams),
                            "--schema", getattr(world.store, "schema", ""),
                            *(["--strict"] if arm == "candidate_strict" else [])]
                        before = _seen(world)[0]
                        done = subprocess.run(command, capture_output=True, text=True, check=False, env={
                            **os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[2])})
                        if done.returncode:
                            raise RuntimeError(done.stderr)
                        result = json.loads(done.stdout)
                        assert result.pop("package") == str(Path(tree).resolve()), "measured another tree"
                        at, result["standing"] = _seen(world)
                        if at != before:  # rows the witness was not told of: the next candidate would rightly refuse
                            raise RuntimeError(f"the {arm} arm moved the audit position of the sidecar")
                        runs[arm].append(result)
                out.append({"dependencies": size, "held": len(world.held), "seeding_seconds": round(seeding, 1),
                            "summary": _summary(runs), "runs": runs})
                print(f"{args.backend} {size} held={held}: {json.dumps(out[-1]['summary'])}", file=sys.stderr)
    return out


def _summary(runs: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    """Medians over the runs, and the change of the candidate from the baseline, for each load and length."""
    out: dict[str, Any] = {}
    for load in ("idle", "others_write"):
        for pieces in (str(SHORT), str(LONG)):
            row: dict[str, Any] = {}
            for measure in MEASURES:
                found = {arm: [run[load][pieces][measure] for run in of] for arm, of in runs.items()}
                middle = {arm: {rank: statistics.median(v[rank] for v in values) for rank in RANKS}
                          for arm, values in found.items()}
                row[measure] = {
                    "median": middle,
                    "range_p95_ms": {arm: [min(v["p95_ms"] for v in values), max(v["p95_ms"] for v in values)]
                                     for arm, values in found.items()},
                    "candidate_p95_change": round(middle["candidate"]["p95_ms"] / middle["baseline"]["p95_ms"] - 1, 3),
                }
            between = row["between_pieces"]
            out[f"{load}_{pieces}"] = {
                **row,
                "median_p95_ms": {arm: m["p95_ms"] for arm, m in between["median"].items()},
                "range_p95_ms": between["range_p95_ms"], "candidate_p95_change": between["candidate_p95_change"],
                "median_total_ms": {arm: m["p50_ms"] for arm, m in row["total"]["median"].items()},
                "median_first_piece_ms": {arm: m["p50_ms"] for arm, m in row["first_piece"]["median"].items()},
            }
    out["runs"] = {arm: len(found) for arm, found in runs.items()}
    out["statements"] = {arm: found[0]["statements"] for arm, found in runs.items()}
    out["statements_per_piece"] = {arm: found[0]["statements_per_piece"] for arm, found in runs.items()}
    out["peak_kib"] = {arm: statistics.median(run["peak_kib"] for run in found) for arm, found in runs.items()}
    out["reference_p95_ms"] = {arm: [run["reference"]["p95_ms"] for run in found] for arm, found in runs.items()}
    return out


def regressions(result: dict[str, Any]) -> list[dict[str, Any]]:
    """Where the candidate is slower. Both ranks, to tell a slower distribution from a slower tail."""
    listed = []
    for size in result["sizes"]:
        for load in ("idle", "others_write"):
            for pieces in (SHORT, LONG):
                for measure in MEASURES:
                    middle = size["summary"][f"{load}_{pieces}"][measure]["median"]
                    values = {rank: {arm: middle[arm][rank] for arm in ("baseline", "candidate")}
                              for rank in ("p50_ms", "p95_ms")}
                    if any(v["candidate"] > v["baseline"] * (1 + SLOWER) for v in values.values()):
                        listed.append({"dependencies": size["dependencies"], "held": size["held"], "load": load,
                                       "pieces": pieces, "measure": measure, **values})
    return listed


def problems(result: dict[str, Any]) -> list[str]:
    found = []
    for size in result["sizes"]:
        for arm, runs in size["runs"].items():
            where = f"{size['dependencies']} dependencies, {size['held']} held, {arm}"
            for run in runs:
                for load in ("idle", "others_write"):
                    if any(m["finished"] < m["streams"] for m in run[load].values()):
                        found.append(f"{where}: a stream was interrupted by something unrelated")
                corrected = run["source_corrected"]
                if corrected["pieces_after_the_correction"] or not corrected["stopped"]:
                    found.append(f"{where}: a stream went on after its source was corrected")
    return found


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--baseline", type=Path, help="a checkout of the revision to compare with")
    parser.add_argument("--backend", choices=("sqlite", "pgvector"), default="sqlite")
    parser.add_argument("--sizes", type=int, nargs="+", default=list(SIZES))
    parser.add_argument("--held", type=int, nargs="+", choices=(0, 1), default=[0, 1], help="without and with 10%% held")
    parser.add_argument("--pairs", type=int, default=5)
    parser.add_argument("--streams", type=int, default=10, help="21-piece streams per run and load")
    parser.add_argument("--enrolled", action="store_true", help="give the sidecar a witness in the store")
    parser.add_argument("--output", type=Path)
    for name in ("--tree", "--folder", "--schema"):  # for the processes it starts
        parser.add_argument(name, help=argparse.SUPPRESS)
    for name in ("--work", "--strict"):
        parser.add_argument(name, action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.work:
        return _work(args)
    if args.baseline is None:
        parser.error("--baseline is required")
    result: dict[str, Any] = {
        "benchmark": "guarded streams, paired", "backend": args.backend, "pairs": args.pairs,
        "enrolled": args.enrolled,
        "revision": _git("rev-parse", "HEAD"),
        "baseline_revision": _git("-C", str(args.baseline), "rev-parse", "HEAD"),
        "uncommitted_changes": bool(_git("status", "--porcelain", "--", "../../ncp", ".")),
        "machine": {"cpu": _cpu(), "cpus": os.cpu_count(), "platform": platform.platform(),
                    "python": platform.python_version()},
        "sizes": [entry for size in args.sizes for entry in _run(args, size)],
    }
    result["problems"] = problems(result)
    result["regressions"] = regressions(result)
    if args.output:
        args.output.write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")
    for slower in result["regressions"]:
        print(f"slower than the baseline: {json.dumps(slower)}", file=sys.stderr)
    for problem in result["problems"]:
        print(problem, file=sys.stderr)
    return 1 if result["problems"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
