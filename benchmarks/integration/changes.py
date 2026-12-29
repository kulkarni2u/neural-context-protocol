#!/usr/bin/env python3
"""What the change feed costs, and what becomes of the tasks it warns about.

    python -m benchmarks.integration.changes --output changes-sqlite.json
    python -m benchmarks.integration.changes --backend pgvector --output changes-pgvector.json

* ``poll``: one page through the guard while the stream holds 10,000 events, next to
  ``status`` of one task, which is what a client asks without a feed.
* ``producer``: recording a source change that affects 1 and 50 tasks, with the feed
  off and on, in alternating order.
* ``sweep``: one look at the deadlines of 1,000 contracts, and one that finds nothing new.
* ``delivery``: from the write of a source until a client that asks every 50 ms has the
  event, with a worker that runs every second.
* ``recovery``: closing a restored sidecar with 500 tasks, with the feed off and on.
* ``warnings``: whether the tasks that were warned did run out, or drifted, later. The
  histories are made up with a fixed seed: this shows how warnings are counted and what
  the thresholds do, not how good they are in real work. A share of nothing is
  ``"unavailable"``.

Timings are reported, not gated. The exit status is 1 if an event was lost or a
warning stopped a task.
"""

from __future__ import annotations

import argparse
import json
import platform
import random
import threading
import time
from pathlib import Path
from typing import Any

from ncp.consistency import Assumption, Comparison, Consistency, Lease, ManualClock, MaintenanceLimits, Scope, Sidecar
from ncp.consistency.risks import RiskPolicy
from ncp.consistency.witness import configured_witness
from ncp.drift import compute_drift
from ncp.integration import KnowledgeService, service
from ncp.integration.changes import poll, switch

from benchmarks.integration.changes_scenario import PIPE, TEAM, Project, throwaway
from benchmarks.integration.run import _cpu, _git, _percentiles, _timed

HORIZON = 900.0
REVIEWER = {"pipeline_id": PIPE, "principal": "reviewer"}
SAME = Comparison.equals("partition_count", 250)


def _share(part: int, whole: int) -> float | str:
    return round(part / whole, 3) if whole else "unavailable"


def _fill(project: Project, tasks: int, source: str, prefix: str, lasts: float = 86400.0) -> None:
    guarded = project.guarded("planner")
    for n in range(tasks):
        guarded.register(f"{prefix}{n}", [Assumption("p", source, SAME)], time.time() + lasts)


def _change(project: Project, source: str, value: int, number: int) -> float:
    ops = project.guarded("reviewer")
    old = ops.source(source).revision
    project.write(source, value)
    new = ops.source(source).revision
    return _timed(lambda: ops.ingest(f"{source}-{number}", source, old, new))[0]


def polling(project: Project, samples: int) -> dict[str, Any]:
    guard = KnowledgeService(project.config, project.store).guard(PIPE, "planner")
    _fill(project, 1, "kafka-topic", "asked")
    start = poll(guard)["next_cursor"]
    with project.guarded("planner").state.transaction() as connection:
        feed = connection.execute("SELECT * FROM change_events LIMIT 1").fetchone()
        connection.executemany(
            f"INSERT INTO change_events ({', '.join(feed.keys())}) VALUES ({', '.join('?' * len(feed.keys()))})",
            [tuple({**dict(feed), "seq": 1_000 + n, "event_id": f"ev_{n:032x}", "task": f"t{n % 200}",
                    "change": f"made-up:{n}", "observed_at": time.time()}.values()) for n in range(10_000 - 50)])
    newest = cursor = start
    pages = events = 0
    walk = time.perf_counter()
    while True:
        page = poll(guard, cursor, 100)
        pages, events, newest = pages + 1, events + len(page["events"]), page["next_cursor"]
        cursor = newest
        if not page["has_more"]:
            break
    walk = time.perf_counter() - walk
    arms: dict[str, list[float]] = {"nothing_new": [], "page_of_50": [], "first_page": [], "status_of_one_task": []}
    for _ in range(samples):  # in turn, so that a slow moment of the machine hits all of them
        arms["nothing_new"].append(_timed(lambda: poll(guard, newest))[0])
        arms["page_of_50"].append(_timed(lambda: poll(guard, start, 50))[0])
        arms["first_page"].append(_timed(lambda: poll(guard))[0])
        arms["status_of_one_task"].append(_timed(lambda: service.status(guard=guard, task_id="asked0"))[0])
    return {**{name: _percentiles(times) for name, times in arms.items()},
            "all_of_it": {"events": events, "pages": pages, "seconds": round(walk, 2)}}


def producing(project: Project, samples: int) -> dict[str, Any]:
    found: dict[str, Any] = {}
    number = 0
    for tasks in (1, 50):
        source = f"source{tasks}"
        project.write(source, 250)
        _fill(project, tasks, source, f"on{tasks}-")
        arms: dict[str, list[float]] = {"off": [], "on": []}
        for n in range(samples):
            for arm in (("off", "on") if n % 2 else ("on", "off")):
                switch(project.config, project.store, "on" if arm == "on" else "off", **REVIEWER)  # type: ignore[arg-type]
                number += 1
                arms[arm].append(_change(project, source, 1000 + number, number))
        found[f"{tasks}_tasks"] = {name: _percentiles(times) for name, times in arms.items()}
    switch(project.config, project.store, "on", **REVIEWER)
    return found


def sweeping(project: Project) -> dict[str, Any]:
    _fill(project, 1000, "disk", "due", lasts=600.0)
    worker = Consistency(Sidecar(project.state_path), store=project.store, directory=project.directory,
                         scope=Scope(TEAM, PIPE, "reviewer"), risks=RiskPolicy(HORIZON),
                         witness=configured_witness(project.config, project.store))
    limits = MaintenanceLimits(100_000, 0, 60.0)
    first, one = _timed(lambda: worker.run_once(dry_run=False, limits=limits))
    again, two = _timed(lambda: worker.run_once(dry_run=False, limits=limits))
    return {"contracts": 1000, "whole_pass_with_1000_warnings_s": round(first, 2), "whole_pass_with_none_s": round(again, 2),
            "warned": one.actions.get("expiry_risk_reported", 0), "warned_again": two.actions.get("expiry_risk_reported", 0)}


def delivering(project: Project, rounds: int) -> dict[str, Any]:
    project.write("watched", 250)
    _fill(project, 1, "watched", "watching")
    guard = KnowledgeService(project.config, project.store).guard(PIPE, "planner")
    cursor = poll(guard)["next_cursor"]
    stop = threading.Event()
    worker = threading.Thread(target=lambda: project.guarded("reviewer").worker(
        1.0, Lease("reviewer", 60.0), stop, dry_run=False), daemon=True)
    worker.start()
    delays, lost, chance = [], 0, random.Random(6)
    try:
        for n in range(rounds):
            time.sleep(chance.random())
            project.write("watched", 2000 + n)
            started, seen = time.perf_counter(), False
            while not seen and time.perf_counter() - started < 15:
                time.sleep(0.05)
                page = poll(guard, cursor)
                cursor = page["next_cursor"]
                seen = any(e["task_id"] == "watching0" and e["signal"] == "recheck" for e in page["events"])
            delays.append(time.perf_counter() - started)
            lost += not seen
    finally:
        stop.set()
        worker.join(30)
    return {**_percentiles(delays), "worker_every_s": 1.0, "client_every_s": 0.05, "lost": lost}


def recovering(project: Project, rounds: int) -> dict[str, Any]:
    """Closing a restore with 500 tasks, which places a hold on each, with the feed off and on in turn."""
    _fill(project, 500, "disk", "kept")
    guard = KnowledgeService(project.config, project.store).guard(PIPE, "planner")
    arms: dict[str, list[float]] = {"off": [], "on": []}
    resynced = 0
    for n in range(rounds):
        for arm in (("off", "on") if n % 2 else ("on", "off")):
            switch(project.config, project.store, arm, **REVIEWER)  # type: ignore[arg-type]
            cursor = poll(guard)["next_cursor"] if arm == "on" else None
            backup = Sidecar(project.state_path).backup(project.folder / f"backup-{n}-{arm}.db")
            project.register("planner", f"extra-{n}-{arm}", "disk")
            project.restore(backup)
            took, report = _timed(lambda: project.recover(f"proof-{n}-{arm}"))  # noqa: B023
            assert report["closed"]
            arms[arm].append(took)
            resynced += arm == "on" and poll(guard, cursor)["resync_required"]
    switch(project.config, project.store, "on", **REVIEWER)
    return {"tasks": 500, "feed_off": _percentiles(arms["off"]), "feed_on": _percentiles(arms["on"]),
            "old_cursors_resynced": resynced}


def warning(project: Project) -> dict[str, Any]:
    """Every task renews early, renews late or lets its contract run out, 200 of each kind it is given."""
    clock, chance = ManualClock(time.time()), random.Random(6)

    def as_(who: str, **options: Any) -> Consistency:
        return Consistency(Sidecar(project.state_path, clock=clock), store=project.store, directory=project.directory,
                           scope=Scope(TEAM, PIPE, who), clock=clock,
                           witness=configured_witness(project.config, project.store), **options)

    planner, worker = as_("planner"), as_("reviewer", risks=RiskPolicy(HORIZON))
    begin = clock.now()
    contracts, renews = {}, {}
    for n in range(200):
        task = f"history{n}"
        due = begin + chance.uniform(1200, 6000)
        contracts[task] = (planner.register(task, [Assumption("p", "disk", SAME)], due), due)
        what = chance.random()
        # Half renew well before the horizon, a quarter within it, a quarter never.
        renews[task] = due - HORIZON - 200 if what < 0.5 else due - 300 if what < 0.75 else None
    ran_out, stopped = set(), 0
    while clock.now() < begin + 6600:
        clock.advance(100)
        worker.run_once(dry_run=False, limits=MaintenanceLimits(100_000, 0, 60.0))
        for task, (contract, due) in contracts.items():
            if renews[task] is not None and clock.now() >= renews[task]:
                planner.renew(contract.contract_id, contract.revision, begin + 86400)
                renews[task] = None
                contracts[task] = (contract, begin + 86400)
            elif clock.now() >= due:
                ran_out.add(task)
    with planner.state.read() as connection:
        warned = {row[0] for row in connection.execute(
            "SELECT task FROM change_events WHERE kind='expiry_risk' AND task LIKE 'history%'")}
        reported = {row[0] for row in connection.execute(
            "SELECT task FROM change_events WHERE kind='contract_changed' AND change LIKE 'due:%' AND task LIKE 'history%'")}
        holds = connection.execute("SELECT COUNT(*) FROM holds h JOIN contracts c USING (contract_id)"
                                   " WHERE c.task LIKE 'history%'").fetchone()[0]
    stopped = holds
    return {"tasks": len(contracts), "warned": len(warned), "ran_out": len(ran_out), "ran_out_reported": len(reported),
            "warned_and_ran_out": len(warned & ran_out), "precision": _share(len(warned & ran_out), len(warned)),
            "recall": _share(len(warned & ran_out), len(ran_out)), "stopped_by_a_warning": stopped}


def drifting() -> dict[str, Any]:
    """Three readings in a row over a threshold, as the worker takes them, on made-up turns of 400 tasks."""
    chance = random.Random(6)
    words = [f"word{n}" for n in range(400)]
    histories = []
    for n in range(400):
        off = n % 4 == 0
        topic = chance.sample(words, 4)
        readings = []
        for _ in range(3):
            turns = [" ".join([*chance.sample(topic, 0 if off else chance.randint(0, 3)), *chance.sample(words, 12)])
                     for _ in range(5)]
            readings.append(compute_drift(turns, " ".join(topic), window_turns=5).score)
        histories.append((off, min(readings)))
    out: dict[str, Any] = {"tasks": len(histories), "off_topic": sum(off for off, _ in histories)}
    for threshold in (0.9, 0.95, 0.98, 1.0):
        flagged = [off for off, lowest in histories if lowest >= threshold]
        out[f"at_{threshold}"] = {"warned": len(flagged), "off_topic": sum(flagged),
                                  "precision": _share(sum(flagged), len(flagged)),
                                  "recall": _share(sum(flagged), out["off_topic"])}
    # Made-up turns say nothing about sources that changed later.
    out["later_invalidated"] = _share(0, 0)
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--backend", choices=("sqlite", "pgvector"), default="sqlite")
    parser.add_argument("--samples", type=int, default=100)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    result: dict[str, Any] = {
        "benchmark": "changes", "backend": args.backend, "commit": _git("rev-parse", "HEAD"),
        "dirty": bool(_git("status", "--porcelain", "--", ":/ncp")), "python": platform.python_version(), "cpu": _cpu(),
    }
    for name, measure in (
        ("poll", lambda project: polling(project, args.samples)),
        ("producer", lambda project: producing(project, max(5, args.samples // 4))),
        ("sweep", sweeping),
        ("delivery", lambda project: delivering(project, max(5, args.samples // 5))),
        ("recovery", lambda project: recovering(project, max(2, args.samples // 20))),
        ("warnings", lambda project: {"expiry": warning(project), "drift": drifting()}),
    ):
        with throwaway(args.backend) as folder:
            project = Project(folder)
            for source in ("kafka-topic", "disk"):
                project.write(source, 250)
            took, result[name] = _timed(lambda: measure(project))  # noqa: B023
            print(name, round(took, 1), "s", json.dumps(result[name]), flush=True)
    failed = [text for text, wrong in (
        ("an event was lost", result["delivery"]["lost"]),
        ("an old cursor was continued after a restore",
         result["recovery"]["feed_on"]["n"] - result["recovery"]["old_cursors_resynced"]),
        ("a warning stopped a task", result["warnings"]["expiry"]["stopped_by_a_warning"]),
        ("a warning was given twice", result["sweep"]["warned_again"]),
        ("a contract ran out and nobody was told",
         result["warnings"]["expiry"]["ran_out"] - result["warnings"]["expiry"]["ran_out_reported"]),
    ) if wrong]
    result["problems"] = failed
    if args.output:
        args.output.write_text(json.dumps(result, indent=1) + "\n")
    print(failed or "ok")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
