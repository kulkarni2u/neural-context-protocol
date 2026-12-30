"""Phase 6A end to end: real processes, an authenticated MCP session, a fake target and a local Slack recorder."""

from __future__ import annotations

import json
import os
import random
import subprocess
import sys
import time
from typing import Any

import pytest

from ncp.consistency.errors import StateError
from ncp.integration import KnowledgeService
from ncp.integration.changes import answer, poll

from benchmarks.integration.changes_scenario import NOT_IN_MESSAGES, PIPE, TEAM, Project, run, throwaway

LIVE = os.getenv("NCP_RUN_PGVECTOR_INTEGRATION") == "1" and os.getenv("NCP_PGVECTOR_DSN") and os.getenv("NCP_REDIS_URL")


# The server and the worker command use the sync store on every backend.
@pytest.fixture(params=["sqlite", "pgvector-sync"])
def backend(request: pytest.FixtureRequest) -> str:
    if request.param != "sqlite" and not LIVE:
        pytest.skip("needs a live PostgreSQL and Redis")
    return request.param.partition("-")[0]


def test_the_kafka_scenario(backend: str) -> None:
    report = run(backend)
    assert report["ok"], [name for name, passed in report["checks"].items() if not passed]
    assert report["counts"]["pauses_by_warnings_alone"] == report["counts"]["duplicate_alerts"] == 0
    assert report["counts"]["model_calls_spent_on_stale_work"] == {"with_feed": 0, "without": 1}
    # What goes into the repository as an example has nothing in it to look for.
    text = json.dumps([report["slack"], report["trace"]])
    assert "ev_" not in text and "c1." not in text and not any(word in text for word in ("tok-", "SECRET", "ctr_"))
    assert not any(word in message for message in report["slack"] for word in NOT_IN_MESSAGES)


def _start_worker(project: Project, before: str = "") -> subprocess.Popen[bytes]:
    """The worker command in a process of its own, after ``before`` has run in it."""
    code = f"import runpy, sys\n{before}\nrunpy.run_module('ncp.consistency', run_name='__main__')"
    return subprocess.Popen(
        [sys.executable, "-c", code, "maintain", "--apply", "--state", str(project.state_path), "--scope", TEAM,
         "--pipeline", PIPE, "--project", str(project.folder), "--principal", "reviewer", "--no-access-filters",
         "--lease-seconds", "1", "--max-rows", "4"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _changed(project: Project) -> tuple[list[str], str]:
    """Twelve tasks near their deadline whose source has changed, and a cursor from before that."""
    project.write("kafka-topic", 250)
    tasks = [f"task{n:02}" for n in range(12)]
    for task in tasks:
        project.register("planner", task, "kafka-topic", lasts=600)  # near enough for a warning as well
    cursor = _poll(project)["next_cursor"]
    project.write("kafka-topic", 500)
    return tasks, cursor


def _poll(project: Project, cursor: str | None = None) -> dict[str, Any]:
    guard = KnowledgeService(project.config, project.store).guard(PIPE, "planner")
    return answer(lambda: poll(guard, cursor, 100))


def _checked_after_a_recovery(project: Project, tasks: list[str], cursor: str) -> str:
    """No event of the time before counts any more, so the client is told to check everything, and finds everything."""
    assert _poll(project, cursor) == {"available": False, "error": "visibility_unavailable"}
    with pytest.raises(StateError, match="does not match its witness"):
        project.register("planner", "another", "kafka-topic", 500)
    assert project.recover(f"proof-{time.monotonic_ns()}")["closed"]
    page = _poll(project, cursor)
    assert page["resync_required"]
    guard = KnowledgeService(project.config, project.store).guard(PIPE, "planner")
    assert all(guard.validate(task, record=False).requires_revalidation for task in tasks)
    return page["next_cursor"]


def test_a_worker_that_is_killed_again_and_again_skips_no_task_and_tells_none_twice(backend: str) -> None:
    chance = random.Random(6)
    with throwaway(backend) as folder:
        project = Project(folder)
        tasks, cursor = _changed(project)
        killed = recovered = 0
        for _ in range(6):
            worker = _start_worker(project)
            time.sleep(0.35 + 0.5 * chance.random())
            killed += worker.poll() is None
            worker.kill()
            worker.wait()
            if "error" in _poll(project, cursor):  # it was right before a commit; the next test is about that
                cursor = _checked_after_a_recovery(project, tasks, cursor)
                recovered += 1
        time.sleep(1.1)  # until the lease of the last one is over
        for _ in range(3):
            project.maintain()
        page = _poll(project, cursor)
        assert killed and not page["resync_required"] and not page["has_more"]
        told = [(event["task_id"], event["kind"]) for event in page["events"]]
        assert len(set(told)) == len(told), "nobody is told twice"
        if not recovered:
            assert sorted(told) == sorted((task, kind) for task in tasks for kind in ("source_changed", "expiry_risk"))


@pytest.mark.parametrize("reservation", [1, 3])
def test_a_worker_that_dies_right_before_a_commit_pauses_the_feed_until_it_is_reviewed(
    backend: str, reservation: int,
) -> None:
    """The witness knows of a write that the sidecar lacks, as after a restore, so nobody may go on by the file."""
    dies = f"""
import os
from ncp.consistency.witness import StoreWitness
advance, calls = StoreWitness.advance, []
def last(self, project, old, new):
    done = advance(self, project, old, new)
    from ncp.consistency.witness import Record
    record = Record.from_json(new)
    calls.append(record.intended != record.confirmed)
    if sum(calls) == {reservation} and calls[-1]:
        os._exit(9)
    return done
StoreWitness.advance = last
"""
    with throwaway(backend) as folder:
        project = Project(folder)
        tasks, cursor = _changed(project)
        assert _start_worker(project, dies).wait(60) == 9
        cursor = _checked_after_a_recovery(project, tasks, cursor)
        time.sleep(1.1)
        for _ in range(3):
            project.maintain()
        page = _poll(project, cursor)
        assert not page["resync_required"]
        assert sorted(e["task_id"] for e in page["events"] if e["kind"] == "expiry_risk") == tasks, "warned after it"
