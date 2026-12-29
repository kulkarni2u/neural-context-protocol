"""Phase 6A end to end: real processes, an authenticated MCP session, a fake target and a local Slack recorder."""

from __future__ import annotations

import json
import os
import random
import subprocess
import sys
import time

import pytest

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


def test_a_worker_that_is_killed_again_and_again_skips_no_task_and_tells_none_twice(backend: str) -> None:
    tasks = {f"task{n:02}" for n in range(12)}
    chance = random.Random(6)
    with throwaway(backend) as folder:
        project = Project(folder)
        project.write("kafka-topic", 250)
        guarded = project.guarded("planner")
        for task in sorted(tasks):
            project.register("planner", task, "kafka-topic", lasts=600)  # near enough for a warning as well
        with guarded.state.read() as connection:
            [since] = connection.execute("SELECT MAX(seq) FROM change_events").fetchone()
        project.write("kafka-topic", 500)
        killed = 0
        for _ in range(6):
            worker = subprocess.Popen(
                [sys.executable, "-m", "ncp.consistency", "maintain", "--apply", "--state", str(project.state_path),
                 "--scope", TEAM, "--pipeline", PIPE, "--project", str(folder), "--principal", "reviewer",
                 "--no-access-filters", "--lease-seconds", "1", "--max-rows", "4"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            time.sleep(0.35 + 0.5 * chance.random())
            killed += worker.poll() is None
            worker.kill()
            worker.wait()
        time.sleep(1.1)  # until the lease of the last one is over
        for _ in range(3):
            project.maintain()
        with guarded.state.read() as connection:
            events = [tuple(row) for row in connection.execute(
                "SELECT task, kind FROM change_events WHERE seq>?", (since,))]
        for kind in ("source_changed", "expiry_risk"):
            assert sorted(task for task, found in events if found == kind) == sorted(tasks), (kind, killed)
        assert killed
