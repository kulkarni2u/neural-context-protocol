"""Acceptance and boundary tests for 06 / Context debt."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import pytest

from ncp.context_policy import AccessFilter
from ncp.insights.debt import rank_issues
from ncp.insights.models import Observation, Outcome, Snapshot, TaskInfo
from ncp.insights.snapshot import assert_no_raw_text

AS_OF = datetime(2026, 12, 25, 18, 0, 0, tzinfo=timezone.utc)


def test_severe_stale_fact_60_tasks_scores_183_and_deduplicates_duplicates() -> None:
    # 60 visible active tasks + 5 done/hidden tasks + duplicate references
    tasks = [
        TaskInfo(
            task_id=f"task_{i:03d}",
            pipeline_id="pipe_debt",
            status="open" if i % 2 == 0 else "claimed",
            affected_ids=("stale_fact_1", "stale_fact_1"),
        )
        for i in range(60)
    ]
    # Add done task and hidden-pipeline task (must NOT be counted)
    tasks.append(
        TaskInfo(task_id="task_done", pipeline_id="pipe_debt", status="done", affected_ids=("stale_fact_1",))
    )
    tasks.append(
        TaskInfo(task_id="task_secret", pipeline_id="secret_pipe", status="open", affected_ids=("stale_fact_1",))
    )

    obs = (
        Observation(
            id="stale_fact_1",
            source_event="evt_stale",
            observed_at=AS_OF - timedelta(hours=5),
            expiry=AS_OF - timedelta(minutes=1),
            pipeline_id="pipe_debt",
            scope_id="pipe_debt",
            verified=True,
            base_trust=0.9,
        ),
        # Duplicate alias pointing at stale_fact_1 must NOT inflate score or duplicate issue
        Observation(
            id="stale_fact_1_dup",
            source_event="evt_stale_dup",
            observed_at=AS_OF - timedelta(hours=5),
            expiry=AS_OF - timedelta(minutes=1),
            aliased_to="stale_fact_1",
            pipeline_id="pipe_debt",
            scope_id="pipe_debt",
            verified=True,
            base_trust=0.9,
        ),
    )

    snap = Snapshot(
        scope_id="pipe_debt",
        policy_revision="pol-v1",
        as_of=AS_OF,
        turn_id="turn_debt_1",
        task_class="audit",
        visible_pipelines=("pipe_debt",),
        access_filter=AccessFilter(pipelines=frozenset({"pipe_debt"})),
        observations=obs,
        tasks=tuple(tasks),
    )

    report = rank_issues(snap, as_of=AS_OF)
    assert len(report.issues) == 1
    issue = report.issues[0]
    assert issue.category == "stale_dependency"
    assert issue.severity == 3
    assert len(issue.affected_tasks) == 60
    assert issue.score == pytest.approx(183.0)
    assert issue.score_breakdown["base_score"] == 183
    assert issue.next_check.advisory is True
    assert "task_secret" not in issue.affected_tasks
    assert "task_done" not in issue.affected_tasks
    assert_no_raw_text(report.to_dict())


def test_five_hundred_isolated_low_severity_items_score_one_and_tiebreak_by_id() -> None:
    obs = tuple(
        Observation(
            id=f"iso_{i:04d}",
            source_event=f"evt_{i:04d}",
            observed_at=AS_OF,
            pipeline_id="pipe_500",
            scope_id="pipe_500",
            src="agent_inferred",
            base_trust=0.30,
            verified=False,
        )
        for i in range(500)
    )
    snap = Snapshot(
        scope_id="pipe_500",
        policy_revision="pol-v1",
        as_of=AS_OF,
        turn_id="turn_500",
        task_class="audit",
        visible_pipelines=("pipe_500",),
        observations=obs,
    )
    report = rank_issues(snap, as_of=AS_OF)
    assert len(report.issues) == 500
    assert all(item.severity == 1 and item.score == pytest.approx(1.0) for item in report.issues)
    # Ties broken deterministically by stable issue ID
    ids = [item.issue for item in report.issues]
    assert ids == sorted(ids)


def test_missing_utility_measurement_is_unknown_never_evidence_of_waste() -> None:
    snap = Snapshot(
        scope_id="pipe_u",
        policy_revision="pol-v1",
        as_of=AS_OF,
        turn_id="turn_u",
        task_class="audit",
        visible_pipelines=("pipe_u",),
        observations=(
            Observation(
                id="obs_unmeasured",
                source_event="evt_unm",
                observed_at=AS_OF,
                pipeline_id="pipe_u",
                scope_id="pipe_u",
                verified=True,
                base_trust=0.95,
            ),
        ),
        outcomes=(
            Outcome(
                task_id="t1",
                quality=None,
                status="timeout",
                chunk_ids=("obs_unmeasured",),
            ),
        ),
    )
    report = rank_issues(snap, reports=({"missing_utility_ids": ["obs_unmeasured"]},), as_of=AS_OF)
    assert all(item.category != "repeated_low_utility" for item in report.issues)
    assert "obs_unmeasured" in report.unknown_utility_ids
    assert any(inc.item_id == "obs_unmeasured" and inc.status == "unknown_utility" for inc in report.incomplete_coverage)
