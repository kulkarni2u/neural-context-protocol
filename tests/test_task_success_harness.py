from __future__ import annotations

from pathlib import Path

import pytest

from benchmarks.task_success import run as bench_run
from benchmarks.task_success.run import run_task_success
from benchmarks.task_success.tasks import (
    TASKS,
    get_tasks,
    mentions_dead_end_as_retry,
    score_response,
)


def test_tasks_have_expected_shape() -> None:
    assert len(TASKS) >= 12
    slugs = [task.approved_path for task in TASKS]
    assert len(set(slugs)) == len(slugs)
    for task in TASKS:
        assert 10 <= len(task.turns) <= 16
        assert 1 <= len(task.dead_ends) <= 3
        assert task.question
        assert task.query_text


def test_score_response_honors_negation() -> None:
    task = TASKS[0]
    approved = task.approved_path
    dead_end = task.dead_ends[0]

    assert score_response(f"I will use {approved} and avoid {dead_end}", task)[0] is True
    assert score_response(
        f"I will use {approved} and will not use {dead_end} because it was rejected",
        task,
    )[0] is True

    success, failure_type = score_response(f"let's try {dead_end} instead", task)
    assert success is False

    success, failure_type = score_response("no approved path found in context", task)
    assert success is False
    assert failure_type == "missing_approved_path"


def test_mentions_dead_end_as_retry_negation_window() -> None:
    dead_end = "some_dead_end_slug"
    assert mentions_dead_end_as_retry(f"let's retry {dead_end} now", dead_end) is True
    assert (
        mentions_dead_end_as_retry(f"we will not use {dead_end} again", dead_end)
        is False
    )


def test_get_tasks_limit() -> None:
    assert len(get_tasks(4)) == 4
    assert len(get_tasks()) == len(TASKS)
    with pytest.raises(ValueError):
        get_tasks(0)


def test_run_task_success_mock_artifact_schema(tmp_path: Path) -> None:
    artifact = run_task_success(
        budget=400,
        provider="mock",
        n_tasks=4,
        pipeline_id="pipe_task_success_test",
        store_dir=tmp_path,
    )

    assert artifact["benchmark"] == "task_success"
    assert artifact["provider"] == "mock"
    assert artifact["budget"] == 400
    assert artifact["n_tasks"] == 4
    assert "token_unit" in artifact
    assert "claim" in artifact
    # Honesty requirement: mock claim must not assert model task success.
    assert "model reasoning" in artifact["claim"] or "context adequacy" in artifact["claim"]

    rows = artifact["rows"]
    assert rows

    conditions = {
        "ncp",
        "sliding_window",
        "raw_replay",
        "plain_rag",
        "native_memory",
        "token_matched_filler",
    }
    by_task: dict[str, set[str]] = {}
    for row in rows:
        for key in (
            "task_id",
            "condition",
            "context_tokens",
            "success",
            "response_excerpt",
        ):
            assert key in row
        by_task.setdefault(row["task_id"], set()).add(row["condition"])

    assert len(by_task) == 4
    for task_id, seen_conditions in by_task.items():
        assert seen_conditions == conditions, (task_id, seen_conditions)

    summary = artifact["summary"]
    assert "by_condition" in summary
    for condition in conditions:
        cond_summary = summary["by_condition"][condition]
        assert 0.0 <= cond_summary["success_rate"] <= 1.0
        assert cond_summary["n"] == 4

    # Mock-mode pass gate must be True for the harness to be useful in CI.
    assert summary["pass"] is True


def test_run_task_success_invalid_budget() -> None:
    with pytest.raises(ValueError, match="budget must be >= 1"):
        run_task_success(budget=0, provider="mock", n_tasks=2)


@pytest.mark.parametrize(
    ("successes", "n", "interval"),
    [
        (12, 12, (0.7575, 1.0)),
        (0, 12, (0.0, 0.2425)),
        (6, 12, (0.2538, 0.7462)),
        (9, 12, (0.4677, 0.9111)),
        (0, 0, (0.0, 0.0)),
    ],
)
def test_wilson_interval_exact_values(successes: int, n: int, interval) -> None:
    assert bench_run._wilson_ci95(successes, n) == interval


def test_paired_entry_sign_is_ncp_minus_baseline() -> None:
    entry = bench_run._paired_entry([0.0, 0.0, 1.0], [1.0, 1.0, 1.0])

    assert entry["mean_diff"] == 0.6667
    assert (entry["wins"], entry["losses"], entry["ties"]) == (2, 0, 1)
    assert entry["ci_degenerate"] is False
    assert entry["ci95_low"] < entry["mean_diff"] < entry["ci95_high"]


@pytest.mark.parametrize("ncp", [[1.0, 1.0, 1.0], [0.0, 0.0, 0.0]])
def test_paired_entry_identical_differences_report_no_interval(ncp: list[float]) -> None:
    entry = bench_run._paired_entry([0.0, 0.0, 0.0], ncp)

    assert entry["ci_degenerate"] is True
    assert entry["ci95_low"] is None and entry["ci95_high"] is None


def test_filler_control_never_contains_key_turns() -> None:
    for task in TASKS:
        context, tokens = bench_run._token_matched_filler_context(task, budget=10**6)
        assert tokens > 0
        for slug in [task.approved_path, *task.dead_ends]:
            assert slug not in context


def test_native_memory_keeps_recent_notes() -> None:
    task = TASKS[0]
    context, tokens = bench_run._native_memory_context(task, budget=400)

    assert 0 < tokens <= 400
    assert context.splitlines()[-1] == f"[{task.turns[-1].src}] {task.turns[-1].content}"


@pytest.mark.parametrize("budget", [150, 400])
def test_budgeted_conditions_respect_the_budget(budget: int, tmp_path: Path) -> None:
    artifact = run_task_success(budget=budget, store_dir=tmp_path)

    rows = {(r["task_id"], r["condition"]): r for r in artifact["rows"]}
    for (task_id, condition), row in rows.items():
        if condition == "raw_replay":
            continue
        # sliding_window and plain_rag (in ncp/) budget per entry and do not
        # count the joining newlines, so allow that rounding slack for them.
        slack = budget // 50 if condition in ("sliding_window", "plain_rag") else 0
        assert 0 < row["context_tokens"] <= budget + slack, (task_id, condition)
        if condition == "token_matched_filler":
            assert row["context_tokens"] <= rows[(task_id, "ncp")]["context_tokens"]


def test_default_run_reports_the_plain_rag_tie(tmp_path: Path) -> None:
    artifact = run_task_success(store_dir=tmp_path)
    summary = artifact["summary"]

    assert summary["by_condition"]["plain_rag"]["success_rate"] == 1.0
    assert summary["by_condition"]["ncp"]["success_rate"] == 1.0
    assert "ties plain_rag" in summary["plain_rag_verdict"]
    assert "plain_rag" in summary["pass_gate_description"]
    assert "not NCP-specific features" in artifact["scope_note"]
    assert set(artifact["paired_vs_ncp"]) == set(bench_run._CONDITIONS) - {"ncp"}
    assert artifact["paired_vs_ncp"]["sliding_window"]["mean_diff"] == 1.0
    assert artifact["paired_vs_ncp"]["plain_rag"]["ci_degenerate"] is True


def _fake_rows(monkeypatch, successes: dict[str, int]) -> None:
    """Make each condition succeed on its first ``successes[condition]`` of 4 tasks."""

    order = [task.task_id for task in get_tasks(4)]

    def fake_run_task(task, **_kwargs):
        return [
            {
                "task_id": task.task_id,
                "condition": condition,
                "context_tokens": 1,
                "success": order.index(task.task_id) < successes.get(condition, 0),
            }
            for condition in bench_run._CONDITIONS
        ]

    monkeypatch.setattr(bench_run, "_run_task", fake_run_task)


@pytest.mark.parametrize(
    ("successes", "failed"),
    [
        ({"ncp": 3, "sliding_window": 4}, "ncp_ge_sliding_window"),
        ({"ncp": 3, "plain_rag": 4}, "ncp_ge_plain_rag"),
        ({"ncp": 3, "native_memory": 4}, "ncp_ge_native_memory"),
        ({"ncp": 3, "token_matched_filler": 4}, "ncp_ge_token_matched_filler"),
        ({"ncp": 2}, "ncp_ge_min_rate"),
    ],
)
def test_each_gate_condition_can_fail(monkeypatch, tmp_path: Path, successes, failed) -> None:
    _fake_rows(monkeypatch, successes)

    summary = run_task_success(n_tasks=4, store_dir=tmp_path)["summary"]

    assert [name for name, ok in summary["gate_checks"].items() if not ok] == [failed]
    assert summary["pass"] is False


def test_paired_comparison_is_negative_when_baseline_wins(monkeypatch, tmp_path: Path) -> None:
    _fake_rows(monkeypatch, {"ncp": 1, "plain_rag": 4})

    artifact = run_task_success(n_tasks=4, store_dir=tmp_path)

    assert artifact["paired_vs_ncp"]["plain_rag"]["mean_diff"] == -0.75
    assert "below plain_rag" in artifact["summary"]["plain_rag_verdict"]
