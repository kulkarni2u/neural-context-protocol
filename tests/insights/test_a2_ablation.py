"""Acceptance and boundary tests for 05 / Counterfactual memory evaluation."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path

import pytest

from ncp.insights.ablation import (
    ContextItem,
    LiveEvaluationBlockedError,
    TrialOutcome,
    TurnContext,
    evaluate,
)
from ncp.insights.snapshot import assert_no_raw_text
from ncp.stores.sqlite import SQLiteStore
from ncp.types import SubconsciousChunk

AS_OF = datetime(2026, 12, 25, 18, 0, 0, tzinfo=timezone.utc)


def _make_turn() -> TurnContext:
    return TurnContext(
        turn_id="turn_a2_1",
        scope_id="pipe_kafka",
        policy_revision="pol-v1",
        as_of=AS_OF,
        task_id="task_partition_change",
        task_class="ops_change",
        model_family="mock-small",
        budget_tokens=300,
        grader_id="deterministic-kafka-v1",
        visible_pipelines=("pipe_kafka",),
        items=(
            ContextItem(item_id="essential_chunk", tokens=60, pipeline_id="pipe_kafka"),
            ContextItem(item_id="harmful_chunk", tokens=50, pipeline_id="pipe_kafka"),
            ContextItem(item_id="redundant_chunk", tokens=40, pipeline_id="pipe_kafka"),
        ),
    )


def _deterministic_runner(items, *, turn, seed, budget, model_family, grader_id, is_baseline):
    ids = {it.item_id for it in items}
    tokens = sum(it.tokens for it in items)
    # Full baseline: essential (+0.5) + harmful (-0.2) + redundant (+0.0) + base (0.4) = 0.7
    score = 0.4
    if "essential_chunk" in ids:
        score += 0.5
    if "harmful_chunk" in ids:
        score -= 0.2
    return TrialOutcome(quality=round(score, 6), tokens=tokens, status="ok")


def test_essential_harmful_redundant_utilities_and_descriptive_single_pair() -> None:
    turn = _make_turn()
    res = evaluate(turn, _deterministic_runner, max_trials=10, seed=42)

    # Full=0.7. Removing essential->0.2 (full-ablated=+0.5).
    # Removing harmful->0.9 (full-ablated=-0.2).
    # Removing redundant->0.7 (full-ablated=0.0).
    assert res.utility_delta["essential_chunk"] == pytest.approx(0.5)
    assert res.utility_delta["harmful_chunk"] == pytest.approx(-0.2)
    assert res.utility_delta["redundant_chunk"] == pytest.approx(0.0)
    assert res.token_delta["essential_chunk"] == pytest.approx(60.0)
    assert res.backfill_disabled is True
    assert res.trials_used == 4  # 1 baseline + 3 ablations
    assert res.uncertainty.descriptive_only is True
    assert all(p.descriptive_only for p in res.pairs)
    assert_no_raw_text(res.to_dict())

    # Multi-seed produces non-descriptive paired t-CI.
    res_multi = evaluate(turn, _deterministic_runner, max_trials=20, seed=(1, 2, 3))
    assert res_multi.uncertainty.descriptive_only is False
    assert res_multi.trials_used == 12
    assert all(p.n_pairs == 3 and not p.descriptive_only for p in res_multi.pairs)


def test_runner_timeout_never_becomes_quality_loss() -> None:
    turn = _make_turn()

    def timeout_runner(items, **kwargs):
        ids = {it.item_id for it in items}
        if "essential_chunk" not in ids:
            return TrialOutcome(quality=None, tokens=0, status="timeout", error_reason="deadline")
        return _deterministic_runner(items, **kwargs)

    res = evaluate(turn, timeout_runner, max_trials=10, seed=42)
    assert "essential_chunk" not in res.utility_delta
    assert any(e.item_id == "essential_chunk" and e.reason == "runner_timeout" for e in res.exclusions)
    assert res.utility_delta["harmful_chunk"] == pytest.approx(-0.2)
    assert res.utility_delta["redundant_chunk"] == pytest.approx(0.0)


def test_spent_budget_launches_no_new_call() -> None:
    turn = _make_turn()
    calls: list[bool] = []

    def counting_runner(items, *, is_baseline, **kwargs):
        calls.append(is_baseline)
        return _deterministic_runner(items, is_baseline=is_baseline, **kwargs)

    # max_trials=0 launches 0 calls
    res_zero = evaluate(turn, counting_runner, max_trials=0, seed=42)
    assert len(calls) == 0
    assert res_zero.trials_used == 0
    assert len(res_zero.exclusions) == 3

    # max_trials=2 launches 1 baseline + 1 ablation only
    calls.clear()
    res_two = evaluate(turn, counting_runner, max_trials=2, seed=42)
    assert len(calls) == 2
    assert res_two.trials_used == 2
    assert len(res_two.pairs) == 1
    assert len(res_two.exclusions) == 2
    assert all(e.reason == "trial_budget_exhausted" for e in res_two.exclusions)


def test_no_calibration_production_write_or_live_provider_by_default(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "readonly.db")
    store.write(
        SubconsciousChunk(
            chunk_id="c1",
            layer="semantic",
            content="Immutable fact",
            src="tool_result",
            base_trust=0.8,
            pipeline_id="pipe_kafka",
        )
    )
    before_chunks = store.list_chunks(pipeline_id="pipe_kafka")
    before_outcomes = store.list_outcomes()

    class LiveFlaggedRunner:
        is_live_provider = True

        def __call__(self, *args, **kwargs):  # pragma: no cover
            raise AssertionError("live provider must not be called")

    turn = _make_turn()
    with pytest.raises(LiveEvaluationBlockedError):
        evaluate(turn, LiveFlaggedRunner(), max_trials=5, seed=42)

    evaluate(turn, _deterministic_runner, max_trials=5, seed=42)
    assert store.list_chunks(pipeline_id="pipe_kafka") == before_chunks
    assert store.list_outcomes() == before_outcomes

    manifest = json.loads(
        (Path(__file__).resolve().parent / "fixtures" / "a2_manifest.json").read_text(encoding="utf-8")
    )
    assert set(manifest["actual_input_tokens"]).isdisjoint(set(manifest["estimated_savings"]))
