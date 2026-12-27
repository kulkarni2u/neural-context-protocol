"""Acceptance and boundary tests for 09 / Memory regret."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import pytest

from ncp.context_policy import AccessFilter
from ncp.insights.ablation import TrialOutcome
from ncp.insights.models import InsightScope, Selection
from ncp.insights.regret import LaterSolution, RetrievalTraceWrapper, TurnSnapshot, missed
from ncp.insights.snapshot import assert_no_raw_text
from ncp.types import SubconsciousChunk

AS_OF = datetime(2026, 12, 25, 18, 0, 0, tzinfo=timezone.utc)


def _regret_runner(items, *, turn, seed, budget, model_family, grader_id, is_baseline):
    ids = {it.item_id for it in items}
    tokens = sum(it.tokens for it in items)
    assert tokens <= budget
    # Ensure later-only evidence never enters replay
    assert "later_only_incident_note" not in ids
    quality = 0.85 if "fix_chunk_500_partitions" in ids else 0.35
    return TrialOutcome(quality=quality, tokens=tokens, status="ok")


def test_missed_fix_ranked_below_cutoff_improves_controlled_replay() -> None:
    scope = InsightScope(
        scope_id="pipe_kafka",
        policy_revision="pol-v1",
        as_of=AS_OF,
        visible_pipelines=("pipe_kafka",),
        access_filter=AccessFilter(pipelines=frozenset({"pipe_kafka"})),
    )
    wrapper = RetrievalTraceWrapper(scope)
    candidates = [
        SubconsciousChunk(
            chunk_id="old_250_a",
            layer="semantic",
            content="Old reading 250",
            src="tool_result",
            pipeline_id="pipe_kafka",
            verified=True,
            valid_from=(AS_OF - timedelta(hours=2)).timestamp(),
        ),
        SubconsciousChunk(
            chunk_id="old_250_b",
            layer="semantic",
            content="Repeated 250",
            src="tool_result",
            pipeline_id="pipe_kafka",
            verified=True,
            valid_from=(AS_OF - timedelta(hours=1)).timestamp(),
        ),
        SubconsciousChunk(
            chunk_id="fix_chunk_500_partitions",
            layer="semantic",
            content="Kafka partitions changed from 250 to 500",
            src="user_verified",
            base_trust=0.95,
            pipeline_id="pipe_kafka",
            verified=True,
            valid_from=(AS_OF - timedelta(minutes=30)).timestamp(),
        ),
        SubconsciousChunk(
            chunk_id="secret_hidden_candidate",
            layer="semantic",
            content="Confidential secret pipeline chunk",
            src="user_verified",
            pipeline_id="other_secret_pipe",
            verified=True,
        ),
    ]
    snap = wrapper.capture(
        turn_id="turn_kafka_1",
        task_id="task_kafka_change",
        task_class="ops_change",
        model_family="mock-model",
        budget_tokens=20,
        candidates=candidates,
        selected_ids=["old_250_a", "old_250_b"],
        stage_reasons={
            "old_250_a": ("selected", None),
            "old_250_b": ("selected", None),
            "fix_chunk_500_partitions": ("rank", "below_cutoff"),
        },
    )
    # Hidden candidate IDs or counts are NEVER revealed in captured selections.
    assert all(s.candidate_id != "secret_hidden_candidate" for s in snap.selections)
    assert len(snap.selections) == 3

    later = LaterSolution(
        candidate_id="fix_chunk_500_partitions",
        observed_at=AS_OF - timedelta(minutes=30),
        pipeline_id="pipe_kafka",
        verified=True,
        later_evidence_ids=("later_only_incident_note",),
    )
    res = missed(snap, later, _regret_runner, seed=(11, 22))
    assert res.exclusion_stage == "rank"
    assert res.paired_gain == pytest.approx(0.5)
    assert res.claimed_saving is True
    assert res.confidence.level == "paired_t_ci"
    assert res.confidence.n_pairs == 2
    assert_no_raw_text(res.to_dict())


def test_post_incident_fix_revoked_item_and_unavailable_snapshot_yield_no_saving() -> None:
    snap = TurnSnapshot(
        turn_id="t1",
        scope_id="pipe_kafka",
        policy_revision="pol-v1",
        as_of=AS_OF,
        task_id="task_1",
        budget_tokens=100,
        visible_pipelines=("pipe_kafka",),
        selections=(
            Selection(
                candidate_id="sel_1",
                rank=0,
                tokens=50,
                stage="selected",
                selected=True,
                observed_at=AS_OF - timedelta(minutes=10),
                pipeline_id="pipe_kafka",
            ),
            Selection(
                candidate_id="budget_missed",
                rank=1,
                tokens=60,
                stage="budget",
                selected=False,
                observed_at=AS_OF - timedelta(minutes=10),
                pipeline_id="pipe_kafka",
            ),
            Selection(
                candidate_id="filtered_missed",
                rank=2,
                tokens=40,
                stage="filtering",
                selected=False,
                observed_at=AS_OF - timedelta(minutes=10),
                pipeline_id="pipe_kafka",
            ),
        ),
    )

    # 1. Fix learned after the incident -> no claimed saving
    after_fix = LaterSolution(
        candidate_id="budget_missed",
        observed_at=AS_OF + timedelta(minutes=5),
        pipeline_id="pipe_kafka",
    )
    res_after = missed(snap, after_fix, _regret_runner)
    assert res_after.claimed_saving is False
    assert res_after.paired_gain == 0.0
    assert res_after.avoided_tokens_estimate is None

    # 2. Revoked item -> no claimed saving
    revoked_fix = LaterSolution(
        candidate_id="filtered_missed",
        observed_at=AS_OF - timedelta(minutes=5),
        revoked=True,
        pipeline_id="pipe_kafka",
    )
    res_revoked = missed(snap, revoked_fix, _regret_runner)
    assert res_revoked.claimed_saving is False
    assert res_revoked.paired_gain == 0.0

    # 3. Unavailable snapshot -> no claimed saving
    unavail_snap = snap.model_copy(update={"available": False})
    res_unavail = missed(
        unavail_snap,
        LaterSolution(candidate_id="budget_missed", observed_at=AS_OF, pipeline_id="pipe_kafka"),
        _regret_runner,
    )
    assert res_unavail.claimed_saving is False
    assert res_unavail.exclusion_stage == "unknown"
    assert res_unavail.paired_gain == 0.0

    # 4. Hidden / unauthorized candidate yields no saving and leaks no ID or count
    hidden_sol = LaterSolution(
        candidate_id="secret_hidden_id_xyz",
        observed_at=AS_OF - timedelta(minutes=5),
        pipeline_id="other_secret_pipe",
    )
    res_hidden = missed(snap, hidden_sol, _regret_runner)
    assert res_hidden.claimed_saving is False
    assert res_hidden.exclusion_stage == "unknown"
    serialized = json.dumps(res_hidden.to_dict())
    assert "secret_hidden_id_xyz" not in serialized
    assert "other_secret_pipe" not in serialized
