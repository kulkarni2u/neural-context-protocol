"""Synthetic graph fixtures for Milestone A1 (diamond, cycle, aliases, independent sources, payment migration)."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path

from ncp.insights.models import Observation, Snapshot

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"
BASE_TS = datetime(2026, 12, 25, 12, 0, 0, tzinfo=timezone.utc)


def load_json_fixture(name: str) -> dict:
    return json.loads((FIXTURES_DIR / name).read_text(encoding="utf-8"))


def build_diamond_snapshot() -> Snapshot:
    return Snapshot(
        scope_id="pipe_kafka",
        policy_revision="pol-v1",
        as_of=BASE_TS,
        turn_id="turn_diamond",
        task_class="migration",
        observations=(
            Observation(
                id="root_schema",
                source_event="evt_schema_001",
                observed_at=BASE_TS,
                pipeline_id="pipe_kafka",
                provider="schema_registry",
                verified=True,
                base_trust=0.95,
            ),
            Observation(
                id="branch_left",
                source_event="evt_left",
                parent_ids=("root_schema",),
                observed_at=BASE_TS,
                pipeline_id="pipe_kafka",
                provider="agent_a",
            ),
            Observation(
                id="branch_right",
                source_event="evt_right",
                parent_ids=("root_schema",),
                observed_at=BASE_TS,
                pipeline_id="pipe_kafka",
                provider="agent_b",
            ),
            Observation(
                id="diamond_top_a",
                source_event="evt_top_a",
                parent_ids=("branch_left", "branch_right"),
                observed_at=BASE_TS,
                pipeline_id="pipe_kafka",
                provider="agent_c",
            ),
            Observation(
                id="diamond_top_b",
                source_event="evt_top_b",
                parent_ids=("branch_left", "branch_right"),
                observed_at=BASE_TS,
                pipeline_id="pipe_kafka",
                provider="agent_d",
            ),
        ),
    )


def build_cycle_snapshot() -> Snapshot:
    return Snapshot(
        scope_id="pipe_cycle",
        policy_revision="pol-v1",
        as_of=BASE_TS,
        turn_id="turn_cycle",
        task_class="review",
        observations=(
            Observation(
                id="cyc_a",
                source_event="evt_cyc_a",
                parent_ids=("cyc_b",),
                observed_at=BASE_TS,
                pipeline_id="pipe_cycle",
            ),
            Observation(
                id="cyc_b",
                source_event="evt_cyc_b",
                parent_ids=("cyc_a",),
                observed_at=BASE_TS,
                pipeline_id="pipe_cycle",
            ),
        ),
    )


def build_merged_aliases_snapshot() -> Snapshot:
    return Snapshot(
        scope_id="pipe_alias",
        policy_revision="pol-v1",
        as_of=BASE_TS,
        turn_id="turn_alias",
        task_class="review",
        observations=(
            Observation(
                id="keeper_obs",
                source_event="evt_keeper",
                observed_at=BASE_TS,
                pipeline_id="pipe_alias",
                provider="sensor_1",
                verified=True,
                base_trust=0.95,
            ),
            Observation(
                id="loser_obs_1",
                source_event="evt_loser_1",
                observed_at=BASE_TS,
                pipeline_id="pipe_alias",
                aliased_to="keeper_obs",
                tombstoned=True,
            ),
            Observation(
                id="loser_obs_2",
                source_event="evt_loser_2",
                observed_at=BASE_TS,
                pipeline_id="pipe_alias",
                aliased_to="keeper_obs",
                tombstoned=True,
            ),
        ),
    )


def build_two_independent_snapshot(*, shared_provider: bool = False) -> Snapshot:
    provider_b = "telemetry_cli" if shared_provider else "admin_api"
    return Snapshot(
        scope_id="pipe_indep",
        policy_revision="pol-v1",
        as_of=BASE_TS,
        turn_id="turn_indep",
        task_class="verification",
        observations=(
            Observation(
                id="reading_alpha",
                source_event="evt_alpha_100",
                observed_at=BASE_TS,
                pipeline_id="pipe_indep",
                provider="telemetry_cli",
                verified=True,
                base_trust=0.95,
            ),
            Observation(
                id="reading_beta",
                source_event="evt_beta_200",
                observed_at=BASE_TS,
                pipeline_id="pipe_indep",
                provider=provider_b,
                verified=True,
                base_trust=0.95,
            ),
        ),
    )
