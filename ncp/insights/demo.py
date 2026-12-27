"""Offline Kafka 250 -> 500 partitions demo built purely from in-package Python data.

Works identically from a built wheel installed outside the repository checkout.
Demonstrates all six read-only analyses without mutating NCP stores or calling
any external model provider.
"""

from __future__ import annotations

from typing import Any

from ncp.insights.report import InsightsReport, run_report_from_case


def build_kafka_demo_case(*, seed: int = 42) -> dict[str, Any]:
    """Return the deterministic Kafka 250 -> 500 partition migration scenario."""
    scope_id = "kafka_orders_migration"
    as_of = "2026-12-25T18:00:00+00:00"
    obs_old_ts = "2026-12-25T16:00:00+00:00"
    obs_fresh_ts = "2026-12-25T17:50:00+00:00"

    observations = [
        {
            "id": "obs_kafka_250_root",
            "revision": "1",
            "source_event": "evt_kafka_describe_250",
            "parent_ids": [],
            "observed_at": obs_old_ts,
            "pipeline_id": scope_id,
            "scope": "pipeline",
            "scope_id": scope_id,
            "provider": "kafka_admin_cli",
            "src": "tool_result",
            "base_trust": 0.75,
            "verified": True,
            "key": "kafka.partition_count",
            "value_digest": "partitions_250",
            "valid_to": "2026-12-25T17:45:00+00:00",
        },
        *[
            {
                "id": f"agent_report_{i}",
                "revision": "1",
                "source_event": f"evt_agent_copy_{i}",
                "parent_ids": ["obs_kafka_250_root"],
                "observed_at": obs_old_ts,
                "pipeline_id": scope_id,
                "scope": "pipeline",
                "scope_id": scope_id,
                "provider": f"review_agent_{i}",
                "src": "agent_inferred",
                "base_trust": 0.55,
                "verified": False,
            }
            for i in range(1, 6)
        ],
        {
            "id": "obs_kafka_500_correction",
            "revision": "2",
            "source_event": "evt_kafka_alter_500",
            "parent_ids": [],
            "observed_at": obs_fresh_ts,
            "pipeline_id": scope_id,
            "scope": "pipeline",
            "scope_id": scope_id,
            "provider": "kafka_control_plane",
            "src": "user_verified",
            "base_trust": 0.96,
            "verified": True,
            "key": "kafka.partition_count",
            "value_digest": "partitions_500",
            "dissent_from": "obs_kafka_250_root",
        },
        {
            "id": "obs_consumer_group_ok",
            "revision": "1",
            "source_event": "evt_consumer_check_1",
            "parent_ids": [],
            "observed_at": obs_fresh_ts,
            "pipeline_id": scope_id,
            "scope": "pipeline",
            "scope_id": scope_id,
            "provider": "consumer_probe",
            "src": "tool_result",
            "base_trust": 0.92,
            "verified": True,
            "key": "kafka.consumer_rebalance",
            "value_digest": "rebalance_ok",
        },
    ]

    selections = [
        {
            "candidate_id": "stale_250_summary",
            "rank": 0,
            "tokens": 60,
            "stage": "selected",
            "selected": True,
            "observed_at": obs_old_ts,
            "pipeline_id": scope_id,
            "scope": "pipeline",
            "src": "agent_inferred",
            "base_trust": 0.55,
            "verified": False,
        },
        {
            "candidate_id": "obs_consumer_group_ok",
            "rank": 1,
            "tokens": 45,
            "stage": "selected",
            "selected": True,
            "observed_at": obs_fresh_ts,
            "pipeline_id": scope_id,
            "scope": "pipeline",
            "src": "tool_result",
            "base_trust": 0.92,
            "verified": True,
        },
        {
            "candidate_id": "obs_kafka_500_correction",
            "rank": 2,
            "tokens": 55,
            "stage": "rank",
            "selected": False,
            "observed_at": obs_fresh_ts,
            "pipeline_id": scope_id,
            "scope": "pipeline",
            "src": "user_verified",
            "base_trust": 0.96,
            "verified": True,
            "filter_reason": "below_k_cutoff",
        },
    ]

    return {
        "schema_version": "v1",
        "synthetic": True,
        "evaluator": "kafka_demo_v1",
        "seed": seed,
        "scope_id": scope_id,
        "policy_revision": "pol-kafka-v1",
        "as_of": as_of,
        "turn_id": "turn_kafka_500",
        "task_class": "ops_migration",
        "visible_pipelines": [scope_id],
        "budget_tokens": 120,
        "search_complete": True,
        "observations": observations,
        "selections": selections,
        "tasks": [
            {
                "task_id": "task_rebalance_orders",
                "pipeline_id": scope_id,
                "scope": "pipeline",
                "status": "open",
                "affected_ids": ["obs_kafka_250_root", "kafka.partition_count"],
            },
            {
                "task_id": "task_update_alert_thresholds",
                "pipeline_id": scope_id,
                "scope": "pipeline",
                "status": "claimed",
                "affected_ids": ["obs_kafka_250_root", "kafka.partition_count"],
            },
        ],
        "consensus": {
            "claim_id": "claim_partitions_250",
            "supporting_ids": [f"agent_report_{i}" for i in range(1, 6)],
            "dissent_ids": ["obs_kafka_500_correction"],
        },
        "checklist": {
            "checklist_id": "kafka_partition_scale",
            "version": "1.0",
            "domain": "kafka",
            "requirements": [
                {
                    "key": "kafka.consumer_rebalance",
                    "scope_id": scope_id,
                    "freshness_seconds": 3600.0,
                    "min_roots": 1,
                    "severity": "high",
                },
                {
                    "key": "kafka.partition_count",
                    "scope_id": scope_id,
                    "freshness_seconds": 3600.0,
                    "min_roots": 1,
                    "severity": "critical",
                },
                {
                    "key": "kafka.broker_disk_headroom",
                    "scope_id": scope_id,
                    "freshness_seconds": 3600.0,
                    "min_roots": 2,
                    "severity": "critical",
                },
            ],
        },
        "ablation": {
            "task_id": "task_rebalance_orders",
            "model_family": "compact-model",
            "budget_tokens": 180,
            "max_trials": 20,
            "seeds": [seed, seed + 1, seed + 2],
            "items": [
                {
                    "item_id": "correction_500_partitions",
                    "tokens": 55,
                    "pipeline_id": scope_id,
                },
                {
                    "item_id": "stale_250_summary",
                    "tokens": 60,
                    "pipeline_id": scope_id,
                },
                {
                    "item_id": "redundant_copy_1",
                    "tokens": 35,
                    "pipeline_id": scope_id,
                },
            ],
        },
        "regret": {
            "task_id": "task_rebalance_orders",
            "model_family": "compact-model",
            "budget_tokens": 120,
            "seeds": [seed, seed + 1, seed + 2],
            "later_solution": {
                "candidate_id": "obs_kafka_500_correction",
                "observed_at": obs_fresh_ts,
                "pipeline_id": scope_id,
                "verified": True,
                "base_trust": 0.96,
                "src": "user_verified",
            },
        },
        "portability": {
            "claim": {
                "claim_id": "claim_kafka_500",
                "source_revision": "rev-500",
                "scope_id": scope_id,
                "policy_revision": "pol-kafka-v1",
                "units": ["partitions"],
                "negations": ["do_not_shrink_partitions"],
                "verified": True,
                "citations": ["obs_kafka_500_correction"],
            },
            "recommend_model_family": "compact-model",
            "recommend_budget": 100,
            "abstain_model_family": "unseen-tiny-model",
            "abstain_budget": 20,
            "quality_floor": 0.80,
            "min_samples": 2,
            "variants": [
                {
                    "variant_id": "var_raw_500",
                    "claim_id": "claim_kafka_500",
                    "format": "raw_evidence",
                    "source_revision": "rev-500",
                    "tokens": 120,
                    "cost": 0.012,
                    "scope_id": scope_id,
                    "units": ["partitions"],
                    "negations": ["do_not_shrink_partitions"],
                    "verified": True,
                    "citations": ["obs_kafka_500_correction"],
                    "is_canonical": True,
                    "pipeline_id": scope_id,
                },
                {
                    "variant_id": "var_facts_500",
                    "claim_id": "claim_kafka_500",
                    "format": "structured_facts",
                    "source_revision": "rev-500",
                    "tokens": 48,
                    "cost": 0.0048,
                    "scope_id": scope_id,
                    "units": ["partitions"],
                    "negations": ["do_not_shrink_partitions"],
                    "verified": True,
                    "citations": ["obs_kafka_500_correction"],
                    "is_canonical": False,
                    "pipeline_id": scope_id,
                },
                {
                    "variant_id": "var_summary_bad",
                    "claim_id": "claim_kafka_500",
                    "format": "compact_summary",
                    "source_revision": "rev-500",
                    "tokens": 24,
                    "cost": 0.0024,
                    "scope_id": scope_id,
                    "units": ["partitions"],
                    "negations": [],
                    "verified": True,
                    "citations": ["obs_kafka_500_correction"],
                    "pipeline_id": scope_id,
                },
            ],
            "trials": [
                {
                    "task_id": "task_1",
                    "variant_id": "var_facts_500",
                    "model_family": "compact-model",
                    "quality": 0.92,
                    "tokens": 48,
                    "seed": 1,
                },
                {
                    "task_id": "task_2",
                    "variant_id": "var_facts_500",
                    "model_family": "compact-model",
                    "quality": 0.90,
                    "tokens": 48,
                    "seed": 2,
                },
            ],
        },
    }


def run_demo(*, seed: int = 42) -> InsightsReport:
    """Run the offline Kafka 250 -> 500 demo and return an ``InsightsReport``."""
    return run_report_from_case(build_kafka_demo_case(seed=seed), mode="demo", seed_override=seed)
