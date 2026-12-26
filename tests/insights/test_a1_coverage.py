"""Acceptance and boundary tests for 10 / Collective blind spots."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import pytest

from ncp.context_policy import AccessFilter
from ncp.insights.coverage import (
    AuthorizedEvidence,
    Checklist,
    RequirementSpec,
    coverage,
    expand_checklist_from_ontology,
)
from ncp.insights.models import InsightScope, Observation, PolicyContextError, Snapshot
from ncp.insights.snapshot import assert_no_raw_text


AS_OF = datetime(2026, 12, 25, 18, 0, 0, tzinfo=timezone.utc)


def test_payment_migration_acceptance() -> None:
    checklist = Checklist(
        checklist_id="payment_migration",
        version="1.0",
        domain="payments",
        requirements=(
            RequirementSpec(
                key="payments.api_compatibility",
                scope_id="payments_migration",
                freshness_seconds=3600.0,
                min_roots=1,
                severity="high",
            ),
            RequirementSpec(
                key="payments.idempotency",
                scope_id="payments_migration",
                freshness_seconds=3600.0,
                min_roots=1,
                severity="critical",
            ),
            RequirementSpec(
                key="payments.rollback",
                scope_id="payments_migration",
                freshness_seconds=3600.0,
                min_roots=1,
                severity="critical",
            ),
        ),
    )
    snapshot = Snapshot(
        scope_id="payments_migration",
        policy_revision="pol-pay-v1",
        as_of=AS_OF,
        turn_id="turn_pay_1",
        task_class="migration",
        visible_pipelines=("payments_migration",),
        observations=(
            Observation(
                id="obs_api_compat",
                source_event="evt_contract_test",
                observed_at=AS_OF - timedelta(minutes=10),
                pipeline_id="payments_migration",
                scope_id="payments_migration",
                key="payments.api_compatibility",
                value_digest="compat_ok_v2",
                verified=True,
                base_trust=0.95,
            ),
            Observation(
                id="obs_idem_1",
                source_event="evt_idem_a",
                observed_at=AS_OF - timedelta(minutes=5),
                pipeline_id="payments_migration",
                scope_id="payments_migration",
                key="payments.idempotency",
                value_digest="idem_hash_a",
                verified=True,
                base_trust=0.9,
            ),
            Observation(
                id="obs_idem_dispute",
                source_event="evt_idem_b",
                observed_at=AS_OF - timedelta(minutes=3),
                pipeline_id="payments_migration",
                scope_id="payments_migration",
                key="payments.idempotency",
                value_digest="idem_hash_b",
                dissent_from="obs_idem_1",
                verified=True,
                base_trust=0.9,
            ),
        ),
    )

    res = coverage(checklist, snapshot, AS_OF)
    assert res.assessed is True
    assert [f.key for f in res.verified] == ["payments.api_compatibility"]
    assert [f.key for f in res.contested] == ["payments.idempotency"]
    assert [f.key for f in res.missing] == ["payments.rollback"]
    assert res.stale == ()
    assert res.unverified == ()
    assert res.unknown == ()
    assert res.coverage_ratio == pytest.approx(1 / 3)
    assert_no_raw_text(res.to_dict())

    # Changing checklist version changes the report key.
    checklist_v2 = checklist.model_copy(update={"version": "2.0"})
    res_v2 = coverage(checklist_v2, snapshot, AS_OF)
    assert res_v2.report_key != res.report_key


def test_empty_checklist_yields_no_assessment_never_perfect_score() -> None:
    empty = Checklist(checklist_id="empty_check", version="1", requirements=())
    snap = Snapshot(
        scope_id="pipe_1",
        policy_revision="pol-1",
        as_of=AS_OF,
        turn_id="t1",
        task_class="review",
    )
    res = coverage(empty, snap, AS_OF)
    assert res.assessed is False
    assert res.coverage_ratio is None
    assert "empty_checklist" in res.reasons


def test_conflict_first_precedence_exact_keys_and_incomplete_search() -> None:
    scope = InsightScope(
        scope_id="pipe_a",
        policy_revision="pol-1",
        as_of=AS_OF,
        visible_pipelines=("pipe_a",),
        access_filter=AccessFilter(pipelines=frozenset({"pipe_a"})),
    )
    reqs = [
        # Stale AND conflicted -> MUST be contested (conflicts first!)
        RequirementSpec(
            key="svc.schema", scope_id="pipe_a", freshness_seconds=60.0, severity="high"
        ),
        # Stale only
        RequirementSpec(
            key="svc.metrics", scope_id="pipe_a", freshness_seconds=60.0, severity="low"
        ),
        # Fresh but unverified (and insufficient independent roots)
        RequirementSpec(
            key="svc.canary", scope_id="pipe_a", freshness_seconds=3600.0, min_roots=2, severity="medium"
        ),
        # Exact scoped key check: key exists only in pipe_b or as substring -> missing!
        RequirementSpec(
            key="svc.auth", scope_id="pipe_a", freshness_seconds=3600.0, severity="high"
        ),
    ]
    obs = (
        Observation(
            id="s1",
            source_event="e1",
            observed_at=AS_OF - timedelta(hours=2),
            pipeline_id="pipe_a",
            scope_id="pipe_a",
            key="svc.schema",
            value_digest="v1",
            verified=False,
        ),
        Observation(
            id="s2",
            source_event="e2",
            observed_at=AS_OF - timedelta(hours=2),
            pipeline_id="pipe_a",
            scope_id="pipe_a",
            key="svc.schema",
            value_digest="v2",
            verified=False,
        ),
        Observation(
            id="m1",
            source_event="e3",
            observed_at=AS_OF - timedelta(hours=1),
            pipeline_id="pipe_a",
            scope_id="pipe_a",
            key="svc.metrics",
            value_digest="m_ok",
            verified=True,
        ),
        Observation(
            id="c1",
            source_event="e4",
            observed_at=AS_OF - timedelta(minutes=5),
            pipeline_id="pipe_a",
            scope_id="pipe_a",
            key="svc.canary",
            value_digest="c_ok",
            verified=True,
        ),
        # Wrong scope and non-exact key must NOT match svc.auth in pipe_a
        Observation(
            id="other_scope",
            source_event="e5",
            observed_at=AS_OF,
            pipeline_id="pipe_b",
            scope_id="pipe_b",
            key="svc.auth",
            value_digest="ok",
            verified=True,
        ),
        Observation(
            id="partial_key",
            source_event="e6",
            observed_at=AS_OF,
            pipeline_id="pipe_a",
            scope_id="pipe_a",
            key="svc.auth_v2",
            value_digest="ok",
            verified=True,
        ),
    )

    # Complete search -> svc.auth is missing
    complete_bundle = AuthorizedEvidence(scope=scope, observations=obs, search_complete=True)
    res_complete = coverage(reqs, complete_bundle, AS_OF)
    assert [f.key for f in res_complete.contested] == ["svc.schema"]
    assert [f.key for f in res_complete.stale] == ["svc.metrics"]
    assert [f.key for f in res_complete.unverified] == ["svc.canary"]
    assert [f.key for f in res_complete.missing] == ["svc.auth"]
    assert res_complete.unknown == ()

    # Incomplete search -> unmatched svc.auth goes to unknown, NOT missing
    incomplete_bundle = AuthorizedEvidence(scope=scope, observations=obs, search_complete=False)
    res_incomplete = coverage(reqs, incomplete_bundle, AS_OF)
    assert [f.key for f in res_incomplete.unknown] == ["svc.auth"]
    assert res_incomplete.missing == ()


def test_expand_checklist_from_authorized_ontology_paths() -> None:
    ontology_query = {
        "ok": True,
        "resolved": True,
        "warnings": [],
        "paths": [
            {
                "nodes": ["svc_pay", "api_pay"],
                "relations": [
                    {"relation_type": "EXPOSES", "status": "verified"},
                    {"relation_type": "DEPENDS_ON", "status": "verified"},
                ],
            }
        ],
    }
    checklist = expand_checklist_from_ontology(
        ontology_query,
        checklist_id="pay_ont",
        version="3",
        domain="payments",
        scope_id="payments_migration",
    )
    keys = {r.key for r in checklist.requirements}
    assert keys == {"payments.api_compatibility", "payments.idempotency", "payments.rollback"}
    assert checklist.search_complete is True


def test_coverage_refuses_missing_policy_context() -> None:
    with pytest.raises(PolicyContextError):
        coverage([], [], AS_OF)
