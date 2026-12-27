"""Acceptance and boundary tests for 11 / Knowledge portability across models."""

from __future__ import annotations

from ncp.context_policy import AccessFilter
from ncp.insights.models import InsightScope, Outcome
from ncp.insights.portability import ClaimSpec, RenderingCatalog, RenderingVariant, choose
from ncp.insights.snapshot import assert_no_raw_text


def _make_claim_and_variants() -> tuple[ClaimSpec, RenderingCatalog]:
    claim = ClaimSpec(
        claim_id="claim_rate_limit",
        source_revision="rev-3",
        scope_id="pipe_api",
        policy_revision="pol-v1",
        units=("req/min",),
        negations=("must_not_exceed_120",),
        verified=True,
        citations=("obs_limit_verified",),
    )
    catalog = RenderingCatalog(
        [
            RenderingVariant(
                variant_id="raw_canon",
                claim_id="claim_rate_limit",
                format="raw_evidence",
                source_revision="rev-3",
                tokens=140,
                cost=0.014,
                scope_id="pipe_api",
                units=("req/min",),
                negations=("must_not_exceed_120",),
                verified=True,
                citations=("obs_limit_verified",),
                is_canonical=True,
                pipeline_id="pipe_api",
            ),
            RenderingVariant(
                variant_id="facts_fmt",
                claim_id="claim_rate_limit",
                format="structured_facts",
                source_revision="rev-3",
                tokens=50,
                cost=0.005,
                scope_id="pipe_api",
                units=("req/min",),
                negations=("must_not_exceed_120",),
                verified=True,
                citations=("obs_limit_verified",),
                pipeline_id="pipe_api",
            ),
            RenderingVariant(
                variant_id="steps_fmt",
                claim_id="claim_rate_limit",
                format="procedural_steps",
                source_revision="rev-3",
                tokens=65,
                cost=0.0065,
                scope_id="pipe_api",
                units=("req/min",),
                negations=("must_not_exceed_120",),
                verified=True,
                citations=("obs_limit_verified",),
                pipeline_id="pipe_api",
            ),
            # Drops constraint (negation)
            RenderingVariant(
                variant_id="summary_drops_constraint",
                claim_id="claim_rate_limit",
                format="compact_summary",
                source_revision="rev-3",
                tokens=20,
                cost=0.002,
                scope_id="pipe_api",
                units=("req/min",),
                negations=(),
                verified=True,
                citations=("obs_limit_verified",),
                pipeline_id="pipe_api",
            ),
            # Stale revision
            RenderingVariant(
                variant_id="facts_stale_rev2",
                claim_id="claim_rate_limit",
                format="structured_facts",
                source_revision="rev-2",
                tokens=40,
                cost=0.004,
                scope_id="pipe_api",
                units=("req/min",),
                negations=("must_not_exceed_120",),
                verified=True,
                citations=("obs_limit_verified",),
                pipeline_id="pipe_api",
            ),
            # Over budget
            RenderingVariant(
                variant_id="raw_over_budget",
                claim_id="claim_rate_limit",
                format="raw_evidence",
                source_revision="rev-3",
                tokens=500,
                cost=0.050,
                scope_id="pipe_api",
                units=("req/min",),
                negations=("must_not_exceed_120",),
                verified=True,
                citations=("obs_limit_verified",),
                pipeline_id="pipe_api",
            ),
        ]
    )
    return claim, catalog


def test_two_mock_families_favor_different_formats_and_reject_invalid_variants() -> None:
    claim, catalog = _make_claim_and_variants()
    trials = (
        # family_alpha favors structured_facts (cheaper & high quality), even though bad summary has high score
        Outcome(task_id="t1", variant_id="summary_drops_constraint", model_family="family_alpha", quality=0.99, tokens=20, seed=1),
        Outcome(task_id="t2", variant_id="summary_drops_constraint", model_family="family_alpha", quality=0.99, tokens=20, seed=2),
        Outcome(task_id="t1", variant_id="facts_fmt", model_family="family_alpha", quality=0.92, tokens=50, seed=1),
        Outcome(task_id="t2", variant_id="facts_fmt", model_family="family_alpha", quality=0.90, tokens=50, seed=2),
        Outcome(task_id="t1", variant_id="steps_fmt", model_family="family_alpha", quality=0.93, tokens=65, seed=1),
        Outcome(task_id="t2", variant_id="steps_fmt", model_family="family_alpha", quality=0.91, tokens=65, seed=2),
        # family_beta fails quality floor on facts_fmt, succeeds on procedural_steps
        Outcome(task_id="t1", variant_id="facts_fmt", model_family="family_beta", quality=0.55, tokens=50, seed=1),
        Outcome(task_id="t2", variant_id="facts_fmt", model_family="family_beta", quality=0.58, tokens=50, seed=2),
        Outcome(task_id="t1", variant_id="steps_fmt", model_family="family_beta", quality=0.88, tokens=65, seed=1),
        Outcome(task_id="t2", variant_id="steps_fmt", model_family="family_beta", quality=0.90, tokens=65, seed=2),
    )

    res_alpha = choose(claim, "family_alpha", "api_check", 200, catalog=catalog, trials=trials, quality_floor=0.80, min_samples=2)
    assert res_alpha.variant_id == "facts_fmt"
    assert res_alpha.format == "structured_facts"
    assert res_alpha.source_revision == "rev-3"
    assert res_alpha.abstained is False
    rejected_map = {r["variant_id"]: r["reason"] for r in res_alpha.rejected_variants}
    assert rejected_map["summary_drops_constraint"] == "dropped_constraint"
    assert rejected_map["facts_stale_rev2"] == "stale_revision"
    assert rejected_map["raw_over_budget"] == "over_budget"

    res_beta = choose(claim, "family_beta", "api_check", 200, catalog=catalog, trials=trials, quality_floor=0.80, min_samples=2)
    assert res_beta.variant_id == "steps_fmt"
    assert res_beta.format == "procedural_steps"
    assert_no_raw_text(res_alpha.to_dict())
    assert_no_raw_text(res_beta.to_dict())


def test_new_family_canonical_fallback_and_abstention() -> None:
    claim, catalog = _make_claim_and_variants()
    # Budget fits canonical (140 <= 150) -> takes documented canonical fallback
    res_fallback = choose(claim, "brand_new_family", "api_check", 150, catalog=catalog, trials=())
    assert res_fallback.variant_id == "raw_canon"
    assert res_fallback.abstained is False
    assert res_fallback.fallback_reason == "canonical_fallback:no_trials_for_model_family"

    # Tight budget (100 < 140) -> no fitting canonical -> abstains
    res_abstain = choose(claim, "brand_new_family", "api_check", 100, catalog=catalog, trials=())
    assert res_abstain.variant_id is None
    assert res_abstain.abstained is True
    assert res_abstain.fallback_reason == "abstain:no_trials_for_model_family_no_fitting_canonical"


def test_unauthorized_variant_is_never_selected_or_exposed() -> None:
    claim, catalog = _make_claim_and_variants()
    scope = InsightScope(
        scope_id="pipe_api",
        policy_revision="pol-v1",
        access_filter=AccessFilter(pipelines=frozenset({"other_only"})),
    )
    res = choose(claim, "family_alpha", "api_check", 200, catalog=catalog, scope=scope)
    assert res.abstained is True
    assert res.variant_id is None
    assert res.rejected_variants == ()
