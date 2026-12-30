"""CAP-C6: adaptive per-turn context token budget unit tests."""

from __future__ import annotations

import pytest

from ncp.adaptive_budget import compute_adaptive_budget, recommend_optional_budget


def _budget(**overrides: object):
    defaults: dict[str, object] = {
        "requested_tokens": 840,
        "floor_tokens": 300,
        "ceiling_tokens": 2000,
        "query_text": "short",
        "drift_score": 0.0,
        "pressure": "low",
        "slot_age": 0,
        "dollar_budget_fraction_used": None,
    }
    defaults.update(overrides)
    return compute_adaptive_budget(**defaults)  # type: ignore[arg-type]


def test_is_deterministic() -> None:
    first = _budget(query_text="rebuild the auth pipeline", drift_score=0.4, pressure="high", slot_age=5)
    second = _budget(query_text="rebuild the auth pipeline", drift_score=0.4, pressure="high", slot_age=5)
    assert first.to_dict() == second.to_dict()


def test_easiest_turn_scales_toward_half_of_requested() -> None:
    result = _budget(query_text="", drift_score=0.0, pressure="low", slot_age=0)
    assert result.adjusted_tokens == round(840 * 0.5)
    assert result.reason_factors["task_signal"] == pytest.approx(0.0, abs=1e-6)


def test_hardest_turn_scales_toward_one_and_a_half_times_requested() -> None:
    long_query = "x" * 400
    result = _budget(query_text=long_query, drift_score=1.0, pressure="critical", slot_age=50)
    assert result.reason_factors["task_signal"] == pytest.approx(1.0)
    assert result.adjusted_tokens == round(840 * 1.5)


def test_dollar_budget_pressure_pulls_adjusted_down() -> None:
    long_query = "x" * 400
    no_dollar_pressure = _budget(query_text=long_query, drift_score=1.0, pressure="critical", slot_age=50, dollar_budget_fraction_used=None)
    full_dollar_pressure = _budget(query_text=long_query, drift_score=1.0, pressure="critical", slot_age=50, dollar_budget_fraction_used=1.0)

    assert full_dollar_pressure.adjusted_tokens < no_dollar_pressure.adjusted_tokens
    assert full_dollar_pressure.adjusted_tokens == round(no_dollar_pressure.adjusted_tokens * 0.5)


def test_dollar_budget_fraction_used_is_clamped_to_unit_interval() -> None:
    over_budget = _budget(dollar_budget_fraction_used=5.0)
    negative = _budget(dollar_budget_fraction_used=-5.0)
    zero = _budget(dollar_budget_fraction_used=0.0)

    assert over_budget.reason_factors["dollar_budget_fraction_used"] == pytest.approx(1.0)
    assert negative.reason_factors["dollar_budget_fraction_used"] == pytest.approx(0.0)
    assert negative.adjusted_tokens == zero.adjusted_tokens


def test_result_always_within_floor_and_ceiling() -> None:
    below_floor = _budget(requested_tokens=1, query_text="", drift_score=0.0, pressure="low", slot_age=0)
    assert below_floor.adjusted_tokens == 300

    above_ceiling = _budget(requested_tokens=100_000, query_text="x" * 10_000, drift_score=1.0, pressure="critical", slot_age=1000)
    assert above_ceiling.adjusted_tokens == 2000

    for query_len in (0, 50, 240, 1000, 5000):
        for drift in (0.0, 0.25, 0.5, 0.75, 1.0):
            for pressure in ("low", "medium", "high", "critical"):
                for slot_age in (0, 3, 10, 40):
                    for dollar in (None, 0.0, 0.5, 1.0, 2.0):
                        result = _budget(
                            query_text="x" * query_len,
                            drift_score=drift,
                            pressure=pressure,
                            slot_age=slot_age,
                            dollar_budget_fraction_used=dollar,
                        )
                        assert 300 <= result.adjusted_tokens <= 2000


def test_ceiling_below_floor_is_treated_as_equal_to_floor() -> None:
    result = _budget(floor_tokens=500, ceiling_tokens=100)
    assert result.floor_tokens == 500
    assert result.ceiling_tokens == 500
    assert result.adjusted_tokens == 500


def test_unknown_pressure_defaults_to_zero_norm() -> None:
    result = _budget(pressure="nonsense")
    assert result.reason_factors["pressure_norm"] == 0.0


def test_to_dict_shape() -> None:
    result = _budget(query_text="hello world", drift_score=0.25, pressure="high", slot_age=2)
    payload = result.to_dict()
    assert set(payload) == {"requested", "adjusted", "reason_factors", "budget_unproven_protected"}
    assert payload["requested"] == 840
    factors = payload["reason_factors"]
    assert factors["query_length_chars"] == len("hello world")
    assert factors["pressure"] == "high"
    assert factors["slot_age"] == 2


def test_unproven_never_scales_below_requested() -> None:
    easy = _budget(query_text="", drift_score=0.0, pressure="low", slot_age=0, unproven=True)
    assert easy.reason_factors["scale"] == pytest.approx(1.0)
    assert easy.adjusted_tokens == 840
    assert easy.unproven_protected is True
    assert easy.to_dict()["budget_unproven_protected"] is True


def test_unproven_does_not_change_hard_turn_scale() -> None:
    hard = {"query_text": "x" * 400, "drift_score": 1.0, "pressure": "critical", "slot_age": 50}
    assert _budget(**hard, unproven=True).adjusted_tokens == _budget(**hard).adjusted_tokens
    assert _budget(**hard, unproven=True).unproven_protected is False


def test_unproven_still_subject_to_dollar_cut() -> None:
    result = _budget(query_text="", unproven=True, dollar_budget_fraction_used=1.0)
    assert result.adjusted_tokens == round(840 * 0.5)


def test_unproven_default_false_is_unchanged() -> None:
    result = _budget(query_text="")
    assert result.adjusted_tokens == round(840 * 0.5)
    assert result.unproven_protected is False


# -- the candidate for optional items ([intelligence]) ------------------------


def _recommend(allowance: int = 800, needed: tuple[int, ...] = (100,) * 30, **overrides: object):
    turn: dict[str, object] = {"query_text": "", "drift_score": 0.0, "pressure": "low", "slot_age": 0, **overrides}
    return recommend_optional_budget(
        allowance_tokens=allowance, tokens_needed=needed, min_samples=30, **turn)  # type: ignore[arg-type]


@pytest.mark.parametrize("samples", [0, 1, 29])
def test_a_sparse_class_keeps_its_whole_allowance(samples: int) -> None:
    result = _recommend(needed=(0,) * samples)
    assert result.adjusted_tokens == 800
    assert (result.reason_factors["samples"], result.reason_factors["needed_p95"]) == (samples, None)


def test_a_known_class_is_scaled_like_any_adaptive_budget() -> None:
    assert _recommend().adjusted_tokens == _budget(requested_tokens=800, query_text="", floor_tokens=0).adjusted_tokens == 400


def test_the_recommendation_keeps_what_earlier_attempts_needed() -> None:
    assert _recommend(needed=(100,) * 28 + (650, 900)).adjusted_tokens == 650  # nearest rank: 29th of 30
    assert _recommend(needed=(900,) * 30).adjusted_tokens == 800


def test_the_recommendation_never_exceeds_the_allowance() -> None:
    hardest = {"query_text": "x" * 400, "drift_score": 1.0, "pressure": "critical", "slot_age": 50}
    for allowance in (-5, 0, 1, 7, 800):
        for turn in ({}, hardest):
            for needed in ((), (0,) * 30, (5000,) * 30):
                assert 0 <= _recommend(allowance, needed, **turn).adjusted_tokens <= max(0, allowance)
