"""CAP-E2: per-pipeline cost governor unit tests."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from ncp.budget import evaluate_budget
from ncp.config import load_config
from ncp.intelligence.tracing import ledger_for
from ncp.mcp.server import make_handlers
from ncp.stores.sqlite import SQLiteStore


def test_evaluate_budget_ok_below_warn_fraction() -> None:
    snapshot = evaluate_budget(spent_usd=1.0, budget_usd=10.0, warn_fraction=0.8)

    assert snapshot.status == "ok"
    assert snapshot.fraction_used == pytest.approx(0.1)
    assert snapshot.to_dict() == {
        "spent_usd": 1.0,
        "budget_usd": 10.0,
        "fraction_used": 0.1,
        "status": "ok",
    }


def test_evaluate_budget_warns_at_configured_fraction() -> None:
    below = evaluate_budget(spent_usd=7.99, budget_usd=10.0, warn_fraction=0.8)
    assert below.status == "ok"

    at_threshold = evaluate_budget(spent_usd=8.0, budget_usd=10.0, warn_fraction=0.8)
    assert at_threshold.status == "warning"
    assert at_threshold.fraction_used == pytest.approx(0.8)

    above = evaluate_budget(spent_usd=9.5, budget_usd=10.0, warn_fraction=0.8)
    assert above.status == "warning"


def test_evaluate_budget_exceeded_at_or_above_ceiling() -> None:
    at_ceiling = evaluate_budget(spent_usd=10.0, budget_usd=10.0, warn_fraction=0.8)
    assert at_ceiling.status == "exceeded"
    assert at_ceiling.fraction_used == pytest.approx(1.0)

    over_ceiling = evaluate_budget(spent_usd=15.0, budget_usd=10.0, warn_fraction=0.8)
    assert over_ceiling.status == "exceeded"
    assert over_ceiling.fraction_used == pytest.approx(1.5)


def test_evaluate_budget_zero_spend_is_ok() -> None:
    snapshot = evaluate_budget(spent_usd=0.0, budget_usd=10.0, warn_fraction=0.8)
    assert snapshot.status == "ok"
    assert snapshot.fraction_used == 0.0


def test_evaluate_budget_non_positive_ceiling_treated_as_exhausted() -> None:
    zero_ceiling_no_spend = evaluate_budget(spent_usd=0.0, budget_usd=0.0, warn_fraction=0.8)
    assert zero_ceiling_no_spend.status == "ok"
    assert zero_ceiling_no_spend.fraction_used == 0.0

    zero_ceiling_any_spend = evaluate_budget(spent_usd=0.01, budget_usd=0.0, warn_fraction=0.8)
    assert zero_ceiling_any_spend.status == "exceeded"
    assert zero_ceiling_any_spend.fraction_used == 1.0

    negative_ceiling = evaluate_budget(spent_usd=0.01, budget_usd=-5.0, warn_fraction=0.8)
    assert negative_ceiling.status == "exceeded"


def test_evaluate_budget_is_deterministic() -> None:
    first = evaluate_budget(spent_usd=4.2, budget_usd=10.0, warn_fraction=0.8)
    second = evaluate_budget(spent_usd=4.2, budget_usd=10.0, warn_fraction=0.8)
    assert first.to_dict() == second.to_dict()


# -- the governor and a traced request ([intelligence]) -----------------------


def _spent(tmp_path: Path, enforcement: str) -> tuple[Any, Any]:
    config = load_config(cwd=tmp_path)
    config.values["budget"] |= {"pipeline_budget_usd": 1.0, "budget_enforcement": enforcement}
    config.values["intelligence"] = {"enabled": True, "workspace_id": "w1", "project_id": "demo"}
    handlers = make_handlers(SQLiteStore(tmp_path / "ncp.db"), config=config)
    turn = {"agent_id": "a", "role": "r", "task": "t", "slot": "s", "intent": "i", "pipeline_id": "p"}
    handlers["ncp_post_turn"]({**turn, "result_summary": "done", "turn_id": "t1", "cost_usd": 2.0})
    trace = {"task_id": "t1", "run_id": "r1", "variant": "fixed"}
    return handlers["ncp_get_context"]({**turn, "trace": trace}), config


def test_a_blocked_pipeline_gets_no_traced_context(tmp_path: Path) -> None:
    answer, config = _spent(tmp_path, "block")
    assert answer["budget_exceeded"] is True and answer["context"] == "" and "retrieval" not in answer
    assert not ledger_for(config).path.exists()


def test_spending_does_not_change_the_fixed_control(tmp_path: Path) -> None:
    answer, config = _spent(tmp_path, "warn")
    assert answer["budget"]["status"] == "exceeded"
    assert answer["retrieval"]["payload"]["budget_tokens"] == config.context_token_budget
