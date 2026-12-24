"""Cost-tracking middleware.

Estimates per-turn costs from raw string lengths and records them
to the store.  The primary cost-logging path remains in the assembler
(``log_cost`` with full ``NCPResponse`` data); this middleware provides
a lightweight parallel estimate for observability.
"""

from __future__ import annotations

import time

from ncp.costs import calculate_cost
from ncp.middleware.base import Middleware
from ncp.tokens import estimate_tokens
from ncp.types import ConsciousBlock


class CostTrackingMiddleware(Middleware):
    """Records estimated cost telemetry via post_call.

    Uses :func:`ncp.tokens.estimate_tokens` and :func:`ncp.costs.calculate_cost`,
    falling back to ``0.0`` when the model has no configured pricing entry.
    """

    def __init__(
        self,
        store: object | None = None,
        *,
        pricing: dict[str, dict[str, float]] | None = None,
    ) -> None:
        self._store = store
        self._pricing = pricing

    def post_call(self, response: str, conscious: ConsciousBlock) -> str | None:
        if self._store is None:
            return None
        input_tok = max(1, estimate_tokens(f"{conscious.task} {conscious.slot}"))
        output_tok = max(1, estimate_tokens(response))
        model = getattr(conscious, "model", "unknown")
        try:
            cost_usd = calculate_cost(
                model=model,
                input_tokens=input_tok,
                output_tokens=output_tok,
                pricing=self._pricing,
            ).total_cost_usd
        except KeyError:
            cost_usd = 0.0

        if hasattr(self._store, "log_cost_raw"):
            self._store.log_cost_raw(
                agent_id=conscious.agent_id,
                model=model,
                input_tokens=input_tok,
                output_tokens=output_tok,
                cost_usd=cost_usd,
                pipeline_id=conscious.pipeline_id,
                turn_id=f"cost_est_{int(time.time() * 1000)}_{id(self)}",
                latency_ms=0,
            )
        return None
