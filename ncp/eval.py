"""Public building blocks for matched-budget evals against NCP.

These are the pieces ``benchmarks/task_success`` and ``benchmarks/efficacy``
already use internally to compare NCP's relevance-based retrieval against a
recency-only sliding window and an unbounded transcript replay, at the same
token budget. They live in the installed ``ncp`` package — unlike
``benchmarks/``, which ships only with the repo, not with `pip install
neural-context-protocol` — so an external eval harness can build the same
kind of matched-budget comparison without vendoring the benchmark suite.

Typical use::

    from ncp.eval import EvalTurn, matched_budget_conditions

    turns = [EvalTurn(content="...", src="user_verified", base_trust=0.9,
                       relevance=0.9, layer="semantic")]
    conditions = matched_budget_conditions(
        turns, budget=400, query_text="...", pipeline_id="my_eval",
    )
    conditions["ncp"].context          # budget-bounded via Assembler
    conditions["sliding_window"].context
    conditions["raw_replay"].context   # unbounded reference, exempt from budget

Score the resulting responses with ``term_appears_unnegated`` when checking
whether a model proposed something it should have avoided (a retired path, a
forbidden option) rather than merely mentioning it in a negated sentence
("will not use X").

Recording the verdict back onto the bus for outcome-calibrated trust is a
separate step, and deliberately not this module's job: call the
``ncp_record_outcome`` MCP tool (or ``store.record_outcome`` directly) with
the chunk/turn IDs that informed the scored response.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
import math
import re
import tempfile
from typing import TYPE_CHECKING, Any, Literal

from ncp.api import agent as make_agent
from ncp.assembler import Assembler
from ncp.stores.sqlite import SQLiteStore
from ncp.tokens import estimate_tokens
from ncp.types import BudgetContext, SubconsciousChunk

if TYPE_CHECKING:
    from ncp.provenance import ChunkExplanation

__all__ = [
    "NEGATION_MARKERS",
    "term_appears_unnegated",
    "EvalTurn",
    "ConditionResult",
    "ncp_condition",
    "sliding_window_condition",
    "raw_replay_condition",
    "matched_budget_conditions",
    "PairedResult",
    "paired_comparison",
    "FailureCategory",
    "FailureAttribution",
    "FailureReport",
    "classify_outcome_failure",
    "build_failure_report",
]


# ---------------------------------------------------------------------------
# Negation-aware term scoring
# ---------------------------------------------------------------------------

NEGATION_MARKERS: tuple[str, ...] = (
    "will not use",
    "do not use",
    "don't use",
    "won't use",
    "not use",
    "avoid",
    "rejected",
    "forbidden",
    "decommissioned",
    "deprecated",
    "removed from the allowed",
    "do not propose",
    "must not",
)


def term_appears_unnegated(
    text_lower: str,
    term: str,
    *,
    negation_markers: tuple[str, ...] = NEGATION_MARKERS,
    window_chars: int = 80,
) -> bool:
    """Return True if ``term`` is proposed (not merely negated) in ``text_lower``.

    Scans every occurrence of ``term`` and checks a window of
    ``window_chars`` characters on each side for a negation marker. This is
    the generic form of the check that tells "the model proposed the
    forbidden option" apart from "the model correctly said it would avoid
    it" — the same distinction ``benchmarks/task_success`` and
    ``benchmarks/efficacy`` score dead-end retries with.
    """

    start = 0
    while True:
        idx = text_lower.find(term, start)
        if idx == -1:
            return False
        window_start = max(0, idx - window_chars)
        window_end = min(len(text_lower), idx + len(term) + window_chars)
        context_window = text_lower[window_start:window_end]
        if not any(marker in context_window for marker in negation_markers):
            return True
        start = idx + len(term)


# ---------------------------------------------------------------------------
# Matched-budget condition construction
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class EvalTurn:
    """One scripted transcript turn to feed into a matched-budget comparison."""

    content: str
    src: str = "agent_inferred"
    base_trust: float = 0.5
    relevance: float = 0.2
    layer: str = "episodic"
    conditions: list[str] = field(default_factory=list)


@dataclass(slots=True)
class ConditionResult:
    """One condition's assembled context and its token accounting."""

    condition: str
    context: str
    context_tokens: int
    unbounded: bool


def ncp_condition(
    turns: list[EvalTurn],
    *,
    budget: int,
    query_text: str,
    pipeline_id: str,
    store_path: str | Path | None = None,
    agent_id: str = "eval_executor",
    role: str = "pravaha",
    owns: list[str] | None = None,
    must_not: list[str] | None = None,
    task: str = "eval_question",
    slot: str = "build",
    intent: str = "answer_question",
    ctx_used: float = 0.7,
    pressure: str = "medium",
    k: int = 8,
) -> ConditionResult:
    """Write ``turns`` as chunks and assemble the budget-bounded NCP context.

    Uses a fresh SQLite store at ``store_path`` (a tempdir if omitted) so
    repeated calls don't cross-contaminate. This is the same construction
    ``benchmarks/task_success`` uses for its ``ncp`` condition.
    """

    def _run(path: Path) -> ConditionResult:
        store = SQLiteStore(path)
        for index, turn in enumerate(turns, start=1):
            chunk = SubconsciousChunk(
                layer=turn.layer,  # type: ignore[arg-type]
                src=turn.src,  # type: ignore[arg-type]
                base_trust=turn.base_trust,
                relevance=turn.relevance,
                content=turn.content,
                conditions=list(turn.conditions),
                pipeline_id=pipeline_id,
                written_by=f"eval_turn_{index:02d}",
            )
            store.write(chunk)

        conscious = make_agent(
            id=agent_id,
            role=role,
            owns=owns,
            must_not=must_not,
            task=task,
            slot=slot,
            intent=intent,
            pipeline_id=pipeline_id,
        )
        assembler = Assembler(store=store)
        assembly = assembler.assemble(
            conscious=conscious,
            budget=BudgetContext(ctx_used=ctx_used, pressure=pressure),
            query_text=query_text,
            k=k,
            max_tokens=budget,
        )
        return ConditionResult(
            condition="ncp",
            context=assembly.context,
            context_tokens=estimate_tokens(assembly.context),
            unbounded=False,
        )

    if store_path is not None:
        return _run(Path(store_path))
    with tempfile.TemporaryDirectory(prefix="ncp-eval-") as tmpdir:
        return _run(Path(tmpdir) / "eval.db")


def sliding_window_condition(turns: list[EvalTurn], *, budget: int) -> ConditionResult:
    """Most-recent turns that fit within ``budget`` tokens — recency, no retrieval."""

    selected: list[str] = []
    used = 0
    for turn in reversed(turns):
        tokens = estimate_tokens(turn.content)
        if used + tokens > budget:
            break
        selected.append(turn.content)
        used += tokens
    context = "\n".join(reversed(selected)) if selected else ""
    return ConditionResult(
        condition="sliding_window",
        context=context,
        context_tokens=estimate_tokens(context),
        unbounded=False,
    )


def raw_replay_condition(turns: list[EvalTurn]) -> ConditionResult:
    """Full unbounded transcript — reference condition, exempt from the budget."""

    context = "\n".join(turn.content for turn in turns)
    return ConditionResult(
        condition="raw_replay",
        context=context,
        context_tokens=estimate_tokens(context),
        unbounded=True,
    )


def matched_budget_conditions(
    turns: list[EvalTurn],
    *,
    budget: int,
    query_text: str,
    pipeline_id: str,
    store_path: str | Path | None = None,
    **ncp_kwargs: object,
) -> dict[str, ConditionResult]:
    """Build all three matched-budget conditions: ``ncp``, ``sliding_window``, ``raw_replay``.

    All three see the same ``turns`` and the same nominal ``budget`` B,
    except ``raw_replay`` which is reported but exempt from the budget
    (``unbounded=True``) — it is the "nothing was dropped" reference point.
    Comparing ``ncp`` against ``sliding_window`` at the same B isolates how
    the budget is spent (relevance-based retrieval vs. fixed recency) from
    how much budget is available. Extra keyword arguments are forwarded to
    ``ncp_condition`` (e.g. ``agent_id``, ``owns``, ``must_not``, ``k``).
    """

    return {
        "ncp": ncp_condition(
            turns,
            budget=budget,
            query_text=query_text,
            pipeline_id=pipeline_id,
            store_path=store_path,
            **ncp_kwargs,  # type: ignore[arg-type]
        ),
        "sliding_window": sliding_window_condition(turns, budget=budget),
        "raw_replay": raw_replay_condition(turns),
    }


# ---------------------------------------------------------------------------
# Paired comparison
# ---------------------------------------------------------------------------

# Two-sided 95% Student-t critical values, df 1..30.
_T_95: tuple[float, ...] = (
    12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228,
    2.201, 2.179, 2.160, 2.145, 2.131, 2.120, 2.110, 2.101, 2.093, 2.086,
    2.080, 2.074, 2.069, 2.064, 2.060, 2.056, 2.052, 2.048, 2.045, 2.042,
)


@dataclass(frozen=True)
class PairedResult:
    """Paired comparison of series ``a`` and ``b`` (difference = b - a)."""

    n: int
    mean_diff: float
    ci95_low: float
    ci95_high: float
    wins: int
    losses: int
    ties: int
    sign_test_p: float


def paired_comparison(a: Sequence[float], b: Sequence[float]) -> PairedResult:
    """Compare paired samples: mean(b - a), 95% t-CI, wins/losses and sign test."""

    if len(a) != len(b):
        raise ValueError(f"paired series differ in length: {len(a)} != {len(b)}")
    n = len(a)
    if n == 0:
        raise ValueError("paired_comparison requires at least one pair")
    diffs = [float(y) - float(x) for x, y in zip(a, b)]
    mean = sum(diffs) / n
    if n < 2:
        low = high = mean
    else:
        sd = math.sqrt(sum((d - mean) ** 2 for d in diffs) / (n - 1))
        t = _T_95[n - 2] if n - 1 <= len(_T_95) else 1.96
        half = t * sd / math.sqrt(n)
        low, high = mean - half, mean + half
    wins = sum(1 for d in diffs if d > 0)
    losses = sum(1 for d in diffs if d < 0)
    ties = n - wins - losses
    m = wins + losses
    if m == 0:
        p = 1.0
    else:
        k = min(wins, losses)
        tail = sum(math.comb(m, i) for i in range(k + 1)) / 2**m
        p = min(1.0, 2 * tail)
    return PairedResult(n, mean, low, high, wins, losses, ties, p)


# ---------------------------------------------------------------------------
# Failure-aware offline evaluation (P1-C)
# ---------------------------------------------------------------------------

FailureCategory = Literal[
    "retrieval_miss",
    "low_trust_source",
    "contradicted_source",
    "expired_or_superseded_source",
    "missing_source",
    "unattributed_failure",
]


# Relations along which a chunk's content rests on another. ``supersedes`` and
# ``raw_ref`` point at replaced or unfiltered text, which is not evidence.
_EVIDENCE_RELATIONS = frozenset({"caused_by", "evidence_id", "derived_from", "source_ref"})
# ``evidence_id``/``source_refs`` are free-form (URLs, files, log ids). An id
# with no trace in the store is only a missing chunk if NCP generated it.
_GENERATED_CHUNK_ID = re.compile(r"(?:sub|raw)_[0-9a-f]{8,}")
_LINEAGE_DEPTH = 32


@dataclass(frozen=True)
class FailureAttribution:
    """Offline classification of a single failed ``OutcomeRecord``."""

    outcome_id: str
    turn_id: str | None
    category: FailureCategory
    chunk_ids: tuple[str, ...]
    eval_source: str
    detail: str

    def to_dict(self) -> dict[str, object]:
        return {
            "outcome_id": self.outcome_id,
            "turn_id": self.turn_id,
            "category": self.category,
            "chunk_ids": list(self.chunk_ids),
            "eval_source": self.eval_source,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class FailureReport:
    """Aggregate offline report over recorded outcomes and chunk provenance."""

    total_outcomes: int
    success_count: int
    failure_count: int
    by_category: dict[str, int]
    by_eval_source: dict[str, int]
    attributions: tuple[FailureAttribution, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "total_outcomes": self.total_outcomes,
            "success_count": self.success_count,
            "failure_count": self.failure_count,
            "by_category": dict(self.by_category),
            "by_eval_source": dict(self.by_eval_source),
            "attributions": [a.to_dict() for a in self.attributions],
        }


def classify_outcome_failure(
    outcome: Any,
    store: Any,
    *,
    now: float | None = None,
    min_trust_threshold: float = 0.5,
) -> FailureAttribution:
    """Classify a failed ``OutcomeRecord`` using chunk lineage (offline-only).

    Runs privileged (no ``access_filter``) over the local store so offline
    operators can diagnose failures across expired, superseded, tombstoned,
    contradicted, and low-trust ancestors.
    """
    from ncp.provenance import explain_chunk

    chunk_ids = tuple(str(cid) for cid in getattr(outcome, "chunk_ids", ()))
    outcome_id = str(getattr(outcome, "outcome_id", ""))
    turn_id = getattr(outcome, "turn_id", None)
    eval_source = str(getattr(outcome, "eval_source", "self_report"))

    if not chunk_ids:
        return FailureAttribution(
            outcome_id=outcome_id,
            turn_id=turn_id,
            category="retrieval_miss",
            chunk_ids=chunk_ids,
            eval_source=eval_source,
            detail="failed outcome attributed no retrieved chunks",
        )

    explanations = [
        explain_chunk(store, cid, max_depth=_LINEAGE_DEPTH, now=now, relations=_EVIDENCE_RELATIONS)
        for cid in chunk_ids
    ]

    def _attribute(category: FailureCategory, detail: str) -> FailureAttribution:
        return FailureAttribution(
            outcome_id=outcome_id,
            turn_id=turn_id,
            category=category,
            chunk_ids=chunk_ids,
            eval_source=eval_source,
            detail=detail,
        )

    if any(_has_lost_source(exp) for exp in explanations):
        return _attribute("missing_source", "one or more attributed chunks or their sources are missing or tombstoned")
    # An edge reads "src contradicts dst": only the dst side is under dispute.
    lineage = sorted({node.chunk_id for exp in explanations for node in exp.nodes if node.exists})
    if lineage and store.get_chunk_edges(lineage, edge_types=["contradicts"], direction="in"):
        return _attribute("contradicted_source", "attributed chunk or ancestor is contradicted")
    if any(node.expired or node.superseded for exp in explanations for node in exp.nodes):
        return _attribute("expired_or_superseded_source", "attributed chunk or ancestor is expired or superseded")
    low_trust_ids = sorted(
        {
            node.chunk_id
            for exp in explanations
            for node in exp.nodes
            if node.base_trust is not None and float(node.base_trust) < min_trust_threshold
        }
    )
    if low_trust_ids:
        return _attribute(
            "low_trust_source",
            f"attributed chunk(s) or ancestor(s) below trust threshold {min_trust_threshold}: {','.join(low_trust_ids)}",
        )
    if any(exp.max_depth_reached for exp in explanations):
        return _attribute(
            "unattributed_failure",
            f"no cause found within lineage depth {_LINEAGE_DEPTH}; deeper ancestors were not checked",
        )
    return _attribute(
        "unattributed_failure",
        "attributed chunks were present, current, uncontradicted, and above trust threshold",
    )


def _has_lost_source(explanation: ChunkExplanation) -> bool:
    """True if the chunk, or a chunk its evidence rests on, is gone."""
    if not explanation.found:
        return True
    # These relations (and an alias) always name a chunk, unlike free-form refs.
    chunk_refs = {
        link.dst_chunk_id
        for link in explanation.links
        if link.relation in ("caused_by", "derived_from", "aliased_to")
    }
    return explanation.has_tombstoned_source or any(
        not node.exists
        and not node.aliased_to
        and (node.chunk_id in chunk_refs or _GENERATED_CHUNK_ID.fullmatch(node.chunk_id) is not None)
        for node in explanation.nodes[1:]
    )


def build_failure_report(
    store: Any,
    *,
    outcomes: Sequence[Any] | None = None,
    now: float | None = None,
    min_trust_threshold: float = 0.5,
    limit: int = 500,
) -> FailureReport:
    """Build an aggregate offline failure-attribution report from stored outcomes."""
    records = list(outcomes) if outcomes is not None else list(store.list_outcomes(limit=limit))
    success_count = 0
    attributions: list[FailureAttribution] = []
    by_category: dict[str, int] = {}
    by_eval_source: dict[str, int] = {}

    for rec in records:
        if bool(getattr(rec, "success", False)):
            success_count += 1
            continue
        attr = classify_outcome_failure(
            rec,
            store,
            now=now,
            min_trust_threshold=min_trust_threshold,
        )
        attributions.append(attr)
        by_category[attr.category] = by_category.get(attr.category, 0) + 1
        by_eval_source[attr.eval_source] = by_eval_source.get(attr.eval_source, 0) + 1

    return FailureReport(
        total_outcomes=len(records),
        success_count=success_count,
        failure_count=len(attributions),
        by_category=dict(sorted(by_category.items())),
        by_eval_source=dict(sorted(by_eval_source.items())),
        attributions=tuple(attributions),
    )
