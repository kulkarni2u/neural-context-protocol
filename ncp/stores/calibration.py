"""Shared trust-feedback math for calibration passes.

Both the direct retrieval-feedback boost and 1-hop trust propagation along
``caused_by`` edges live here so every store backend computes credit
assignment identically. Keeping this backend-agnostic (it operates on plain
``FeedbackRow`` records, not DB rows) makes it unit-testable without a store.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
import json

from ncp.types import OutcomeRecord


@dataclass(frozen=True)
class FeedbackRow:
    """Minimal per-chunk inputs needed for feedback calibration."""

    chunk_id: str
    base_trust: float
    retrieval_count: int
    caused_by: str | None = None
    dissent_count: int = 0
    pipeline_id: str | None = None


@dataclass
class FeedbackResult:
    """Computed trust updates and reporting metadata."""

    updates: list[tuple[float, str]] = field(default_factory=list)  # (new_trust, chunk_id)
    change_log: list[dict] = field(default_factory=list)
    consumed_chunk_ids: list[str] = field(default_factory=list)
    adjusted: int = 0
    skipped: int = 0
    # Ancestors adjusted via outcome-driven propagation (CAP-T3 multi-hop),
    # counted separately from retrieval/dissent-driven propagation so the
    # calibrate report can attribute credit by originating signal.
    outcome_propagated: int = 0


@dataclass(frozen=True)
class ReputationUpdate:
    """New Beta posterior values for one identity."""

    identity_id: str
    new_alpha: float
    new_beta: float
    obs_delta: int
    positive_evidence: float = 0.0
    negative_evidence: float = 0.0


_DISSENT_SATURATION = 3  # dissents needed for full penalty (vs 10 retrievals for full boost)


def compute_feedback_updates(
    rows: list[FeedbackRow],
    *,
    feedback_weight: float,
    propagation_factor: float,
    dissent_weight: float = 0.2,
    usage_prior_weight: float = 1.0,
    outcome_evidence: dict[str, float] | None = None,
    propagation_max_hops: int = 1,
) -> FeedbackResult:
    """Compute net trust deltas from retrieval feedback, dissent, and outcomes.

    WHEN ``outcome_evidence`` is present (CAP-T3), outcome evidence becomes the
    PRIMARY signal for per-chunk trust deltas.  Each chunk's net delta combines:

    - Outcome evidence: ``outcome_evidence[chunk_id]`` (positive for success,
      negative for failure, scaled by weight).  Applied at full strength.
    - Retrieval usage (weak prior): ``+feedback_weight * min(1, rc/10) * usage_prior_weight``
      when outcome evidence is present, else at full ``usage_prior_weight``.
    - Dissent penalty: ``-dissent_weight * min(1, dc/3)`` (always at full).

    When ``outcome_evidence`` is empty/None the function behaves exactly as
    before (retrieval counts drive the update at their full weight).

    Propagation: a fraction (``propagation_factor``) of each chunk's net delta
    flows up to ``propagation_max_hops`` hops along ``caused_by`` ancestry —
    crediting a cause for useful effects and debiting it for disputed ones.
    Hop *h* receives ``propagation_factor ** h`` of the originating delta.
    ``propagation_max_hops=1`` (the default) reproduces the original single-hop
    behavior exactly. Each ``FeedbackRow.caused_by`` is taken as the already-
    resolved parent id (callers pick the current ``caused_by`` scalar, falling
    back to a ``caused_by`` edge row only when the scalar is absent); walking
    further ancestry is just following that chain across ``rows``. A visited
    set per originating chunk makes the walk cycle-safe, and an ancestor must
    be among ``rows`` (live and not protected) to receive credit. A chunk that
    is both retrieved and an ancestor of another accumulates both/all
    contributions, and multiple descendants sharing an ancestor accumulate
    into that ancestor together. Since ``direct[cid]`` already folds outcome
    evidence into the same net delta as retrieval/dissent, an outcome-driven
    delta takes this identical propagation path with no special-casing
    (WI-P3, CAP-T3 extension). Ancestor entries whose credit originated (at
    least in part) from an outcome-evidenced descendant are tagged
    ``reason="outcome_propagation"`` instead of ``"trust_propagation"`` in
    ``change_log``, and counted in ``FeedbackResult.outcome_propagated``, so
    callers can attribute propagated credit to outcomes vs. retrieval/dissent.

    Caller is responsible for excluding protected (``user_verified``) chunks
    from ``rows`` before calling.
    """
    base_trust = {row.chunk_id: row.base_trust for row in rows}
    retrieval_count = {row.chunk_id: row.retrieval_count for row in rows}
    dissent_count = {row.chunk_id: row.dissent_count for row in rows}
    outcome_evidence = outcome_evidence or {}

    direct: dict[str, float] = {}
    for row in rows:
        cid = row.chunk_id
        delta = 0.0

        # Outcome evidence is the primary signal (CAP-T3)
        outcome_delta = outcome_evidence.get(cid, 0.0)
        if outcome_delta != 0.0:
            delta += outcome_delta

        # Retrieval usage becomes a weak prior when outcomes are present
        if row.retrieval_count > 0:
            retrieval_boost = feedback_weight * min(1.0, row.retrieval_count / 10)
            if outcome_evidence:
                retrieval_boost *= usage_prior_weight
            delta += retrieval_boost

        if row.dissent_count > 0:
            delta -= dissent_weight * min(1.0, row.dissent_count / _DISSENT_SATURATION)

        if delta != 0.0:
            direct[cid] = delta

    total: dict[str, float] = dict(direct)
    # Ancestors that received propagated credit originating (at least in
    # part) from an outcome-evidenced descendant. A descendant's whole net
    # delta propagates regardless of source (outcome/retrieval/dissent), but
    # this set lets the report distinguish outcome-driven propagation from
    # purely retrieval/dissent-driven propagation for attribution purposes.
    outcome_sourced_ancestors: set[str] = set()
    if propagation_factor > 0.0 and propagation_max_hops > 0:
        # caused_by may name a chunk in another pipeline; credit never crosses.
        pipeline_of = {row.chunk_id: row.pipeline_id for row in rows}
        parent_of = {
            row.chunk_id: row.caused_by
            for row in rows
            if row.caused_by and pipeline_of.get(row.caused_by) == row.pipeline_id
        }
        for row in rows:
            delta = direct.get(row.chunk_id, 0.0)
            if delta == 0.0:
                continue
            is_outcome_sourced = outcome_evidence.get(row.chunk_id, 0.0) != 0.0
            visited = {row.chunk_id}
            ancestor = parent_of.get(row.chunk_id)
            hop = 1
            while ancestor and ancestor in base_trust and ancestor not in visited and hop <= propagation_max_hops:
                total[ancestor] = total.get(ancestor, 0.0) + delta * (propagation_factor**hop)
                if is_outcome_sourced:
                    outcome_sourced_ancestors.add(ancestor)
                visited.add(ancestor)
                hop += 1
                ancestor = parent_of.get(ancestor)

    result = FeedbackResult()
    result.consumed_chunk_ids = [
        row.chunk_id for row in rows if row.retrieval_count > 0 or row.dissent_count > 0
    ]
    adjusted_ids: set[str] = set()
    for chunk_id, delta in total.items():
        old_trust = base_trust[chunk_id]
        new_trust = min(1.0, max(0.0, old_trust + delta))
        if new_trust == old_trust:
            continue
        entry: dict = {
            "chunk_id": chunk_id,
            "old_trust": old_trust,
            "new_trust": new_trust,
        }
        if chunk_id in direct:
            rc = retrieval_count.get(chunk_id, 0)
            dc = dissent_count.get(chunk_id, 0)
            oe = outcome_evidence.get(chunk_id, 0.0)
            if oe > 0:
                entry["reason"] = "outcome_success"
                entry["outcome_evidence"] = oe
            elif oe < 0:
                entry["reason"] = "outcome_failure"
                entry["outcome_evidence"] = oe
            elif rc > 0 and dc > 0:
                entry["reason"] = "mixed_feedback"
                entry["retrieval_count"] = rc
                entry["dissent_count"] = dc
            elif dc > 0:
                entry["reason"] = "dissent_penalty"
                entry["dissent_count"] = dc
            else:
                entry["reason"] = "retrieval_feedback"
                entry["retrieval_count"] = rc
        elif chunk_id in outcome_sourced_ancestors:
            entry["reason"] = "outcome_propagation"
        else:
            entry["reason"] = "trust_propagation"
        result.change_log.append(entry)
        result.updates.append((new_trust, chunk_id))
        adjusted_ids.add(chunk_id)

    result.adjusted = len(adjusted_ids)
    result.skipped = len(rows) - len(adjusted_ids)
    result.outcome_propagated = sum(
        1 for entry in result.change_log if entry.get("reason") == "outcome_propagation"
    )
    return result


def scope_outcomes_to_rows(
    outcomes: list[OutcomeRecord],
    eligible_ids: "set[str] | frozenset[str]",
    applied_pairs: "set[tuple[str, str]]",
) -> list[OutcomeRecord]:
    """Restrict each outcome to chunks this calibration run may still apply it to.

    A chunk is kept when it is in ``eligible_ids`` (the calibrated feedback
    rows) and the ``(outcome_id, chunk_id)`` pair is not already in
    ``applied_pairs``. Outcomes left with no chunks are dropped.
    """
    scoped: list[OutcomeRecord] = []
    for out in outcomes:
        kept = [
            cid
            for cid in dict.fromkeys(out.chunk_ids)
            if cid in eligible_ids and (out.outcome_id, cid) not in applied_pairs
        ]
        if not kept:
            continue
        scoped.append(out.model_copy(update={"chunk_ids": kept}))
    return scoped


# The only merge whose loser may hand its outcome feedback to the survivor:
# consolidation found the two chunks equivalent. Supersession, contradiction
# and every other edge deliberately have no alias -- their feedback must not
# transfer.
EQUIVALENT_CONSOLIDATION = "equivalent_consolidation"
CHUNK_ALIAS_REASONS: frozenset[str] = frozenset({EQUIVALENT_CONSOLIDATION})
MAX_ALIAS_DEPTH = 32


def validate_chunk_alias(alias_id: str, target_id: str, reason: str) -> None:
    """Reject aliases that could transfer feedback outside an equivalent merge."""
    if reason not in CHUNK_ALIAS_REASONS:
        raise ValueError(f"invalid chunk alias reason {reason!r}; expected one of {sorted(CHUNK_ALIAS_REASONS)}")
    if not alias_id or not target_id or alias_id == target_id:
        raise ValueError("a chunk alias needs two distinct, non-empty chunk ids")


def resolve_chunk_alias(chunk_id: str, aliases: dict[str, str]) -> str:
    """Follow ``aliases`` (loser -> keeper) to the surviving chunk id.

    Chains from repeated consolidation are followed; a cycle or an
    over-deep chain resolves to the last id reached rather than looping.
    """
    seen = {chunk_id}
    current = chunk_id
    for _ in range(MAX_ALIAS_DEPTH):
        target = aliases.get(current)
        if target is None or target in seen:
            break
        seen.add(target)
        current = target
    return current


def apply_outcome_aliases(
    outcomes: list[OutcomeRecord],
    aliases: dict[str, str],
    applied_pairs: "set[tuple[str, str]]",
) -> tuple[list[OutcomeRecord], set[tuple[str, str]], list[dict]]:
    """Map outcome chunk ids to their effective (post-consolidation) ids.

    Returns ``(effective_outcomes, effective_applied_pairs, audit)``:

    - each outcome's ids resolved through ``aliases`` and de-duplicated, so
      several merged losers credit their keeper once per outcome;
    - ``applied_pairs`` extended with the effective id of every pair already
      applied to a loser, so evidence a loser received before the merge is
      never re-applied to its keeper;
    - one audit entry per remapped id, keeping original and effective ids.

    The stored outcome rows are not modified; only calibration sees the
    effective ids.
    """
    if not aliases:
        return outcomes, set(applied_pairs), []
    effective_pairs = set(applied_pairs)
    effective_pairs.update(
        (oid, resolve_chunk_alias(cid, aliases)) for oid, cid in applied_pairs
    )
    audit: list[dict] = []
    effective: list[OutcomeRecord] = []
    for out in outcomes:
        ids: dict[str, None] = {}
        for cid in out.chunk_ids:
            target = resolve_chunk_alias(cid, aliases)
            if target != cid:
                audit.append({
                    "reason": "outcome_alias",
                    "outcome_id": out.outcome_id,
                    "original_chunk_id": cid,
                    "effective_chunk_id": target,
                })
            ids.setdefault(target, None)
        resolved = list(ids)
        effective.append(out if resolved == out.chunk_ids else out.model_copy(update={"chunk_ids": resolved}))
    return effective, effective_pairs, audit


def apply_outcome_step_aliases(
    outcomes: list[OutcomeRecord],
    aliases: dict[str, str],
    applied_steps: dict[tuple[str, str], float],
) -> tuple[list[OutcomeRecord], dict[tuple[str, str], float], list[dict]]:
    """Map outcome chunk ids and cumulative applied steps through ``aliases``.

    When multiple merged losers carry different prior ``applied_step`` values
    for the same outcome, the keeper inherits the maximum cumulative step so
    neither partial nor full evidence is double-applied.
    """
    if not aliases:
        return outcomes, dict(applied_steps), []
    effective_steps: dict[tuple[str, str], float] = dict(applied_steps)
    for (oid, cid), step in applied_steps.items():
        target = resolve_chunk_alias(cid, aliases)
        key = (oid, target)
        effective_steps[key] = max(effective_steps.get(key, 0.0), float(step))
    audit: list[dict] = []
    effective: list[OutcomeRecord] = []
    for out in outcomes:
        ids: dict[str, None] = {}
        for cid in out.chunk_ids:
            target = resolve_chunk_alias(cid, aliases)
            if target != cid:
                audit.append({
                    "reason": "outcome_alias",
                    "outcome_id": out.outcome_id,
                    "original_chunk_id": cid,
                    "effective_chunk_id": target,
                })
            ids.setdefault(target, None)
        resolved = list(ids)
        effective.append(out if resolved == out.chunk_ids else out.model_copy(update={"chunk_ids": resolved}))
    return effective, effective_steps, audit


def scope_outcome_steps(
    outcomes: list[OutcomeRecord],
    eligible_ids: "set[str] | frozenset[str]",
    applied_steps: dict[tuple[str, str], float],
    *,
    outcome_step: float = 1.0,
) -> tuple[list[OutcomeRecord], dict[tuple[str, str], float], list[tuple[str, str, float]]]:
    """Compute remaining outcome step deltas for eligible ``(outcome, chunk)`` pairs.

    Returns ``(scoped_outcomes, pair_deltas, applied_entries)`` where:
    - ``pair_deltas`` maps ``(outcome_id, chunk_id)`` to the incremental step
      to apply in this pass (``outcome_step - prev_step``).
    - ``applied_entries`` lists ``(outcome_id, chunk_id, new_cumulative_step)``
      to persist in ``outcome_applications`` (capped at ``1.0``).

    Pairs whose prior cumulative step already meets or exceeds ``outcome_step``
    are skipped so repeated partial runs (e.g. ``auto_calibrate`` at ``0.1``)
    do not double-apply, while a later full pass (``1.0``) applies the
    remaining ``0.9``.
    """
    target_step = max(0.0, min(1.0, float(outcome_step)))
    eps = 1e-12
    scoped: list[OutcomeRecord] = []
    pair_deltas: dict[tuple[str, str], float] = {}
    applied_entries: list[tuple[str, str, float]] = []
    for out in outcomes:
        kept: list[str] = []
        for cid in dict.fromkeys(out.chunk_ids):
            if cid not in eligible_ids:
                continue
            prev_step = float(applied_steps.get((out.outcome_id, cid), 0.0))
            if prev_step >= target_step - eps:
                continue
            remaining = max(0.0, target_step - prev_step)
            if remaining <= eps:
                continue
            pair_deltas[(out.outcome_id, cid)] = remaining
            applied_entries.append((out.outcome_id, cid, min(1.0, prev_step + remaining)))
            kept.append(cid)
        if kept:
            scoped.append(out.model_copy(update={"chunk_ids": kept}))
    return scoped, pair_deltas, applied_entries


def settled_outcome_ids(
    outcomes: list[OutcomeRecord],
    applied_pairs: "set[tuple[str, str]]",
    calibratable_ids: "set[str] | frozenset[str]",
) -> list[str]:
    """Return ids of outcomes whose every chunk is settled.

    A chunk is settled when its pair is in ``applied_pairs`` (previously or
    just applied) or it is not in ``calibratable_ids`` (missing, tombstoned or
    ``user_verified``, so it can never receive evidence). Outcomes with no
    chunk ids are trivially settled.
    """
    return [
        out.outcome_id
        for out in outcomes
        if all(
            (out.outcome_id, cid) in applied_pairs or cid not in calibratable_ids
            for cid in out.chunk_ids
        )
    ]


def compute_outcome_evidence(
    outcomes: list[OutcomeRecord],
    *,
    self_report_weight: float = 1.0,
    outcome_step: float = 1.0,
    pair_steps: dict[tuple[str, str], float] | None = None,
) -> dict[str, float]:
    """Aggregate outcome evidence into per-chunk deltas.

    Returns ``{chunk_id: net_delta}`` where success outcomes contribute
    ``+weight`` and failures contribute ``-weight``. Outcomes whose
    ``eval_source`` is ``"self_report"`` are scaled by ``self_report_weight``
    (``[calibration].self_report_weight``; 1.0 leaves behavior unchanged). Every
    outcome is further scaled by ``outcome_step`` (1.0 = unchanged; auto-calibration
    passes ``[calibration].auto_outcome_step``), or by ``pair_steps[(oid, cid)]``
    when provided for partial-step catch-up passes.
    """
    evidence: dict[str, float] = {}
    for out in outcomes:
        weight = out.weight
        if out.eval_source == "self_report":
            weight *= self_report_weight
        base_delta = weight if out.success else -weight
        for cid in out.chunk_ids:
            step = (
                pair_steps.get((out.outcome_id, cid), outcome_step)
                if pair_steps is not None
                else outcome_step
            )
            if step <= 0.0:
                continue
            evidence[cid] = evidence.get(cid, 0.0) + base_delta * step
    return evidence


def registered_skill_chunk_ids(
    rows: Iterable[tuple[str, Sequence[str] | str | None]],
) -> set[str]:
    """Chunk ids belonging to user-registered skill versions (R9 decay exemption).

    ``rows`` are ``(chunk_id, conditions)`` for ``src="skill_ref"`` chunks;
    ``conditions`` may be a list or its JSON text.
    ``skill_cache`` marks only a version's manifest with ``registered_by:user``;
    its sections carry the same ``skill:<id>`` and ``hash:<h>`` conditions, so
    every chunk sharing a ``(skill, hash)`` pair with a marked manifest is exempt.
    """
    materialized: list[tuple[str, list[str]]] = []
    for cid, conds in rows:
        if isinstance(conds, str):
            try:
                conds = json.loads(conds)
            except ValueError:
                conds = []
        materialized.append((cid, [str(c) for c in (conds or [])]))
    marked: set[tuple[str, str]] = set()
    for _cid, conds in materialized:
        if "registered_by:user" in conds:
            skill = next((c for c in conds if c.startswith("skill:")), "")
            chash = next((c for c in conds if c.startswith("hash:")), "")
            marked.add((skill, chash))
    exempt: set[str] = set()
    for cid, conds in materialized:
        skill = next((c for c in conds if c.startswith("skill:")), "")
        chash = next((c for c in conds if c.startswith("hash:")), "")
        if "registered_by:user" in conds or (skill, chash) in marked:
            exempt.add(cid)
    return exempt


def rollup_reputation(
    change_log: list[dict],
    chunk_author: dict[str, str],
    prior: dict[str, tuple[float, float]],
    *,
    gain: float,
    forget: float,
    K_CONF: int = 20,
    outcome_evidence: dict[str, float] | None = None,
) -> tuple[ReputationUpdate, ...]:
    """Roll chunk trust deltas up to per-identity Beta posterior updates.

    When ``outcome_evidence`` is provided (CAP-T3), it is also reflected in
    the evidence counts so the reputation rollup correctly captures outcome-
    based evidence in addition to retrieval/dissent-based deltas.
    """
    outcome_evidence = outcome_evidence or {}
    del K_CONF  # Readers derive confidence from obs_count; keep the spec-level API.

    pos: dict[str, float] = {}
    neg: dict[str, float] = {}
    obs: dict[str, int] = {}

    applied_pos: dict[str, float] = {}
    applied_neg: dict[str, float] = {}
    counted_chunks: set[str] = set()

    for entry in change_log:
        chunk_id = entry.get("chunk_id")
        if not isinstance(chunk_id, str):
            continue
        identity_id = chunk_author.get(chunk_id)
        if identity_id is None:
            continue

        old_trust = float(entry.get("old_trust", 0.0))
        new_trust = float(entry.get("new_trust", old_trust))
        delta = new_trust - old_trust
        if delta > 0:
            pos[identity_id] = pos.get(identity_id, 0.0) + delta
            applied_pos[chunk_id] = applied_pos.get(chunk_id, 0.0) + delta
        elif delta < 0:
            neg[identity_id] = neg.get(identity_id, 0.0) + (-delta)
            applied_neg[chunk_id] = applied_neg.get(chunk_id, 0.0) + (-delta)
        else:
            continue
        counted_chunks.add(chunk_id)
        obs[identity_id] = obs.get(identity_id, 0) + 1

    # Fold only the unapplied clamped remainder of outcome evidence into
    # reputation so deltas already reflected in change_log are not double-counted.
    for chunk_id, oe_delta in outcome_evidence.items():
        if oe_delta == 0.0:
            continue
        identity_id = chunk_author.get(chunk_id)
        if identity_id is None:
            continue
        if oe_delta > 0:
            remainder = oe_delta - applied_pos.get(chunk_id, 0.0)
            if remainder <= 0.0:
                continue
            pos[identity_id] = pos.get(identity_id, 0.0) + remainder
        else:
            remainder = (-oe_delta) - applied_neg.get(chunk_id, 0.0)
            if remainder <= 0.0:
                continue
            neg[identity_id] = neg.get(identity_id, 0.0) + remainder
        if chunk_id not in counted_chunks:
            obs[identity_id] = obs.get(identity_id, 0) + 1

    updates: list[ReputationUpdate] = []
    for identity_id in sorted(obs):
        alpha, beta = prior.get(identity_id, (1.0, 1.0))
        decayed_alpha = 1.0 + max(0.0, alpha - 1.0) * forget
        decayed_beta = 1.0 + max(0.0, beta - 1.0) * forget
        positive_evidence = pos.get(identity_id, 0.0) * gain
        negative_evidence = neg.get(identity_id, 0.0) * gain
        updates.append(
            ReputationUpdate(
                identity_id=identity_id,
                new_alpha=max(1.0, decayed_alpha + positive_evidence),
                new_beta=max(1.0, decayed_beta + negative_evidence),
                obs_delta=obs[identity_id],
                positive_evidence=positive_evidence,
                negative_evidence=negative_evidence,
            )
        )
    return tuple(updates)
