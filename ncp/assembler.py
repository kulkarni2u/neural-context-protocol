"""Assembly pipeline for conscious state, retrieved chunks, and whispers.

Implements the normative 7-step assembly sequence from NCP spec §6.1.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from hashlib import sha256
import json
import time
from typing import TYPE_CHECKING, Any, Literal, cast

import anyio

from ncp.coherence import CoherenceChecker
from ncp.config import NCPConfig
from ncp.distill import distill_chunk
from ncp.encoder import PidginEncoder
from ncp.middleware.base import MiddlewarePipeline
from ncp.stores.base import BaseStore
from ncp.stores.graph import may_supersede, parse_supersedes_ids
from ncp.stores.consolidation import reduce_candidates
from ncp.stores.retrieval import DEFAULT_RETRIEVAL_POLICY, apply_diversity_limit, apply_mmr_selection, build_lexical_candidates, normalize_query_terms
from ncp.tokens import estimate_budget_tokens
from ncp.types import BudgetContext, ConsciousBlock, NCPResponse, SubconsciousChunk, TurnRecord, Whisper

if TYPE_CHECKING:
    from ncp.integration.reads import Basis, ProtectedStore
    from ncp.integration.visibility import ReadGuard
    from ncp.ontology.enrichment import GraphContext, OntologyEnricher


# How a delivered chunk reached the context. ``recent_ref`` and ``cold_start``
# chunks are synthesized at assembly time and are not stored chunks, so they
# are never linked to a turn as retrieved evidence.
# ``required`` ones were named by the caller (see ``Selection``).
EvidenceSource = Literal["retrieval", "graph_expansion", "recent_ref", "cold_start", "required"]
_SYNTHETIC_EVIDENCE_SOURCES: frozenset[str] = frozenset({"recent_ref", "cold_start"})
# What the stores use for ``diversity_limit`` unless they are told.
_DIVERSITY_LIMIT = 2


class RequiredUnavailable(ValueError):
    """Required chunks that cannot be shown. Whether one is missing, outdated or not allowed is not told."""

    def __init__(self, chunk_ids: Sequence[str]) -> None:
        self.chunk_ids = list(chunk_ids)
        super().__init__("a required chunk is not available")


class InsufficientBudget(ValueError):
    """What must be in the context does not fit, so there is no context: nothing required is ever left out."""

    def __init__(self, required_tokens: int, budget_tokens: int) -> None:
        self.required_tokens = required_tokens
        self.budget_tokens = budget_tokens
        super().__init__(f"required context needs {required_tokens} tokens, the budget is {budget_tokens}")


@dataclass(frozen=True, slots=True)
class Selection:
    """Asks an assembly to keep some chunks whatever happens, and to tell what it selected and why.

    ``required_ids`` are shown whole and first. They take no place from the
    optional chunks, only tokens. ``optional_budget`` is given the tokens that
    are left for optional material and returns how many of them to use.
    """

    required_ids: tuple[str, ...] = ()
    optional_budget: Callable[[int], int] | None = None


@dataclass(frozen=True, slots=True)
class SelectedItem:
    """One chunk of the final context. It has no text."""

    chunk_id: str
    revision: str
    required: bool
    reason: str
    estimated_tokens: int
    seen: bool = False
    shortened: bool = False


@dataclass(slots=True)
class SelectionTrace:
    """What an assembly with a ``Selection`` decided."""

    budget_tokens: int = 0
    # The agent block without its optional lists, and the budget header.
    fixed_tokens: int = 0
    required: list[SubconsciousChunk] = field(default_factory=list)
    # Of the whole text, before anything was shortened to fit.
    revisions: dict[str, str] = field(default_factory=dict)
    items: list[SelectedItem] = field(default_factory=list)

    @property
    def required_ids(self) -> frozenset[str]:
        return frozenset(chunk.chunk_id for chunk in self.required)


@dataclass(slots=True)
class AssemblyResult:
    """Structured result from one assembly pass."""

    context: str
    conscious: ConsciousBlock
    chunks: list[SubconsciousChunk]
    whispers: list[Whisper]
    pending_whisper_ids: list[str]
    evicted_high_relevance: list[tuple[str, float]]
    evicted_whispers: list[tuple[str, float]]
    evicted_chunk_count: int = 0
    evicted_whisper_count: int = 0
    retrieval_used_fallback: bool = False
    fanin_merged_count: int = 0
    fanin_contradictions: list[tuple[str, str]] = field(default_factory=list)
    fanin_dropped_malformed_count: int = 0
    # chunk_id -> EvidenceSource for every chunk in ``chunks`` (post-trim).
    evidence_sources: dict[str, str] = field(default_factory=dict)
    # Only with a read guard: every chunk the context rests on, in its revision,
    # those of earlier turns included.
    basis: Basis | None = None
    # Opt-in ontology enrichment (``None`` unless an enricher ran). Graph path
    # statements cite evidence chunk ids but are not stored chunks, so they
    # never enter ``chunks`` / ``stored_evidence_ids`` (no false outcome credit).
    graph: GraphContext | None = None
    # True when the first-built block exceeded ``max_tokens`` and the optional
    # conscious lists (and, if needed, trailing chunks) were trimmed. Servers
    # surface it as ``telemetry.over_budget``.
    over_budget: bool = False
    # Token size of the never-evicted part (id/role/task/slot/intent, owns,
    # must_not, skills, budget header). When it alone exceeds ``max_tokens`` the
    # block is returned over budget with no chunks or whispers.
    conscious_tokens: int = 0
    # True when a cap on recent/tried/failed (item count or length) fired.
    # owns / must_not are never truncated.
    conscious_truncated: bool = False
    # chunk_id -> content hash for chunks shown in full or as ``seen:1`` (not
    # distilled ones: the reader holds only the shortened text). A server uses
    # it as the session's delivered-state update for cross-turn delta.
    delivered_hashes: dict[str, str] = field(default_factory=dict)
    # Only if the assembly was given a ``Selection``.
    selection: SelectionTrace | None = None

    @property
    def sources(self) -> dict[str, str] | None:
        """``{chunk_id: revision}`` of what a guarded context rests on. Pass it on to ``post_turn``."""
        return None if self.basis is None else self.basis.revisions

    @property
    def ontology(self) -> dict[str, object] | None:
        """Structured ontology telemetry/bundle, or ``None`` when no enricher ran."""
        return None if self.graph is None else self.graph.metadata()

    def stored_evidence_ids(self) -> list[str]:
        """Ids of stored chunks actually present in ``context``, in context order.

        Reflects filtering, fan-in reduction and budget trimming, so it is
        exactly the evidence a model saw -- the set a turn-based outcome
        should credit. Synthetic recent-ref and cold-start chunks are excluded.
        Chunks whose text the ontology replaced with a verified fact citing
        them (graph-first substitution) are included: memory retrieval chose
        them and their content reached the turn as that fact.
        """
        return stored_evidence_ids(credited_chunks(self), self.evidence_sources)


def chunk_content_hash(chunk: SubconsciousChunk) -> str:
    return sha256(chunk.content.encode("utf-8")).hexdigest()[:16]


def delivered_hashes_for(chunks: list[SubconsciousChunk]) -> dict[str, str]:
    return {chunk.chunk_id: chunk_content_hash(chunk) for chunk in chunks if not chunk.distilled}


@dataclass(frozen=True, slots=True)
class DeltaContext:
    """What a session already holds, for an opt-in ``delta`` assembly.

    ``delivered`` maps chunk_id -> content hash in first-delivery order.
    ``skip_recent_agent`` drops recent refs of turns that agent wrote itself
    (already in its transcript).
    """

    delivered: dict[str, str]
    skip_recent_agent: str | None = None


def credited_chunks(result: object) -> list[SubconsciousChunk]:
    """Chunks shown in memory plus those substituted by graph facts."""
    chunks = list(getattr(result, "chunks", []) or [])
    graph = getattr(result, "graph", None)
    if graph is not None:
        chunks.extend(graph.substituted)
    return chunks


def stored_evidence_ids(
    chunks: list[SubconsciousChunk],
    sources: dict[str, str] | None = None,
) -> list[str]:
    """Stored-chunk ids among ``chunks``, de-duplicated in order.

    With ``sources`` the synthetic origins are excluded by origin; without
    it (results that predate origin tracking) by their synthetic id prefix.
    """
    ids: dict[str, None] = {}
    for chunk in chunks:
        chunk_id = str(chunk.chunk_id)
        if sources and chunk_id in sources:
            if sources[chunk_id] in _SYNTHETIC_EVIDENCE_SOURCES:
                continue
        elif chunk_id.startswith(("recent_", "cold_")):
            continue
        ids.setdefault(chunk_id, None)
    return list(ids)


def _without_lists(conscious: ConsciousBlock) -> ConsciousBlock:
    """The part of the agent block that is never cut."""
    return conscious.model_copy(update={"recent": [], "tried": [], "failed": []})


def _no_check() -> None:
    """Nothing to check without a guard."""


class Assembler:
    """Full V1 assembler implementing the normative 7-step sequence (§6.1).

    Steps
    -----
    0. Coherence check
    1. Hydrate conscious block
    2. Resolve recent refs
    3. Hybrid subconscious retrieval (BM25 + diversity cap)
    4. Drain whisper queue
    5. Encode pidgin
    6. Call adapter (delegated to caller via ``AssemblyResult``)
    7. Post-turn async writes (``post_turn_async``)
    """

    def __init__(
        self,
        *,
        store: BaseStore | None = None,
        encoder: PidginEncoder | None = None,
        middleware: MiddlewarePipeline | None = None,
        config: NCPConfig | None = None,
        ontology: OntologyEnricher | None = None,
        access_filter: Any | None = None,
        guard: ReadGuard | None = None,
    ) -> None:
        """``guard`` limits every read to what its principal may read now.

        It brings its own store and does not allow ``ontology``: graph
        statements are not checked against holds. ``access_filter`` narrows it
        for everything the context shows: chunks, references, whispers and
        earlier turns.
        """
        self._protected: ProtectedStore | None = None
        if guard is not None:
            if ontology is not None:
                raise ValueError("ontology enrichment is not available with a read guard")
            guard = guard.narrowed(access_filter)
            self._protected = guard.store()
            access_filter = guard.boundary().access_filter
            store = cast(BaseStore, self._protected)
        elif config is not None and config.knowledge.enabled:
            # Whoever assembles without a guard would show what is held back.
            raise ValueError("[knowledge] is enabled, so context needs a read guard (see ncp.integration)")
        if store is None:
            raise ValueError("Assembler needs a store or a guard")
        self.store = store
        # Opt-in graph enrichment hook. ``None`` (the default, and whenever the
        # ontology is disabled or resolves to off) keeps every step below
        # exactly the legacy path.
        self._ontology = ontology
        self._access_filter = access_filter
        self.encoder = encoder or PidginEncoder(show_score=config.encoder_show_score if config else False)
        self._estimate_margin = config.estimate_margin if config else 1.0
        self.coherence = CoherenceChecker(store=store)
        self.middleware = middleware or MiddlewarePipeline()
        self._chunk_cap_default = config.chunk_cap_default if config else 4
        self._chunk_cap_high = config.chunk_cap_high if config else 3
        self._chunk_cap_critical = config.chunk_cap_critical if config else 2
        self._recent_slot_budget = config.recent_slot_budget if config else 2
        self._context_token_budget = config.context_token_budget if config else None
        self._whisper_cap_default = config.whisper_cap_default if config else 3
        self._whisper_cap_high = config.whisper_cap_high if config else 2
        self._whisper_cap_critical = config.whisper_cap_critical if config else 1
        self._edge_expansion = config.edge_expansion_enabled if config else True
        self._edge_expansion_decay = config.edge_expansion_decay if config else 0.7
        self._edge_max_hops = config.edge_max_hops if config else 1
        self._edge_expansion_types = config.edge_expansion_types if config else ["caused_by"]
        self._diversity_lambda = config.diversity_lambda if config else 1.0
        self._distillation_enabled = config.distillation_enabled if config else False
        self._distillation_min_chunk_tokens = config.distillation_min_chunk_tokens if config else 120
        self._fallback_to_trust_recency_enabled = (
            config.fallback_to_trust_recency_enabled if config else True
        )
        self._reduce_fanin_enabled = config.reduce_fanin_enabled if config else False
        self._reduce_fanin_min_cluster = config.reduce_fanin_min_cluster if config else 3
        self._reduce_fanin_similarity_threshold = (
            config.reduce_fanin_similarity_threshold if config else 0.6
        )
        self._reduce_fanin_contradict_floor = config.reduce_fanin_contradict_floor if config else 0.35
        self._reduce_fanin_overfetch = config.reduce_fanin_overfetch if config else 8
        self._reduce_fanin_auto_min_writers = config.reduce_fanin_auto_min_writers if config else 3
        self._fit_swap_enabled = config.fit_swap_enabled if config else True

    def _count(self, text: str) -> int:
        """Budget-enforcement token count (margin-adjusted for chars_div4)."""

        return estimate_budget_tokens(text, margin=self._estimate_margin)

    # ------------------------------------------------------------------
    # Step 0-5: assemble
    # ------------------------------------------------------------------

    def _prepare_assembly(
        self,
        *,
        conscious: ConsciousBlock,
        budget: BudgetContext,
        query_text: str | None = None,
        ctx_window: int | None = None,
        k: int | None = None,
        diversity_limit: int | None = None,
        max_tokens: int | None = None,
        as_of: float | None = None,
        delta: DeltaContext | None = None,
        now: float | None = None,
        selection: Selection | None = None,
        trace: SelectionTrace | None = None,
    ) -> tuple[
        ConsciousBlock,
        BudgetContext,
        list[SubconsciousChunk],
        list[Whisper],
        list[tuple[str, float]],
        list[tuple[str, float]],
        int,
        int,
        bool,
        int,
        list[tuple[str, str]],
        int,
        dict[str, str],
        GraphContext | None,
    ]:
        conscious, budget = self.middleware.pre_assemble(conscious, budget)
        if self._protected is not None:
            conscious = self._protected.check_agent(conscious)
        coherence_report = self.coherence.check(conscious)
        coherence_alerts = coherence_report.alerts
        hydrated = conscious if ctx_window is None else conscious.model_copy(update={"ctx_window": ctx_window})
        hydrated = hydrated.capped()
        chunk_cap, whisper_cap = self._assembly_caps(budget=budget, k=k)
        effective_max_tokens = max_tokens if max_tokens is not None else self._context_token_budget
        required: list[SubconsciousChunk] = []
        queue_whispers: list[Whisper] | None = None
        if selection is not None and trace is not None:
            # Before anything is retrieved: a refusal counts no retrieval. A
            # drift that a whisper reports is shown in the agent block, so the
            # block is measured with it.
            queue_whispers = self._peek_whispers(hydrated, max_items=whisper_cap)
            effective_max_tokens = self._reserve_required(
                selection, trace, conscious=self._apply_drift_feedback(hydrated, queue_whispers), budget=budget,
                max_tokens=effective_max_tokens, as_of=as_of,
            )
            required = trace.required
        search_text = query_text or f"{hydrated.task} {hydrated.slot}"
        recent_chunks = self._resolve_recent_refs(
            hydrated,
            query_text=search_text,
            skip_agent=None if delta is None else delta.skip_recent_agent,
        )
        fallback_count_before = self._retrieval_fallback_count()
        subconscious = self._retrieve_chunks(
            hydrated,
            query_text=query_text,
            budget=budget,
            k=chunk_cap,
            diversity_limit=diversity_limit,
            diversity_lambda=self._diversity_lambda,
            as_of=as_of,
            without=frozenset(chunk.chunk_id for chunk in required),
        )
        # Finding 8 (docs/NCP_SILENT_DISCONNECT_AUDIT.md): when the primary
        # hybrid pass finds nothing and the trust/recency fallback fires, the
        # returned chunks have no relationship to the query -- surface that
        # so callers don't mistake "frozen" trust/recency filler for a real
        # relevance-ranked result.
        retrieval_used_fallback = self._retrieval_fallback_count() > fallback_count_before
        cold_started = not subconscious
        if not required:
            subconscious = self._cold_start_bootstrap(hydrated, subconscious)
        origins: dict[str, str] = {}
        if self._edge_expansion:
            expanded = self._expand_edges([*recent_chunks, *subconscious], limit=chunk_cap, as_of=as_of)
            origins.update((chunk.chunk_id, "graph_expansion") for chunk in expanded)
            subconscious = [*subconscious, *expanded]
        direct_source = "cold_start" if cold_started else "retrieval"
        for chunk in subconscious:
            if chunk.chunk_id not in origins:
                origins[chunk.chunk_id] = direct_source
        origins.update((chunk.chunk_id, "recent_ref") for chunk in recent_chunks)
        # Superseded-fact suppression is independent of edge expansion -- it
        # must always run against whatever the current candidate set is, or a
        # retracted fact and its correction can both survive to the final
        # context whenever edge_expansion is disabled.
        recent_chunks, subconscious = self._suppress_superseded(recent_chunks, subconscious, required)
        if required:
            required_ids = {chunk.chunk_id for chunk in required}
            origins.update((chunk_id, "required") for chunk_id in required_ids)
            subconscious = [chunk for chunk in subconscious if chunk.chunk_id not in required_ids]
        # Fan-in reduction (WI-P3): when many candidates land in the same
        # (layer, zone, pipeline_id) cluster -- the many-parallel-workers
        # case -- merge near-duplicate claims to their highest-trust version
        # and flag surviving divergent claims as contradictions, before the
        # chunk-cap/MMR/budget truncation below ever sees them. Off by
        # default; applies only to the retrieved pool, not conscious-recent
        # continuity refs.
        fanin_merged_count = 0
        fanin_contradictions: list[tuple[str, str]] = []
        fanin_dropped_malformed_count = 0
        if subconscious and self._should_reduce_fanin(subconscious):
            reduced = reduce_candidates(
                subconscious,
                similarity_threshold=self._reduce_fanin_similarity_threshold,
                contradict_floor=self._reduce_fanin_contradict_floor,
                min_cluster=self._reduce_fanin_min_cluster,
            )
            original_order = {chunk.chunk_id: index for index, chunk in enumerate(subconscious)}
            subconscious = sorted(reduced.kept, key=lambda chunk: original_order[chunk.chunk_id])
            fanin_merged_count = len(reduced.merged_away)
            fanin_contradictions = reduced.contradictions
            fanin_dropped_malformed_count = len(reduced.dropped_malformed)
        deduped_chunks = self._dedupe_chunks([*recent_chunks, *subconscious])
        if self._diversity_lambda < 1.0:
            # MMR ranks recent refs and retrieved chunks together, so apply the
            # recent-slot budget first or recent refs can crowd out retrieval.
            recent_kept = sorted(recent_chunks, key=lambda chunk: -float(chunk.relevance))[
                : self._recent_budget(chunk_cap=chunk_cap, budget=budget)
            ]
            combined_chunks = self._mmr_select_chunks(
                self._dedupe_chunks([*recent_kept, *subconscious]),
                query_text=search_text,
                diversity_lambda=self._diversity_lambda,
                chunk_cap=chunk_cap,
            )
        else:
            combined_chunks = self._split_recent_and_retrieved_chunks(
                recent_chunks=recent_chunks,
                retrieved_chunks=subconscious,
                chunk_cap=chunk_cap,
                budget=budget,
            )
        self.encoder.seen_ids = frozenset()
        if delta is not None and delta.delivered:
            # Ranking already chose the set; keep what the session holds in its
            # earlier relative order (first) and append the newly selected.
            position = {chunk_id: index for index, chunk_id in enumerate(delta.delivered)}
            held = sorted(
                (chunk for chunk in combined_chunks if chunk.chunk_id in position),
                key=lambda chunk: position[chunk.chunk_id],
            )
            combined_chunks = [*held, *(chunk for chunk in combined_chunks if chunk.chunk_id not in position)]
            self.encoder.seen_ids = frozenset(
                chunk.chunk_id for chunk in held if delta.delivered[chunk.chunk_id] == chunk_content_hash(chunk)
            )
        combined_ids = {chunk.chunk_id for chunk in combined_chunks}
        evicted_high_relevance = [
            (chunk.chunk_id, float(chunk.relevance))
            for chunk in deduped_chunks
            if chunk.chunk_id not in combined_ids and float(chunk.relevance) >= 0.5
        ]
        alert_cap = self._alert_cap(budget=budget)
        if queue_whispers is None:
            queue_whispers = self._peek_whispers(hydrated, max_items=whisper_cap)
        hydrated = self._apply_drift_feedback(hydrated, queue_whispers)
        external_alerts = coherence_alerts[:alert_cap]
        all_whispers: list[Whisper] = [*external_alerts, *queue_whispers]
        evicted_whispers = [
            (whisper.whisper_id, float(whisper.confidence))
            for whisper in [*coherence_alerts[alert_cap:], *queue_whispers[whisper_cap:]]
            if float(whisper.confidence) >= 0.6
        ]
        combined_whispers = all_whispers
        if trace is not None:
            from ncp.consistency.sources import revision_token

            trace.revisions = {chunk.chunk_id: revision_token(chunk) for chunk in [*required, *combined_chunks]}
        graph: GraphContext | None = None
        memory_max_tokens = effective_max_tokens
        if self._ontology is not None:
            graph = self._enrich_with_graph(
                conscious=hydrated,
                budget=budget,
                query_text=query_text,
                chunks=combined_chunks,
                max_tokens=effective_max_tokens,
                as_of=as_of,
            )
            if graph.text is not None and self._ontology.config.substitute_evidence:
                # Graph-first substitution: a memory chunk whose fact is shown
                # (cited in a statement's ``ev:``) loses its text here; its id
                # stays cited and fetchable. Nothing refills the freed budget
                # beyond the already-capped candidate set (normal trim rules).
                cited = graph.cited_chunk_ids
                substituted = [chunk for chunk in combined_chunks if chunk.chunk_id in cited]
                if substituted:
                    order = [chunk.chunk_id for chunk in combined_chunks]
                    combined_chunks = [
                        chunk for chunk in combined_chunks if chunk.chunk_id not in cited
                    ]
                    graph = graph.with_substituted(substituted, memory_order=order)
            if effective_max_tokens is not None and graph.text is not None:
                # The graph slice comes out of the caller's budget (no hidden
                # inflation); +2 covers the block separator's rounding.
                memory_max_tokens = effective_max_tokens - graph.tokens - 2
        if effective_max_tokens is not None:
            assert memory_max_tokens is not None
            pre_budget_chunks = combined_chunks
            pre_budget_whispers = combined_whispers
            combined_chunks, combined_whispers = self._fit_token_budget(
                conscious=hydrated,
                budget=budget,
                chunks=combined_chunks,
                whispers=combined_whispers,
                max_tokens=max(1, memory_max_tokens),
                query_text=search_text,
                now=now,
                required=required,
            )
            kept_chunk_ids = {chunk.chunk_id for chunk in combined_chunks}
            evicted_ids = {chunk_id for chunk_id, _ in evicted_high_relevance}
            evicted_high_relevance.extend(
                (chunk.chunk_id, float(chunk.relevance))
                for chunk in pre_budget_chunks
                if chunk.chunk_id not in kept_chunk_ids
                and chunk.chunk_id not in evicted_ids
                and float(chunk.relevance) >= 0.5
            )
            kept_whisper_ids = {whisper.whisper_id for whisper in combined_whispers}
            evicted_whisper_ids = {whisper_id for whisper_id, _ in evicted_whispers}
            evicted_whispers.extend(
                (whisper.whisper_id, float(whisper.confidence))
                for whisper in pre_budget_whispers
                if whisper.whisper_id not in kept_whisper_ids
                and whisper.whisper_id not in evicted_whisper_ids
                and float(whisper.confidence) >= 0.6
            )
        # Finding 2: unconditional eviction totals, independent of the
        # relevance/confidence gate above -- captures cap- and budget-fit
        # evictions even when nothing cleared the >=0.5/>=0.6 threshold.
        substituted_count = 0 if graph is None else len(graph.substituted)
        evicted_chunk_count = len(deduped_chunks) - len(combined_chunks) - substituted_count
        evicted_whisper_count = len(all_whispers) - len(combined_whispers)
        combined_chunks = [*required, *combined_chunks]
        final_combined_ids = {chunk.chunk_id for chunk in combined_chunks}
        surfaced_contradictions = [
            (a, b) for a, b in fanin_contradictions if a in final_combined_ids and b in final_combined_ids
        ]
        return (
            hydrated,
            budget,
            combined_chunks,
            combined_whispers,
            evicted_high_relevance,
            evicted_whispers,
            evicted_chunk_count,
            evicted_whisper_count,
            retrieval_used_fallback,
            fanin_merged_count,
            surfaced_contradictions,
            fanin_dropped_malformed_count,
            {
                chunk.chunk_id: origins.get(chunk.chunk_id, "retrieval")
                for chunk in [*combined_chunks, *(() if graph is None else graph.substituted)]
            },
            graph,
        )

    def _reserve_required(
        self,
        selection: Selection,
        trace: SelectionTrace,
        *,
        conscious: ConsciousBlock,
        budget: BudgetContext,
        max_tokens: int | None,
        as_of: float | None,
    ) -> int:
        """Load the required chunks, set their tokens aside and return the budget of the whole context."""
        if max_tokens is None:
            raise ValueError("a selection needs a token budget")
        wanted = list(dict.fromkeys(selection.required_ids))
        found = {} if not wanted else {
            chunk.chunk_id: chunk for chunk in self.store.get_chunks_by_ids(wanted, as_of=as_of)
            # The same chunks that a query in this pipeline could return.
            if (chunk.pipeline_id == conscious.pipeline_id or chunk.scope == "global")
            and (self._access_filter is None or self._access_filter.allows_chunk(chunk))
        }
        missing = [chunk_id for chunk_id in wanted if chunk_id not in found]
        if missing:
            raise RequiredUnavailable(missing)
        self.encoder.seen_ids = frozenset()
        trace.required = [found[chunk_id] for chunk_id in wanted]
        trace.fixed_tokens = self._count(self._encode_required(_without_lists(conscious), budget, []))
        trace.budget_tokens = max_tokens
        needed = self._count(self._encode_required(_without_lists(conscious), budget, trace.required))
        if needed > max_tokens:
            raise InsufficientBudget(needed, max_tokens)
        if selection.optional_budget is not None:
            # The agent's lists come first here, so that they are not what a smaller budget cuts.
            taken = min(max_tokens, self._count(self._encode_required(conscious, budget, trace.required)))
            allowance = max_tokens - taken
            trace.budget_tokens = taken + min(allowance, max(0, selection.optional_budget(allowance)))
        return trace.budget_tokens

    def _require_fit(self, context: str, max_tokens: int | None) -> None:
        """The last word, also about what a middleware added: a traced context is within its limit or refused."""
        tokens = self._count(context)
        if max_tokens is not None and tokens > max_tokens:
            raise InsufficientBudget(tokens, max_tokens)

    def _encode_required(
        self, conscious: ConsciousBlock, budget: BudgetContext, required: Sequence[SubconsciousChunk]
    ) -> str:
        return self.encoder.assemble_from_parts(
            conscious_text=self.encoder._encode_conscious(conscious),
            chunk_entries=[self.encoder._encode_chunk_entry(chunk) for chunk in required],
            whispers_text=None,
            budget_text=self.encoder._encode_budget(budget),
        )

    def _selected_items(
        self,
        trace: SelectionTrace,
        chunks: Sequence[SubconsciousChunk],
        *,
        reasons: Mapping[str, str],
        used_fallback: bool,
        graph: GraphContext | None,
    ) -> list[SelectedItem]:
        def reason(chunk: SubconsciousChunk) -> str:
            found = reasons.get(chunk.chunk_id, "retrieval")
            # Nothing matched the query, so trust and age chose this one.
            return "trust_recency_fallback" if found == "retrieval" and used_fallback else found

        items = [
            SelectedItem(
                chunk_id=chunk.chunk_id,
                revision=trace.revisions[chunk.chunk_id],
                required=chunk.chunk_id in trace.required_ids,
                reason=reason(chunk),
                estimated_tokens=self._count(self.encoder._encode_chunk_entry(chunk)),
                seen=chunk.chunk_id in self.encoder.seen_ids,
                shortened=chunk.distilled,
            )
            for chunk in chunks
        ]
        # Shown as a graph statement, whose tokens are not theirs.
        items.extend(
            SelectedItem(chunk.chunk_id, trace.revisions[chunk.chunk_id], False, "graph_fact", 0)
            for chunk in (() if graph is None else graph.substituted)
        )
        return items

    def _enrich_with_graph(
        self,
        *,
        conscious: ConsciousBlock,
        budget: BudgetContext,
        query_text: str | None,
        chunks: list[SubconsciousChunk],
        max_tokens: int | None,
        as_of: float | None = None,
    ) -> GraphContext:
        """Run the ontology enricher with what the budget leaves after the
        conscious block and budget header (which are never evicted). A
        point-in-time request (``as_of``) gets no graph data at all."""
        assert self._ontology is not None
        token_limit: int | None = None
        if max_tokens is not None:
            fixed = self._count(
                self.encoder.assemble_from_parts(
                    conscious_text=self.encoder._encode_conscious(conscious),
                    chunk_entries=[],
                    whispers_text=None,
                    budget_text=self.encoder._encode_budget(budget),
                )
            )
            token_limit = max(0, max_tokens - fixed - 2)
        return self._ontology.enrich(
            conscious=conscious, query_text=query_text, chunks=chunks, token_limit=token_limit,
            as_of=as_of,
        )

    def _encode_with_graph(
        self,
        *,
        conscious: ConsciousBlock,
        chunks: list[SubconsciousChunk],
        whispers: list[Whisper],
        budget: BudgetContext,
        contradiction_notes: list[tuple[str, str]] | None,
        graph: GraphContext | None,
        max_tokens: int | None,
        unfitted: frozenset[str] = frozenset(),
        now: float | None = None,
        required: frozenset[str] = frozenset(),
    ) -> tuple[str, GraphContext | None, list[SubconsciousChunk]]:
        """Encode, then shed graph statements (lowest rank first) until the
        whole context fits ``max_tokens``. Memory, whispers, the conscious
        block and the budget header are never evicted for graph data.

        ``chunks`` is the full memory selection, substituted chunks included.
        With ``substitute_evidence`` a chunk cited by the current block is
        shown only as that fact; when shedding removes its last citing
        statement its text comes back. Returns the context, the final graph
        (``substituted`` = chunks it still replaces) and the chunks shown.
        ``unfitted`` names substituted chunks that never went through the
        memory budget fit; if the whole block is shed and they still do not
        fit, they are left out rather than overflow the budget. ``required``
        chunks always keep their text.
        """
        substitute = self._ontology is not None and self._ontology.config.substitute_evidence
        while True:
            cited = graph.cited_chunk_ids - required if graph is not None and substitute else frozenset()
            shown = [chunk for chunk in chunks if chunk.chunk_id not in cited]
            context = self.encoder.assemble(
                conscious=conscious,
                chunks=shown,
                whispers=whispers,
                budget=budget,
                now=now,
                contradiction_notes=contradiction_notes,
                graph_text=None if graph is None else graph.text,
            )
            if (
                graph is not None and graph.text is None and unfitted and max_tokens is not None
                and self._count(context) > max_tokens
            ):
                chunks = [chunk for chunk in chunks if chunk.chunk_id not in unfitted]
                unfitted = frozenset()
                continue
            if (
                graph is None
                or graph.text is None
                or max_tokens is None
                or self._count(context) <= max_tokens
            ):
                if graph is not None:
                    graph = graph.with_substituted(
                        [chunk for chunk in chunks if chunk.chunk_id in cited],
                        memory_order=[chunk.chunk_id for chunk in chunks],
                    )
                return context, graph, shown
            graph = graph.shrink()

    def assemble(
        self,
        *,
        conscious: ConsciousBlock,
        budget: BudgetContext,
        query_text: str | None = None,
        ctx_window: int | None = None,
        k: int | None = None,
        diversity_limit: int | None = None,
        max_tokens: int | None = None,
        as_of: float | None = None,
        delta: DeltaContext | None = None,
        selection: Selection | None = None,
    ) -> AssemblyResult:
        """Assemble the context. With a guard it is checked again before it is returned.

        A context that rests on something withdrawn meanwhile is thrown away
        and assembled once more; if that happens twice, ``ReadInterrupted``
        is raised.

        With a ``selection`` the result tells what was selected
        (``AssemblyResult.selection``). ``RequiredUnavailable`` or
        ``InsufficientBudget`` is raised instead of a context that lacks
        something required.
        """
        def once() -> AssemblyResult:
            return self._assemble(
                conscious=conscious, budget=budget, query_text=query_text, ctx_window=ctx_window, k=k,
                diversity_limit=diversity_limit, max_tokens=max_tokens, as_of=as_of, delta=delta, selection=selection,
            )

        if self._protected is None:
            return once()
        for _ in range(2):
            self._protected.start_context()
            result = once()
            result.basis = self._protected.basis_of(result, as_of)
            if result.basis is not None:
                named = self._protected.readable_ids(chunk_id for chunk_id, _ in result.evicted_high_relevance)
                result.evicted_high_relevance = [e for e in result.evicted_high_relevance if e[0] in named]
                return result
        from ncp.integration.reads import ReadInterrupted

        raise ReadInterrupted()

    def _assemble(
        self,
        *,
        conscious: ConsciousBlock,
        budget: BudgetContext,
        query_text: str | None,
        ctx_window: int | None,
        k: int | None,
        diversity_limit: int | None,
        max_tokens: int | None,
        as_of: float | None,
        delta: DeltaContext | None,
        selection: Selection | None,
    ) -> AssemblyResult:
        encode_now = time.time()
        trace = None if selection is None else SelectionTrace()
        (
            hydrated,
            budget,
            combined_chunks,
            combined_whispers,
            evicted_high_relevance,
            evicted_whispers,
            evicted_chunk_count,
            evicted_whisper_count,
            retrieval_used_fallback,
            fanin_merged_count,
            fanin_contradictions,
            fanin_dropped_malformed_count,
            evidence_sources,
            graph,
        ) = self._prepare_assembly(
            conscious=conscious,
            budget=budget,
            query_text=query_text,
            ctx_window=ctx_window,
            k=k,
            diversity_limit=diversity_limit,
            max_tokens=max_tokens,
            as_of=as_of,
            delta=delta,
            now=encode_now,
            selection=selection,
            trace=trace,
        )
        effective_max = max_tokens if max_tokens is not None else self._context_token_budget
        required_ids: frozenset[str] = frozenset()
        if trace is not None:
            effective_max, required_ids = trace.budget_tokens, trace.required_ids
        pool = combined_chunks if graph is None else graph.memory_pool(combined_chunks)
        unfitted = frozenset() if graph is None else frozenset(graph.substituted_ids)

        def encode(
            conscious_block: ConsciousBlock,
            chunks: list[SubconsciousChunk],
            whispers: list[Whisper],
            current_graph: GraphContext | None,
        ) -> tuple[str, GraphContext | None, list[SubconsciousChunk]]:
            notes = fanin_contradictions
            if trace is not None:
                # Notes about chunks that are gone would take the room of required ones.
                shown_ids = {chunk.chunk_id for chunk in chunks}
                notes = [(a, b) for a, b in notes if a in shown_ids and b in shown_ids]
            if current_graph is None:
                text = self.encoder.assemble(
                    conscious=conscious_block,
                    chunks=chunks,
                    whispers=whispers,
                    budget=budget,
                    now=encode_now,
                    contradiction_notes=notes or None,
                )
                return text, None, chunks
            return self._encode_with_graph(
                conscious=conscious_block,
                chunks=chunks,
                whispers=whispers,
                budget=budget,
                contradiction_notes=notes or None,
                graph=current_graph,
                max_tokens=effective_max,
                unfitted=unfitted,
                now=encode_now,
                required=required_ids,
            )

        context, graph, combined_chunks = encode(hydrated, pool, combined_whispers, graph)
        over_budget = False
        conscious_truncated = conscious.capped_report()[1]
        conscious_tokens = self._count(self.encoder.assemble(conscious=hydrated, chunks=[], whispers=[], budget=budget))
        if effective_max is not None and self._count(context) > effective_max:
            # Final guard: the fit above is incremental and can miss (fixed
            # conscious growth, estimator error). Shed the optional conscious
            # lists first, then graph (if still present), then trailing chunks
            # and whispers.
            over_budget = True
            for name in ("recent", "tried", "failed"):
                if not getattr(hydrated, name):
                    continue
                hydrated = hydrated.model_copy(update={name: []})
                context, graph, combined_chunks = encode(hydrated, pool, combined_whispers, graph)
                if self._count(context) <= effective_max:
                    break
            conscious_tokens = self._count(
                self.encoder.assemble(conscious=hydrated, chunks=[], whispers=[], budget=budget)
            )
            if conscious_tokens > effective_max:
                # The never-evicted part alone exceeds the budget: ship it
                # (over budget, flagged) with no chunks, whispers or graph.
                combined_chunks, combined_whispers, graph = [], [], None
                context, _, _ = encode(hydrated, [], [], None)
            else:
                if graph is not None and self._count(context) > effective_max:
                    graph = None
                    context, _, _ = encode(hydrated, combined_chunks, combined_whispers, None)
                while self._count(context) > effective_max and (
                    len(combined_chunks) > len(required_ids) or combined_whispers
                ):
                    if len(combined_chunks) > len(required_ids):
                        combined_chunks = combined_chunks[:-1]
                    else:
                        combined_whispers = combined_whispers[:-1]
                    context, _, _ = encode(hydrated, combined_chunks, combined_whispers, None)
        if trace is not None:
            trace.items = self._selected_items(
                trace, combined_chunks, reasons=evidence_sources, used_fallback=retrieval_used_fallback, graph=graph
            )
        context = self.middleware.post_assemble(context)
        if trace is not None:
            self._require_fit(context, max_tokens if max_tokens is not None else self._context_token_budget)
        return AssemblyResult(
            context=context,
            conscious=hydrated,
            chunks=combined_chunks,
            whispers=combined_whispers,
            pending_whisper_ids=[
                whisper.whisper_id
                for whisper in combined_whispers
                if whisper.whisper_type not in {"alert", "world_check", "sensor"}
            ],
            evicted_high_relevance=evicted_high_relevance,
            evicted_whispers=evicted_whispers,
            evicted_chunk_count=evicted_chunk_count,
            evicted_whisper_count=evicted_whisper_count,
            retrieval_used_fallback=retrieval_used_fallback,
            fanin_merged_count=fanin_merged_count,
            fanin_contradictions=fanin_contradictions,
            fanin_dropped_malformed_count=fanin_dropped_malformed_count,
            evidence_sources=evidence_sources,
            graph=graph,
            over_budget=over_budget,
            conscious_tokens=conscious_tokens,
            conscious_truncated=conscious_truncated,
            delivered_hashes=delivered_hashes_for(combined_chunks),
            selection=trace,
        )

    def assemble_incremental(
        self,
        *,
        conscious: ConsciousBlock,
        budget: BudgetContext,
        query_text: str | None = None,
        ctx_window: int | None = None,
        max_tokens: int | None = None,
        k: int | None = None,
        diversity_limit: int | None = None,
        as_of: float | None = None,
        delta: DeltaContext | None = None,
    ) -> Iterator[tuple[str, str]]:
        """Yield (label, section_text) in priority order, enforcing max_tokens.

        Labels in order: ``conscious``, ``subconscious`` (one per chunk),
        ``whispers``, ``budget_header``. Conscious and budget sections are always emitted.
        Subconscious chunks stop yielding once max_tokens would be exceeded.
        Token count is estimated via ``ncp.tokens.estimate_tokens``.

        Note: ``middleware.post_assemble`` is NOT called on yielded sections.
        Callers that use post_assemble middleware should apply it to the
        concatenated result: ``mw.post_assemble("\\n\\n".join(t for _, t in sections))``.

        With a guard, holds and access are checked before each section, and
        ``ReadInterrupted`` ends the iteration if something shown in it was
        withdrawn or changed. A section that was already yielded cannot be taken back.
        """
        encode_now = time.time()
        if self._protected is not None:
            self._protected.start_context()
        prepared = self._prepare_assembly(
            conscious=conscious,
            budget=budget,
            query_text=query_text,
            ctx_window=ctx_window,
            k=k,
            diversity_limit=diversity_limit,
            max_tokens=max_tokens,
            as_of=as_of,
            delta=delta,
            now=encode_now,
        )
        hydrated, budget, combined_chunks, combined_whispers = prepared[:4]
        graph = prepared[-1]
        check: Callable[[], None] = _no_check
        if self._protected is not None:
            from ncp.integration.reads import Emission, ShownParts

            shown = ShownParts(combined_chunks, combined_whispers, prepared[-2])
            check = Emission(self._protected, shown, as_of=as_of).check

        conscious_text = self.encoder._encode_conscious(hydrated)
        yield "conscious", conscious_text

        if combined_chunks:
            check()
            yield "subconscious", self.encoder._encode_subconscious(combined_chunks)

        if graph is not None and graph.text is not None:
            yield "ontology", graph.text

        if combined_whispers:
            check()
            yield "whispers", self.encoder._encode_whispers(combined_whispers, now=encode_now)

        budget_text = self.encoder._encode_budget(budget)
        yield "budget_header", budget_text

    def sections_from_result(
        self,
        *,
        result: AssemblyResult,
        budget: BudgetContext,
    ) -> list[tuple[str, str]]:
        """Derive labeled sections from an existing ``AssemblyResult``.

        Mirrors ``assemble_incremental``'s label order (``conscious``,
        ``subconscious``, ``whispers``, ``budget_header``), reusing the
        encoder against already-assembled data with no store access.
        """
        sections: list[tuple[str, str]] = [("conscious", self.encoder._encode_conscious(result.conscious))]

        if result.chunks:
            subconscious = self.encoder._encode_subconscious(result.chunks)
            if result.fanin_contradictions:
                subconscious += "\n" + "\n".join(
                    f"note:contradicts {a}<->{b}" for a, b in result.fanin_contradictions
                )
            sections.append(("subconscious", subconscious))

        if result.graph is not None and result.graph.text is not None:
            sections.append(("ontology", result.graph.text))

        if result.whispers:
            sections.append(("whispers", self.encoder._encode_whispers(result.whispers, now=None)))

        sections.append(("budget_header", self.encoder._encode_budget(budget)))
        return sections

    def refit(
        self,
        result: AssemblyResult,
        *,
        budget: BudgetContext,
        max_tokens: int,
        query_text: str,
    ) -> AssemblyResult:
        """Re-fit an existing result under a smaller ceiling, without store access.

        Re-running ``assemble`` would retrieve again and bump retrieval counts
        (calibration feedback) a second time; this only drops or distils the
        chunks and whispers already chosen, then re-encodes. What was required
        stays, or ``InsufficientBudget`` is raised.
        """
        encode_now = time.time()
        graph = result.graph
        conscious, trace = result.conscious, result.selection
        required: list[SubconsciousChunk] = []
        if trace is not None:
            required = trace.required
            if self._count(self._encode_required(conscious, budget, required)) > max_tokens:
                conscious = _without_lists(conscious)
                needed = self._count(self._encode_required(conscious, budget, required))
                if needed > max_tokens:
                    raise InsufficientBudget(needed, max_tokens)
            trace = replace(trace, budget_tokens=max_tokens)
        required_ids = frozenset(chunk.chunk_id for chunk in required)
        # Graph data is shed first: memory (substituted chunks included, as
        # text) and whispers are fitted to the whole ceiling (no graph
        # reservation here) and ``_encode_with_graph`` then drops graph
        # statements until the result fits, re-substituting cited chunks.
        pool = result.chunks if graph is None else graph.memory_pool(result.chunks)
        chunks, whispers = self._fit_token_budget(
            conscious=conscious,
            budget=budget,
            chunks=[chunk for chunk in pool if chunk.chunk_id not in required_ids],
            whispers=result.whispers,
            max_tokens=max(1, max_tokens),
            query_text=query_text,
            now=encode_now,
            required=required,
        )
        chunks = [*required, *chunks]
        kept_ids = {chunk.chunk_id for chunk in chunks}
        contradictions = [(a, b) for a, b in result.fanin_contradictions if a in kept_ids and b in kept_ids]
        context: str
        if graph is None:
            context = self.encoder.assemble(
                conscious=conscious,
                chunks=chunks,
                whispers=whispers,
                budget=budget,
                now=encode_now,
                contradiction_notes=contradictions or None,
            )
        else:
            context, graph, chunks = self._encode_with_graph(
                conscious=conscious,
                chunks=chunks,
                whispers=whispers,
                budget=budget,
                contradiction_notes=contradictions or None,
                graph=graph,
                max_tokens=max(1, max_tokens),
                now=encode_now,
                required=required_ids,
            )
        kept_whisper_ids = {w.whisper_id for w in whispers}
        if trace is not None:
            trace.items = self._selected_items(
                trace, chunks, reasons=result.evidence_sources, used_fallback=result.retrieval_used_fallback, graph=graph
            )
        context = self.middleware.post_assemble(context)
        if trace is not None:
            self._require_fit(context, max_tokens)
        return AssemblyResult(
            context=context,
            conscious=conscious,
            chunks=chunks,
            whispers=whispers,
            pending_whisper_ids=[w for w in result.pending_whisper_ids if w in kept_whisper_ids],
            evicted_high_relevance=result.evicted_high_relevance,
            evicted_whispers=result.evicted_whispers,
            evicted_chunk_count=result.evicted_chunk_count + len(pool) - len(kept_ids),
            evicted_whisper_count=result.evicted_whisper_count + len(result.whispers) - len(whispers),
            retrieval_used_fallback=result.retrieval_used_fallback,
            fanin_merged_count=result.fanin_merged_count,
            fanin_contradictions=contradictions,
            fanin_dropped_malformed_count=result.fanin_dropped_malformed_count,
            evidence_sources={cid: src for cid, src in result.evidence_sources.items() if cid in kept_ids},
            graph=graph,
            over_budget=result.over_budget,
            conscious_tokens=result.conscious_tokens,
            conscious_truncated=result.conscious_truncated,
            delivered_hashes=delivered_hashes_for(chunks),
            basis=result.basis,
            selection=trace,
        )

    def apply_post_middleware(self, text: str) -> str:
        return self.middleware.post_assemble(text)

    # ------------------------------------------------------------------
    # Step 7: post-turn
    # ------------------------------------------------------------------

    def post_turn(
        self,
        *,
        conscious: ConsciousBlock,
        response: NCPResponse,
        result_summary: str,
        result_full: str,
        memory_chunks: list[SubconsciousChunk] | None = None,
        ack_whisper_ids: list[str] | None = None,
        retrieved_chunk_ids: list[str] | None = None,
        sources: Mapping[str, str] | None = None,
    ) -> TurnRecord:
        """Record a finished turn.

        With a read guard, ``sources`` is ``AssemblyResult.sources`` of the
        context the turn was given. Without it the turn is stored, but no
        guarded read shows it, because what it rests on is not known.
        """
        record = TurnRecord(
            turn_id=response.turn_id,
            agent_id=conscious.agent_id,
            pipeline_id=conscious.pipeline_id,
            task=conscious.task,
            slot=conscious.slot,
            result=result_summary,
            result_full=result_full,
        )
        self.store.log_turn_record(record)

        updated_recent = [f"r:sub/{record.turn_id}", *conscious.recent][:5]
        updated_conscious = conscious.model_copy(update={"recent": updated_recent})
        snapshot_hash = sha256(updated_conscious.model_dump_json().encode("utf-8")).hexdigest()
        self.store.log_conscious(updated_conscious, snapshot_hash=snapshot_hash)
        self.store.log_cost(agent_id=conscious.agent_id, response=response)
        if ack_whisper_ids:
            self.store.acknowledge_whispers(ack_whisper_ids, agent_id=conscious.agent_id)

        suppressed_chunk_ids: list[str] = []
        written_chunk_ids: list[str] = []
        for chunk in memory_chunks or []:
            chunk = self.middleware.pre_write(chunk)
            # WI-007(a): surface dedup-suppressed writes to the caller instead
            # of silently dropping them.
            if self._write_with_retry(chunk):
                written_chunk_ids.append(chunk.chunk_id)
            else:
                suppressed_chunk_ids.append(chunk.chunk_id)
        record.suppressed_chunk_ids = suppressed_chunk_ids

        # Persist turn-to-chunk associations so a turn-based outcome resolves
        # to what this turn wrote + retrieved. Dedup-suppressed writes are not
        # linked: the store does not report which existing chunk absorbed them.
        # Duck-typed stores that predate the method simply skip linking.
        link = getattr(self.store, "link_turn_chunks", None)
        if link is not None:
            if written_chunk_ids:
                link(record.turn_id, written_chunk_ids, relation="wrote")
            if retrieved_chunk_ids:
                link(record.turn_id, retrieved_chunk_ids, relation="retrieved")
        if self._protected is not None and sources is not None:
            self._protected.record_sources(
                record.turn_id, sources, retrieved=retrieved_chunk_ids or (), wrote=written_chunk_ids)

        return record

    async def post_turn_async(
        self,
        *,
        conscious: ConsciousBlock,
        response: NCPResponse,
        result_summary: str,
        result_full: str,
        memory_chunks: list[SubconsciousChunk] | None = None,
        ack_whisper_ids: list[str] | None = None,
        retrieved_chunk_ids: list[str] | None = None,
    ) -> TurnRecord:
        record = TurnRecord(
            turn_id=response.turn_id,
            agent_id=conscious.agent_id,
            pipeline_id=conscious.pipeline_id,
            task=conscious.task,
            slot=conscious.slot,
            result=result_summary,
            result_full=result_full,
        )
        updated_recent = [f"r:sub/{record.turn_id}", *conscious.recent][:5]
        updated_conscious = conscious.model_copy(update={"recent": updated_recent})
        snapshot_hash = sha256(updated_conscious.model_dump_json().encode("utf-8")).hexdigest()

        # WI-007(a): start_soon cannot consume return values, so track
        # dedup-suppressed writes via a shared list populated by a closure.
        suppressed_chunk_ids: list[str] = []

        written_ids: set[str] = set()
        write_order: list[str] = []

        async def _write_and_track(chunk: SubconsciousChunk) -> None:
            if await self._alog_write_with_retry(chunk):
                written_ids.add(chunk.chunk_id)
            else:
                suppressed_chunk_ids.append(chunk.chunk_id)

        async with anyio.create_task_group() as tg:
            tg.start_soon(self._alog_turn_record, record)
            tg.start_soon(self._alog_conscious, updated_conscious, snapshot_hash)
            tg.start_soon(self._alog_cost, conscious.agent_id, response)
            if ack_whisper_ids:
                tg.start_soon(self._aacknowledge_whispers, ack_whisper_ids, conscious.agent_id)
            for chunk in memory_chunks or []:
                chunk = self.middleware.pre_write(chunk)
                write_order.append(chunk.chunk_id)
                tg.start_soon(_write_and_track, chunk)

        record.suppressed_chunk_ids = suppressed_chunk_ids

        # Turn-to-chunk associations (see post_turn). Linked in submission
        # order so resolution order is deterministic despite concurrent writes.
        wrote = [cid for cid in dict.fromkeys(write_order) if cid in written_ids]
        alink = getattr(self.store, "async_link_turn_chunks", None)
        if alink is not None:
            if wrote:
                await alink(record.turn_id, wrote, relation="wrote")
            if retrieved_chunk_ids:
                await alink(record.turn_id, retrieved_chunk_ids, relation="retrieved")
        return record

    # ------------------------------------------------------------------
    # Step 2: resolve recent refs
    # ------------------------------------------------------------------

    def _resolve_recent_refs(
        self,
        conscious: ConsciousBlock,
        *,
        query_text: str | None = None,
        skip_agent: str | None = None,
    ) -> list[SubconsciousChunk]:
        records: list[TurnRecord] = []
        for ref in conscious.recent:
            record = self.store.resolve_recent_ref(ref)
            if record is None:
                continue
            if skip_agent is not None and record.agent_id == skip_agent:
                continue
            if self._access_filter is not None and not self._access_filter.allows_pipeline(record.pipeline_id):
                continue
            records.append(record)
        if not records:
            return []

        policy = getattr(self.store, "retrieval_policy", DEFAULT_RETRIEVAL_POLICY)
        lexical_candidates = build_lexical_candidates(query_text or "", [record.result for record in records])
        query_terms = normalize_query_terms(query_text or "")
        now = time.time()
        chunks: list[SubconsciousChunk] = []
        for record, lexical_candidate in zip(records, lexical_candidates, strict=True):
            age_seconds = max(0.0, now - record.created_at)
            lexical_signal = lexical_candidate.lexical_signal
            if lexical_signal is not None and lexical_signal <= 0.0 and query_terms:
                matched_terms = query_terms.intersection(set(lexical_candidate.doc_tokens))
                lexical_signal = len(matched_terms) / len(query_terms)
            relevance = policy.score(
                bm25_normalized=0.0 if lexical_signal is None else lexical_signal,
                age_seconds=age_seconds,
                base_trust=0.7,
                generation=0,
            )
            candidate = SubconsciousChunk(
                chunk_id=f"recent_{record.turn_id}",
                layer="episodic",
                content=record.result,
                src="subcon_retrieved",
                pipeline_id=record.pipeline_id,
                written_by=record.agent_id,
                relevance=max(0.0, min(1.0, relevance)),
                age_seconds=age_seconds,
            )
            if self._access_filter is not None and not self._access_filter.allows_chunk(candidate):
                continue
            chunks.append(candidate)
        return chunks

    # ------------------------------------------------------------------
    # Step 3: hybrid subconscious retrieval
    # ------------------------------------------------------------------

    def _retrieve_chunks(
        self,
        conscious: ConsciousBlock,
        *,
        query_text: str | None,
        budget: BudgetContext | None = None,
        k: int | None = None,
        diversity_limit: int | None = None,
        diversity_lambda: float | None = None,
        as_of: float | None = None,
        without: frozenset[str] = frozenset(),
    ) -> list[SubconsciousChunk]:
        """The ranked candidates. Those in ``without`` are left out, and the next ones take their place."""
        if k is None:
            k = 2 if (budget is not None and budget.pressure == "critical") else 4
        store_k = k
        if diversity_lambda is not None and diversity_lambda < 1.0:
            store_k = max(store_k, k * 3)
        if self._reduce_fanin_enabled:
            store_k = max(store_k, k * self._reduce_fanin_overfetch)
        search_text = query_text or f"{conscious.task} {conscious.slot}"
        extra: dict = {}
        if diversity_limit is not None:
            extra["diversity_limit"] = diversity_limit
        if as_of is not None:
            extra["as_of"] = as_of
        if self._access_filter is not None:
            extra["access_filter"] = self._access_filter
        if without:
            extra["diversity_limit"] = (_DIVERSITY_LIMIT if diversity_limit is None else diversity_limit) + len(without)
        results = self.store.query(
            search_text,
            k=store_k + len(without),
            pipeline_id=conscious.pipeline_id,
            zone="working",
            fallback_to_trust_recency=self._fallback_to_trust_recency_enabled,
            **extra,
        )
        if self._access_filter is not None:
            results = [c for c in results if self._access_filter.allows_chunk(c)]
        if without:
            results = apply_diversity_limit(
                [chunk for chunk in results if chunk.chunk_id not in without], k=store_k,
                diversity_limit=_DIVERSITY_LIMIT if diversity_limit is None else diversity_limit,
                author_getter=lambda chunk: str(chunk.written_by),
            )
        return results

    def _should_reduce_fanin(self, candidates: list[SubconsciousChunk]) -> bool:
        if self._reduce_fanin_enabled:
            return True
        threshold = self._reduce_fanin_auto_min_writers
        return threshold > 0 and len({chunk.written_by for chunk in candidates}) >= threshold

    def _retrieval_fallback_count(self) -> int:
        """Best-effort read of the store's trust/recency-fallback counter.

        Not every store backend implements ``retrieval_fallback_count()``
        (e.g. it's a no-op signature-only parameter on the sync pgvector
        store today), so this degrades to 0 rather than raising.
        """
        getter = getattr(self.store, "retrieval_fallback_count", None)
        return int(getter()) if callable(getter) else 0

    def _cold_start_bootstrap(
        self,
        conscious: ConsciousBlock,
        chunks: list[SubconsciousChunk],
    ) -> list[SubconsciousChunk]:
        if chunks:
            return chunks
        content = f"pipeline_summary agent:{conscious.agent_id} task:{conscious.task} intent:{conscious.intent}"
        if len(content) > 2000:
            # A legitimate long task/intent must not blow the SubconsciousChunk
            # content cap and crash the whole assemble() call -- truncate with
            # a trailing marker instead of dropping the cold-start signal.
            content = content[:1900] + "...[truncated]"
        cold_chunk = SubconsciousChunk(
            chunk_id=f"cold_{conscious.pipeline_id or 'init'}",
            layer="procedural",
            content=content,
            src="synthesis",
            written_by=conscious.agent_id,
            pipeline_id=conscious.pipeline_id,
            relevance=0.1,
        )
        if self._access_filter is not None and not self._access_filter.allows_chunk(cold_chunk):
            return []
        return [cold_chunk]

    # ------------------------------------------------------------------
    # Step 4: drain whisper queue
    # ------------------------------------------------------------------

    def _peek_whispers(self, conscious: ConsciousBlock, *, max_items: int = 3) -> list[Whisper]:
        return self.store.peek_whispers(
            agent_id=conscious.agent_id,
            pipeline_id=conscious.pipeline_id,
            max_items=max_items,
            min_confidence=0.60,
        )

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    # ------------------------------------------------------------------
    # Multi-hop edge expansion + supersession suppression
    # ------------------------------------------------------------------

    def _expand_edges(
        self,
        chunks: list[SubconsciousChunk],
        *,
        limit: int,
        as_of: float | None = None,
    ) -> list[SubconsciousChunk]:
        """Pull in up to ``edge_max_hops`` hops of typed-edge neighbors.

        The cause of a relevant chunk is often more useful than the next
        marginal lexical hit, and fetching it here saves the model an
        ``ncp_fetch`` round trip. Neighbors inherit relevance decayed by
        ``edge_expansion_decay`` per hop from the chunk that referenced them
        (hop *h* gets ``decay ** h`` of the original), so they stay
        subordinate to primary results and still compete inside the existing
        ``chunk_cap`` -- expansion never widens the bounded budget. A visited
        set makes traversal cycle-safe. At the defaults (``edge_max_hops=1``,
        ``edge_expansion_types=["caused_by"]``) this reproduces the legacy
        1-hop behavior exactly.

        Typed edges come from ``store.get_chunk_edges``; when ``caused_by``
        is among the configured types, the legacy per-chunk ``caused_by``
        scalar is also consulted as a fallback neighbor source for chunks
        that predate the edge table. If a chunk's current scalar disagrees
        with an older ``caused_by`` edge row (the row is stale -- rewritten
        by a later write that the additive-only edge table never retracted),
        the scalar wins and the stale row is skipped for that chunk.
        """
        types = self._edge_expansion_types
        if not types or self._edge_max_hops < 1:
            return []
        caused_by_active = "caused_by" in types
        visited_ids = {chunk.chunk_id for chunk in chunks}
        expanded: dict[str, SubconsciousChunk] = {}
        frontier = chunks
        for _hop in range(self._edge_max_hops):
            frontier_ids = [chunk.chunk_id for chunk in frontier]
            if not frontier_ids:
                break
            frontier_relevance = {chunk.chunk_id: float(chunk.relevance) for chunk in frontier}
            frontier_pipeline = {chunk.chunk_id: chunk.pipeline_id for chunk in frontier}
            scalar_targets: dict[str, str] = {}
            if caused_by_active:
                for chunk in frontier:
                    if chunk.caused_by and chunk.caused_by != chunk.chunk_id:
                        scalar_targets[chunk.chunk_id] = chunk.caused_by

            edge_rows = self.store.get_chunk_edges(frontier_ids, edge_types=types, direction="out")
            hop_candidates: dict[str, float] = {}
            hop_candidate_pipeline: dict[str, str | None] = {}
            covered_scalar_pairs: set[tuple[str, str]] = set()
            for edge in edge_rows:
                src, dst = edge.src_chunk_id, edge.dst_chunk_id
                if edge.edge_type == "caused_by":
                    scalar = scalar_targets.get(src)
                    if scalar is not None:
                        if scalar != dst:
                            continue  # stale edge row: current scalar disagrees, skip it
                        covered_scalar_pairs.add((src, dst))
                if dst in visited_ids:
                    continue
                referrer_relevance = frontier_relevance.get(src)
                if referrer_relevance is None:
                    continue
                weight = max(0.0, min(1.0, float(edge.weight)))
                inherited = referrer_relevance * self._edge_expansion_decay * weight
                if inherited > hop_candidates.get(dst, -1.0):
                    hop_candidates[dst] = inherited
                    hop_candidate_pipeline[dst] = frontier_pipeline.get(src)

            if caused_by_active:
                # Legacy fallback: chunks whose caused_by predates the edge
                # table (no matching edge row) still expand via the scalar.
                for src, dst in scalar_targets.items():
                    if (src, dst) in covered_scalar_pairs or dst in visited_ids:
                        continue
                    referrer_relevance = frontier_relevance.get(src)
                    if referrer_relevance is None:
                        continue
                    inherited = referrer_relevance * self._edge_expansion_decay
                    if inherited > hop_candidates.get(dst, -1.0):
                        hop_candidates[dst] = inherited
                        hop_candidate_pipeline[dst] = frontier_pipeline.get(src)

            if not hop_candidates:
                break
            # Bound the fetch so a fan-out of edges can't blow up the query.
            neighbor_ids = sorted(hop_candidates, key=lambda cid: -hop_candidates[cid])[: max(1, limit)]
            fetched = self.store.get_chunks_by_ids(neighbor_ids, as_of=as_of)
            next_frontier: list[SubconsciousChunk] = []
            for neighbor in fetched:
                if neighbor.chunk_id in visited_ids:
                    continue
                if neighbor.pipeline_id != hop_candidate_pipeline.get(neighbor.chunk_id):
                    continue
                if self._access_filter is not None and not self._access_filter.allows_chunk(neighbor):
                    continue
                visited_ids.add(neighbor.chunk_id)
                updated = neighbor.model_copy(update={"relevance": hop_candidates[neighbor.chunk_id]})
                expanded[neighbor.chunk_id] = updated
                next_frontier.append(updated)
            frontier = next_frontier

        return list(expanded.values())

    @staticmethod
    def _superseded_ids(chunks: list[SubconsciousChunk]) -> set[str]:
        """Collect chunk ids that any present chunk declares it supersedes.

        ``supersedes`` is a single id on manual writes and a JSON list of ids
        after consolidation; both shapes are handled.
        """
        src_by_id = {chunk.chunk_id: chunk.src for chunk in chunks}
        return {
            target
            for chunk in chunks
            for target in parse_supersedes_ids(chunk.supersedes)
            if may_supersede(chunk.src, src_by_id.get(target, ""))
        }

    def _suppress_superseded(
        self,
        recent_chunks: list[SubconsciousChunk],
        retrieved_chunks: list[SubconsciousChunk],
        required: Sequence[SubconsciousChunk] = (),
    ) -> tuple[list[SubconsciousChunk], list[SubconsciousChunk]]:
        """Drop candidates whose successor is already present in the set."""
        superseded = self._superseded_ids([*required, *recent_chunks, *retrieved_chunks])
        if not superseded:
            return recent_chunks, retrieved_chunks
        recent = [chunk for chunk in recent_chunks if chunk.chunk_id not in superseded]
        retrieved = [chunk for chunk in retrieved_chunks if chunk.chunk_id not in superseded]
        return recent, retrieved

    def _dedupe_chunks(self, chunks: list[SubconsciousChunk]) -> list[SubconsciousChunk]:
        seen: set[str] = set()
        deduped: list[SubconsciousChunk] = []
        for chunk in chunks:
            if chunk.chunk_id in seen:
                continue
            seen.add(chunk.chunk_id)
            deduped.append(chunk)
        return deduped

    def _recent_budget(self, *, chunk_cap: int, budget: BudgetContext) -> int:
        recent_budget = min(self._recent_slot_budget, chunk_cap)
        if budget.pressure == "critical" and chunk_cap > 1:
            recent_budget = min(recent_budget, 1)
        return recent_budget

    def _split_recent_and_retrieved_chunks(
        self,
        *,
        recent_chunks: list[SubconsciousChunk],
        retrieved_chunks: list[SubconsciousChunk],
        chunk_cap: int,
        budget: BudgetContext,
    ) -> list[SubconsciousChunk]:
        recent_budget = self._recent_budget(chunk_cap=chunk_cap, budget=budget)
        candidates: list[tuple[str, int, SubconsciousChunk]] = [
            ("recent", index, chunk) for index, chunk in enumerate(recent_chunks)
        ]
        candidates.extend(("retrieved", index, chunk) for index, chunk in enumerate(retrieved_chunks))
        ranked = sorted(candidates, key=lambda item: (-float(item[2].relevance), 0 if item[0] == "recent" else 1, item[1]))
        selected: list[SubconsciousChunk] = []
        seen_ids: set[str] = set()
        recent_count = 0
        for source, _, chunk in ranked:
            if chunk.chunk_id in seen_ids:
                continue
            if source == "recent":
                if recent_count >= recent_budget:
                    continue
                recent_count += 1
            selected.append(chunk)
            seen_ids.add(chunk.chunk_id)
            if len(selected) >= chunk_cap:
                break
        return selected

    def _mmr_select_chunks(
        self,
        chunks: list[SubconsciousChunk],
        *,
        query_text: str,
        diversity_lambda: float,
        chunk_cap: int,
    ) -> list[SubconsciousChunk]:
        return apply_mmr_selection(
            chunks,
            query_text=query_text,
            diversity_lambda=diversity_lambda,
            chunk_cap=chunk_cap,
        )

    def _fit_token_budget(
        self,
        *,
        conscious: ConsciousBlock,
        budget: BudgetContext,
        chunks: list[SubconsciousChunk],
        whispers: list[Whisper],
        max_tokens: int,
        query_text: str,
        now: float | None = None,
        required: Sequence[SubconsciousChunk] = (),
    ) -> tuple[list[SubconsciousChunk], list[Whisper]]:
        """The ``chunks`` and ``whispers`` that fit beside the agent block and the ``required`` chunks."""
        effective_now = time.time() if now is None else now
        required_entries = [self.encoder._encode_chunk_entry(chunk) for chunk in required]
        fitted_whispers = self._fit_whispers_to_budget(
            conscious=conscious,
            budget=budget,
            whispers=whispers,
            max_tokens=max_tokens,
            now=effective_now,
            required_entries=required_entries,
        )
        # Conscious/budget/whisper text is invariant across the chunk-fitting
        # loop below, and each already-fitted chunk's entry doesn't change
        # once encoded — so both are encoded once and reused instead of
        # re-encoding the whole growing context on every candidate chunk.
        conscious_text = self.encoder._encode_conscious(conscious)
        budget_text = self.encoder._encode_budget(budget)
        whispers_text = self.encoder._encode_whispers(fitted_whispers, now=effective_now) if fitted_whispers else None

        # (rank, chunk, entry) for every admitted chunk; rank is the position in
        # the ranked input so a second pass can tell who outranks whom.
        admitted: list[tuple[int, SubconsciousChunk, str]] = []
        dropped: list[int] = []
        for rank, chunk in enumerate(chunks):
            fitted_entries = [*required_entries, *(entry for _, _, entry in admitted)]
            entry = self.encoder._encode_chunk_entry(chunk)
            candidate = self.encoder.assemble_from_parts(
                conscious_text=conscious_text,
                chunk_entries=[*fitted_entries, entry],
                whispers_text=whispers_text,
                budget_text=budget_text,
            )
            if self._count(candidate) <= max_tokens:
                admitted.append((rank, chunk, entry))
                continue
            distilled = self._distill_for_budget(
                conscious_text=conscious_text,
                budget_text=budget_text,
                whispers_text=whispers_text,
                fitted_entries=fitted_entries,
                chunk=chunk,
                max_tokens=max_tokens,
                query_text=query_text,
            )
            if distilled is not None:
                admitted.append((rank, distilled, self.encoder._encode_chunk_entry(distilled)))
            else:
                dropped.append(rank)
        if self._fit_swap_enabled and dropped:
            admitted = self._swap_pass(
                chunks=chunks,
                admitted=admitted,
                dropped=dropped,
                conscious_text=conscious_text,
                budget_text=budget_text,
                whispers_text=whispers_text,
                max_tokens=max_tokens,
                required_entries=required_entries,
            )
        return [chunk for _, chunk, _ in admitted], fitted_whispers

    def _swap_pass(
        self,
        *,
        chunks: list[SubconsciousChunk],
        admitted: list[tuple[int, SubconsciousChunk, str]],
        dropped: list[int],
        conscious_text: str,
        budget_text: str,
        whispers_text: str | None,
        max_tokens: int,
        required_entries: Sequence[str] = (),
    ) -> list[tuple[int, SubconsciousChunk, str]]:
        """Second fitting pass: let a dropped relevant chunk displace a worse one.

        For each dropped chunk with relevance >= 0.5, try replacing an admitted
        chunk whose relevance is strictly lower (least relevant first); keep the
        swap only if the block then fits. The victim is chosen by relevance,
        not by rank: a lower-*ranked* chunk was admitted after the dropped
        one failed to fit, so removing it alone can never make room (the
        block is then exactly the one the dropped chunk already failed
        against); only an equal-or-better-ranked but less relevant chunk can.
        """

        for rank in dropped:
            wanted = chunks[rank]
            if float(wanted.relevance) < 0.5:
                continue
            victims = sorted(
                (item for item in admitted if float(item[1].relevance) < float(wanted.relevance)),
                key=lambda item: (float(item[1].relevance), -item[0]),
            )
            entry = self.encoder._encode_chunk_entry(wanted)
            for victim in victims:
                trial = sorted(
                    [item for item in admitted if item is not victim] + [(rank, wanted, entry)],
                    key=lambda item: item[0],
                )
                candidate = self.encoder.assemble_from_parts(
                    conscious_text=conscious_text,
                    chunk_entries=[*required_entries, *(item[2] for item in trial)],
                    whispers_text=whispers_text,
                    budget_text=budget_text,
                )
                if self._count(candidate) <= max_tokens:
                    admitted = trial
                    break
        return admitted

    def _distill_for_budget(
        self,
        *,
        conscious_text: str,
        budget_text: str,
        whispers_text: str | None,
        fitted_entries: list[str],
        chunk: SubconsciousChunk,
        max_tokens: int,
        query_text: str,
    ) -> SubconsciousChunk | None:
        if not self._distillation_enabled:
            return None
        if self._count(chunk.content) < self._distillation_min_chunk_tokens:
            return None
        base_context = self.encoder.assemble_from_parts(
            conscious_text=conscious_text,
            chunk_entries=fitted_entries,
            whispers_text=whispers_text,
            budget_text=budget_text,
        )
        remaining = max_tokens - self._count(base_context)
        if remaining <= 0:
            return None
        distilled_content = distill_chunk(
            chunk.content,
            query_text,
            max_tokens=max(1, remaining),
        )
        if not distilled_content or distilled_content == chunk.content:
            return None
        distilled = chunk.model_copy(update={"content": distilled_content, "distilled": True})
        candidate = self.encoder.assemble_from_parts(
            conscious_text=conscious_text,
            chunk_entries=[*fitted_entries, self.encoder._encode_chunk_entry(distilled)],
            whispers_text=whispers_text,
            budget_text=budget_text,
        )
        if self._count(candidate) <= max_tokens:
            return distilled
        return None

    def _fit_whispers_to_budget(
        self,
        *,
        conscious: ConsciousBlock,
        budget: BudgetContext,
        whispers: list[Whisper],
        max_tokens: int,
        now: float | None = None,
        required_entries: Sequence[str] = (),
    ) -> list[Whisper]:
        if not whispers:
            return []
        conscious_text = self.encoder._encode_conscious(conscious)
        budget_text = self.encoder._encode_budget(budget)
        effective_now = time.time() if now is None else now
        fitted: list[Whisper] = []
        fitted_entries: list[str] = []
        reserve = max(1, max_tokens // 4)
        for whisper in whispers:
            entry = self.encoder._encode_whisper_entry(whisper, now=effective_now)
            candidate_entries = [*fitted_entries, entry]
            whisper_text = "\n".join(["[NCP:WHISPERS]", *candidate_entries])
            full_context = self.encoder.assemble_from_parts(
                conscious_text=conscious_text,
                chunk_entries=list(required_entries),
                whispers_text=whisper_text,
                budget_text=budget_text,
            )
            if self._count(whisper_text) <= reserve and self._count(full_context) <= max_tokens:
                fitted.append(whisper)
                fitted_entries.append(entry)
        return fitted

    def _assembly_caps(
        self,
        *,
        budget: BudgetContext,
        k: int | None,
    ) -> tuple[int, int]:
        if k is not None:
            return max(1, k), self._whisper_cap_default
        if budget.pressure == "critical":
            return self._chunk_cap_critical, self._whisper_cap_critical
        if budget.pressure == "high":
            return self._chunk_cap_high, self._whisper_cap_high
        return self._chunk_cap_default, self._whisper_cap_default

    def _alert_cap(self, *, budget: BudgetContext) -> int:
        if budget.pressure == "critical":
            return 1
        return 2

    def _write_with_retry(self, chunk: SubconsciousChunk, *, retries: int = 2, backoff_ms: int = 50) -> bool:
        # WI-007(a): return whether the chunk was actually persisted. A
        # deduplication-suppressed write returns False (deterministic — not
        # retried) so callers do not treat silent data loss as success.
        for attempt in range(retries + 1):
            try:
                return bool(self.store.write(chunk))
            except Exception:
                if attempt < retries:
                    time.sleep(backoff_ms / 1000)
                    continue
                raise RuntimeError(
                    f"Failed to persist chunk after {retries + 1} attempts: {chunk.chunk_id}"
                ) from None
        return False

    # ------------------------------------------------------------------
    # Async helpers for post_turn_async
    # ------------------------------------------------------------------

    async def _alog_turn_record(self, record: TurnRecord) -> None:
        await self.store.async_log_turn_record(record)

    async def _alog_conscious(self, conscious: ConsciousBlock, snapshot_hash: str) -> None:
        await self.store.async_log_conscious(conscious, snapshot_hash=snapshot_hash)

    async def _alog_cost(self, agent_id: str, response: NCPResponse) -> None:
        await self.store.async_log_cost(agent_id=agent_id, response=response)

    async def _aacknowledge_whispers(self, whisper_ids: list[str], agent_id: str) -> None:
        await self.store.async_acknowledge_whispers(whisper_ids, agent_id=agent_id)

    async def _alog_write_with_retry(self, chunk: SubconsciousChunk, *, retries: int = 2, backoff_ms: int = 50) -> bool:
        # WI-007(a): mirror the sync path — surface a dedup-suppressed write as
        # False rather than swallowing it as success.
        for attempt in range(retries + 1):
            try:
                return bool(await self.store.async_write(chunk))
            except Exception:
                if attempt < retries:
                    await anyio.sleep(backoff_ms / 1000)
                    continue
                raise RuntimeError(
                    f"Failed to persist chunk after {retries + 1} attempts: {chunk.chunk_id}"
                ) from None
        return False

    # ------------------------------------------------------------------
    # Drift feedback loop
    # ------------------------------------------------------------------

    def _apply_drift_feedback(
        self,
        conscious: ConsciousBlock,
        drained: list[Whisper],
    ) -> ConsciousBlock:
        for whisper in drained:
            if whisper.whisper_type != "world_check":
                continue
            try:
                payload = whisper.payload
                if isinstance(payload, str):
                    data = json.loads(payload)
                elif isinstance(payload, dict):
                    data = payload
                else:
                    continue
                # WI-007(c): a world_check without detected_drift must not zero
                # the agent's drift — skip it instead of defaulting to 0.0.
                if "detected_drift" not in data:
                    continue
                detected_drift = float(data["detected_drift"])
                if 0.0 <= detected_drift <= 1.0:
                    conscious = conscious.model_copy(update={"drift_score": detected_drift})
                    break
                # Out-of-range detected_drift is malformed input, not a
                # terminal signal -- skip it and keep checking the rest of
                # the drained whispers for a well-formed one.
                continue
            except (json.JSONDecodeError, TypeError, ValueError):
                continue
        return conscious
