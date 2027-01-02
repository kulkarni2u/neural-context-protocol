"""Config loading and override resolution."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
import os
from pathlib import Path
from typing import Any, get_args

from pydantic import BaseModel, ConfigDict, Field, model_validator

from ncp.experience import ExperienceConfig, Setting, apply_profile
from ncp.ontology.policy import OntologyConfig

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover
    import tomli as tomllib


DEFAULT_CONFIG = {
    "store": {
        "type": "sqlite",
        "path": ".ncp/store.db",
    },
    "redis": {
        "url": "redis://127.0.0.1:6379/0",
        "stream": "ncp:whispers",
    },
    "pgvector": {
        "dsn": "postgresql://postgres:postgres@127.0.0.1:5432/ncp",
        "schema": "ncp",
        "table_prefix": "ncp_",
    },
    "pipeline": {
        "default_ttl_hours": 24,
        "max_working_chunks": 500,
        "gc_threshold": 400,
        "cold_start_retry": 2,
    },
    "budget": {
        "max_tokens_per_call": 4000,
        "context_token_budget": 840,
        "warn_at_ratio": 0.70,
        "critical_at_ratio": 0.85,
        "chunk_cap_default": 4,
        "chunk_cap_high": 3,
        "chunk_cap_critical": 2,
        "recent_slot_budget": 2,
        "whisper_cap_default": 3,
        "whisper_cap_high": 2,
        "whisper_cap_critical": 1,
        # Budget enforcement counts chars/4 tokens divided by this margin
        # (e.g. 0.9 reserves 10%) when the unit is chars_div4; ignored for
        # tiktoken. Default 1.0 (no reserve): 0.9 dropped needed chunks at tight
        # budgets (benchmarks/hotpotqa_style 300: 1.00 -> 0.93), so it is opt-in.
        "estimate_margin": 1.0,
        # CAP-E2: per-pipeline $ budget governance over real (CAP-E1) cost
        # accounting. None (default) disables the governor entirely.
        "pipeline_budget_usd": None,
        "budget_warn_fraction": 0.8,
        "budget_enforcement": "warn",
        # CAP-C6: adaptive per-turn context token budget. Default true --
        # this is a pure token-efficiency mechanism with no correctness
        # downside for being on. Floor/ceiling are only consulted when
        # enabled.
        "adaptive_budget_enabled": True,
        "adaptive_budget_floor_tokens": 300,
        "adaptive_budget_ceiling_tokens": 2000,
        # When false (default) adaptation may only shrink the budget: the
        # adjusted value never exceeds context_token_budget. true restores
        # the 0.5x-1.5x scaling up to adaptive_budget_ceiling_tokens.
        "adaptive_allow_expand": False,
        # R7: never shrink the adaptive budget for a task/slot that has no
        # recorded success outcome yet (floor scale at 1.0x).
        "protect_unproven_slots": True,
        # Protection only applies while the slot is younger than this many turns
        # and its pipeline already has outcomes but none successful for the slot.
        "unproven_max_turns": 5,
    },
    "encoder": {
        # Print ``score:`` in each chunk header. Off by default: the score
        # includes wall-clock recency, so it makes the cacheable prefix drift.
        "show_score": False,
        # Print each chunk's trust as first rendered in the fetch session, so
        # calibration between turns does not change already-sent headers
        # (ranking still uses live trust).
        "pin_trust_per_session": True,
    },
    "chunking": {
        "default_type": "auto",
    },
    "whispers": {
        "default_ttl_seconds": 1800,
        "max_per_drain": 3,
        "min_confidence": 0.60,
        "min_author_reputation": 0.0,
        # CAP-T5 (dissent integrity): OPT-IN reputation gating on dissent
        # whispers specifically, reusing the same Beta-posterior-mean pattern
        # as min_author_reputation above but scoped to record_dissent() so a
        # low-reputation identity's dissent doesn't debit a chunk's trust.
        # Default 0.0 (off) -- every dissent counts, same as before.
        "dissent_min_author_reputation": 0.0,
    },
    "notify": {
        # Coordination primitives B: doorbell-only push delivery (no payloads).
        "enabled": True,
        "backend": "auto",  # auto | memory | redis
        "max_subscribers": 64,
        "max_wait_seconds": 60,
        # In-process (memory) backend only: re-peek the store at least this
        # often so a whisper written by another process is noticed. 0 disables.
        "poll_interval_seconds": 2.0,
    },
    "tasks": {
        # Coordination primitives C: leased task ledger (ncp_task). Opt-in.
        "enabled": False,
        "default_lease_seconds": 300,
        "max_lease_seconds": 3600,
        "default_max_attempts": 3,
        "stale_open_seconds": 1800,  # overview attention threshold (capability D)
    },
    "observability": {
        "log_level": "info",
        "log_format": "pretty",
        "cost_tracking": True,
    },
    "retrieval": {
        "rerank_enabled": False,
        "rerank_provider": "local",
        "rerank_model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
        "generation_penalty_base": 0.9,
        "edge_expansion": True,
        "edge_expansion_decay": 0.7,
        # Graph engineering (WI-G2/G3): bounded multi-hop traversal. Defaults
        # reproduce the legacy 1-hop caused_by-only behavior exactly.
        "edge_max_hops": 1,
        "edge_expansion_types": ["caused_by"],
        "propagation_max_hops": 1,
        "trust_propagation_factor": 0.5,
        "dissent_weight": 0.2,
        "diversity_lambda": 1.0,
        "usage_prior_weight": 1.0,
        "reputation_weight": 0.0,
        "fallback_to_trust_recency_enabled": True,
        # Fan-in reduction (WI-P3): deterministic dedup/grouping over the
        # subconscious candidate pool before chunk-cap/MMR truncation, for
        # the many-workers-write-to-one-pipeline case. Default false --
        # disabled preserves exact legacy retrieval behavior, no clustering
        # pass, no merged or contradiction-flagged chunks.
        "reduce_fanin_enabled": False,
        "reduce_fanin_min_cluster": 3,
        # Calibrated against benchmarks/fanin_reduce, not guessed: at
        # realistic fan-in pool sizes (>=_BM25_CLUSTER_MIN), BM25 scores for
        # genuine same-topic paraphrases of short technical claims cluster
        # around 0.15-0.4, well below the 0.6+ that near-byte-identical text
        # scores. A higher threshold here silently stops merging almost
        # everything.
        "reduce_fanin_similarity_threshold": 0.4,
        "reduce_fanin_contradict_floor": 0.15,
        # Retrieval already caps at chunk_cap before any dedup runs, so a
        # high-fanout burst (many workers writing near-duplicate claims)
        # would fill that cap with near-duplicates before the reducer ever
        # saw them. When reduce_fanin_enabled, retrieval overfetches
        # chunk_cap * reduce_fanin_overfetch candidates; the reducer runs on
        # that wider pool and the existing chunk_cap/MMR/budget-fit steps
        # still trim the *reduced* result down to budget, same as always.
        "reduce_fanin_overfetch": 8,
        # Auto fan-in: when reduce_fanin_enabled is false, still reduce if the
        # candidates come from at least this many distinct writers (0 = never).
        "reduce_fanin_auto_min_writers": 3,
        # Second fitting pass: swap a dropped chunk with relevance >= 0.5 in
        # for a lower-ranked admitted one when that fits the budget.
        "fit_swap_enabled": True,
    },
    "reputation": {
        "gain": 4.0,
        "forget": 0.99,
        "confidence_k": 20,
    },
    "embedding": {
        # CAP-C4: cheap local embeddings on by default for hybrid
        # lexical+vector retrieval. Default true -- when the optional
        # `fastembed` dependency ([local-embeddings] extra) is missing,
        # ncp/stores/factory.py::_build_embedding_adapter catches the
        # ImportError, logs one warning, and returns None so the store
        # falls back to lexical-only retrieval exactly as before; it never
        # crashes server startup over a missing optional dependency. Set
        # false to opt out entirely, or switch provider to "openai" (needs
        # OPENAI_API_KEY, same graceful-fallback treatment applies).
        "enabled": True,
        "provider": "local",
        "model": "BAAI/bge-small-en-v1.5",
    },
    "distillation": {
        "enabled": True,
        "min_chunk_tokens": 120,
    },
    "consolidation": {
        "enabled": True,
        "similarity_threshold": 0.65,
        "trust_floor": 0.10,
        "model_provider": None,
        "model": None,
    },
    "retention": {
        "max_working_chunks_per_pipeline": 0,
        # Bound on how many same-(zone, layer, pipeline_id) rows write()'s
        # duplicate-detection scan examines, most-recent-first. Working-zone
        # chunk count is already capped by max_working_chunks (default 500),
        # but "proven"/"global" zones are not -- without this bound, every
        # write to a long-lived non-working pipeline gets slower forever as
        # that zone/layer/pipeline combination accumulates rows.
        "dedup_scan_limit": 200,
    },
    "server": {
        "auth_token": "",
    },
    # Opt-in authenticated principals for the HTTP transport (ncp/principals.py):
    # one [principals.<name>] table per bearer token, each with agent_id,
    # token_sha256 or token_env, optional pipelines and capabilities. Empty
    # (default) keeps the single shared [server].auth_token behaviour.
    "principals": {},
    "memoization": {
        "enabled": False,
        "max_age_hours": 24,
        "min_outcome": 0.0,
        "allow_unverified": False,
        "similarity_threshold": 0.95,
    },
    "skill_cache": {
        # CAP-C9 v1 (docs/NCP_SKILL_CACHING_DESIGN.md): content-addressed
        # caching of third-party skill/reference content, for library-API
        # consumers with no host-level progressive disclosure of their own
        # (e.g. a custom subagent harness). base_trust seeded for
        # src="skill_ref" writes that don't pass an explicit base_trust --
        # same posture as agent_inferred (cross-boundary, unverified
        # content) but a separate, independently tunable key.
        "default_trust": 0.60,
        # Safety-net expiry (days) for the zone="proven" chunks cache_skill()
        # writes, independent of the caller's own content-hash staleness
        # check.
        "default_expiry_days": 30,
        # Character budget per window before ncp.skill_cache splits skill
        # content -- headroom under SubconsciousChunk's 2000-char cap.
        "window_chars": 1800,
        # Gates the agent-facing surfaces (MCP/CLI) only; the library
        # functions in ncp.skill_cache work regardless.
        "enabled": False,
    },
    "calibration": {
        # Weight applied to outcomes whose eval_source is "self_report" during
        # feedback calibration (1.0 = unchanged; lower to favor verifier/human).
        "self_report_weight": 1.0,
        # Run feedback calibration automatically after ncp_record_outcome,
        # at most once per auto_min_interval_seconds per pipeline.
        "auto_on_outcome": True,
        "auto_min_interval_seconds": 60,
        # Per-outcome trust step used by the automatic calibration (manual
        # `ncp calibrate` keeps 1.0). Clamped to (0, 1].
        "auto_outcome_step": 0.1,
    },
    "tools": {
        "profile": "standard",
        "compact_default": True,
    },
    "turns": {
        # Cap (characters) on the result_full stored on a turn record by
        # ncp_post_turn. Longer input is truncated for the record and the
        # original kept as a raw_ref chunk.
        "result_full_max_chars": 8000,
    },
    "decisions": {
        # Typed decision contract (spec 4h). `enabled` gates the typed path:
        # ncp_compile_decision_query and the typed fields on
        # ncp_record_decision. When false both return a disabled payload and
        # the legacy (rationale-shaped) ncp_record_decision keeps working
        # unchanged -- same disable posture as [memoization].
        "enabled": True,
        # Advisory escalate threshold on compile's joint_confidence. NOT
        # calibration: joint_confidence is a bounded heuristic over evidence
        # trust, contradiction and drift. Tune from measured escalate rate
        # (see `ncp dogfood --loop decision`), not from intuition.
        "escalate_min_confidence": 0.55,
        # Floor a precedent must clear before compile will surface it as a
        # reuse candidate, when no outcome is linked. NCP still never applies
        # the choice itself.
        #
        # 0.60, not 0.80. A host that follows the documented pattern records
        # confidence = joint_confidence, which for a single evidence tier is
        # just that tier's trust: tool_result 0.80, synthesis 0.70,
        # agent_inferred 0.60, subcon_retrieved 0.55. An 0.80 floor is
        # therefore unreachable for everything below the top tier -- and only
        # ties it there -- so most decisions could never be reused however
        # often they recurred. A linked successful outcome bypasses this floor
        # entirely; see _decision_outcome in ncp/mcp/server.py.
        "precedent_min_confidence": 0.60,
        # Render a one-line [NCP:DECISION] jc/cm telemetry line into the
        # assembled pidgin. Default FALSE: every existing deployment's
        # injected context stays byte-identical until a host opts in.
        "surface_joint_confidence": False,
        # Mirror each typed decision into a reasoning_trace chunk so legacy
        # retrieval still surfaces it. Default FALSE: this writes into the
        # same pool ncp_get_context retrieves from, so turning it on changes
        # ranking and token budgets for existing pipelines.
        "dual_write_chunks": False,
        # When true, an unregistered schema_id is rejected at record time
        # instead of recorded-and-flagged. Default false for forward compat.
        "strict_registered_schemas": False,
        # Evidence cap for compile; `k` above this is clamped.
        "max_evidence": 12,
    },
    # Optional inline decision-schema registry. Merged over the built-ins and
    # over .ncp/decision_schemas.json. See ncp/decisions.py for entry shape.
    "decision_schemas": {},
    "identity": {
        # OPT-IN authorship enforcement. When false (default) unsigned writes and
        # whispers keep working exactly as before and any supplied signature is
        # verified and recorded but never required. When true, a write/emit whose
        # authorship cannot be verified (missing/bad signature or revoked identity)
        # is rejected.
        "require_signatures": False,
        # Require version-2 whisper signatures that bind routing and delivery.
        "require_routing_signatures": False,
        # CAP-T2: OPT-IN grounded claims. When false (default) a chunk's
        # base_trust is derived purely from the self-declared `src` string (or
        # a caller-supplied base_trust), exactly as before. When true, a write
        # with src="tool_result" or "user_verified" -- the two highest static
        # -trust tiers -- must be grounded (a resolvable evidence_id, or the
        # write's own noise-filtering auto-producing a raw_ref); ungrounded
        # writes are demoted (not rejected) to the agent_inferred trust
        # ceiling. Orthogonal to require_signatures -- grounding is about
        # evidence, not authorship.
        "require_grounded_high_trust": False,
    },
    "handoff": {
        "require_verified": False,
    },
    "tiering": {
        # CAP-E3: advisory model-tiering signal on ncp_get_context responses.
        # NCP never routes models itself; this only emits a signal an
        # orchestrator can use. Default true; set false to omit the fields.
        "tier_hints_enabled": True,
    },
    "drift": {
        # CAP-T5: replace the self-reported ConsciousBlock.drift_score with a
        # value NCP computes from observable turn history. Default false
        # (opt-in) -- disabled preserves exact legacy (self-reported) behavior.
        "drift_computed_enabled": False,
        "drift_window_turns": 5,
        # Blend in local-embedding cosine distance alongside the always-on
        # lexical baseline (see ncp/drift.py). Requires drift_computed_enabled
        # and the fastembed-backed [local-embeddings] extra; silently falls
        # back to lexical-only when the adapter is unavailable.
        "drift_use_embeddings": False,
    },
    "graph": {
        # CAP-C7 (WI-P2): deterministic write-time edge inference. Default
        # false (opt-in) -- disabled preserves exact legacy write() behavior,
        # no similarity scan, no extra edges. No model calls; a SequenceMatcher
        # ratio over recent same-pipeline chunk content decides `refines` edges.
        "infer_edges": False,
        "infer_similarity_threshold": 0.6,
        "infer_scan_limit": 50,
        "infer_max_edges": 3,
    },
    "refine": {
        # CAP-C8: evidence-backed procedural self-refinement (ncp/refine.py).
        # Purely explicit/CLI-invoked -- nothing in the write/retrieval path
        # calls this automatically, so there is no enabled/disabled switch,
        # only tuning for the `ncp refine propose`/`apply` commands.
        "min_failed_outcomes": 3,
        "max_bullets": 5,
        "promote_trust": 0.80,
        # v1.9.7 prune gate: a prune candidate is applied only when its success
        # rate >= gate_ratio x the anchor rate over >= min_trial_outcomes, and a
        # prune needs >= min_anchor_outcomes on the current head.
        "gate_ratio": 0.9,
        "min_trial_outcomes": 5,
        "min_anchor_outcomes": 5,
        # Outcomes the gate scores: auto (holdout when enough, else all) | holdout | all.
        "gate_split": "auto",
    },
    "improvement": {
        # [NCP:IMPROVEMENT] blocks are never truncated; over this many chars the
        # telemetry reports oversize=true.
        "warn_chars": 8000,
    },
    "providers": {
        # ``cache_write`` (Anthropic-only): the premium for tokens written
        # into the prompt cache on a cache-miss turn (Anthropic's
        # ``usage.cache_creation_input_tokens``), billed once per TTL
        # window. Anthropic's published rate for the default 5-minute
        # ephemeral TTL is 1.25x the model's base input price -- the same
        # relationship the existing ``cache_read`` entries already encode at
        # 0.1x input (3.00 * 0.1 = 0.30 for sonnet, 0.80 * 0.1 = 0.08 for
        # haiku), so cache_write here is each model's input price * 1.25.
        # OpenAI/gpt-4o* have no cache-write premium to bill, so they omit
        # the key; calculate_cost() treats a missing key as 0.
        "pricing": {
            "claude-sonnet-4-20250514": {
                "input": 3.00,
                "output": 15.00,
                "cache_read": 0.30,
                "cache_write": 3.75,
            },
            "claude-haiku-4-5-20251001": {
                "input": 0.80,
                "output": 4.00,
                "cache_read": 0.08,
                "cache_write": 1.00,
            },
            "gpt-4o": {"input": 2.50, "output": 10.00, "cache_read": 1.25},
            "gpt-4o-mini": {"input": 0.15, "output": 0.60, "cache_read": 0.075},
        }
    },
}


class KnowledgeChangesConfig(BaseModel):
    """``[knowledge.changes]``: the change feed and its tool. See ``docs/integration/changes.md``.

    ``enabled`` offers the tool; changes are recorded once a reviewer has turned
    the feed on for the sidecar, which is also when ``max_events`` (per
    principal and pipeline) and ``max_age_seconds`` are taken over. The rest is
    for the maintenance worker: how long before a deadline to warn, and how many
    computed drift readings in a row have to reach ``drift_threshold``. Drift is
    only looked at with ``[drift] drift_computed_enabled``.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    max_events: int = Field(default=10_000, ge=100, le=1_000_000)
    max_age_seconds: float = Field(default=7 * 86400.0, ge=60, allow_inf_nan=False)
    expiry_horizon_seconds: float = Field(default=900.0, ge=0, allow_inf_nan=False)
    # Lexical drift is 1 only if a task shares no word with the turns before it, and close to 1 for most others.
    drift_threshold: float = Field(default=1.0, gt=0, le=1)
    drift_readings: int = Field(default=3, ge=1, le=20)


class KnowledgeConfig(BaseModel):
    """``[knowledge]``: protected reads and the knowledge tools. Off by default; see ``docs/integration``.

    ``sidecar`` and ``access_policy`` are relative to the project.
    ``access_policy`` is a TOML file with every principal's access filter, or
    ``"none"`` to confirm that no principal has one. ``principal`` is who a
    caller without an authenticated identity (stdio, CLI) reads as.
    ``strict_checks`` goes back to the slower checks of a running answer.
    ``witness`` is where the record of how far the sidecar has got is kept:
    ``"store"``, or a file, relative to the project. A file is needed before the
    first read, so set it together with ``ncp knowledge witness --create``.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    sidecar: str = ".ncp/consistency.db"
    principal_scope: str | None = None
    principal: str | None = None
    access_policy: str | None = None
    strict_checks: bool = False
    witness: str = Field(default="store", min_length=1)
    changes: KnowledgeChangesConfig = KnowledgeChangesConfig()

    @model_validator(mode="after")
    def _complete(self) -> KnowledgeConfig:
        if self.enabled and not (self.sidecar and self.principal_scope and self.access_policy):
            raise ValueError('[knowledge] needs sidecar, principal_scope and access_policy (a file, or "none")')
        if self.changes.enabled and not self.enabled:
            raise ValueError("[knowledge.changes] needs [knowledge]")
        return self


class IntelligenceConfig(BaseModel):
    """``[intelligence]``: records of what retrieval selected. Off by default; see ``docs/intelligence``.

    ``workspace_id`` and ``project_id`` are the scope of every record; one that
    names another is refused. ``ledger`` is a file of its own, relative to the
    project: nothing in it changes trust or ranking. ``candidate_enabled``
    allows a request to try the candidate budget; without it, one that asks
    gets the fixed budget. The candidate leaves a task class alone until
    ``min_samples`` successful attempts with a fixed budget have shown what they
    used.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    workspace_id: str = Field(default="", max_length=512)
    project_id: str = Field(default="", max_length=512)
    ledger: str = Field(default=".ncp/intelligence.db", min_length=1)
    max_records: int = Field(default=100_000, ge=100, le=10_000_000)
    candidate_enabled: bool = False
    min_samples: int = Field(default=30, ge=1, le=1000)

    @model_validator(mode="after")
    def _complete(self) -> IntelligenceConfig:
        if self.enabled and not (self.workspace_id.strip() and self.project_id.strip()):
            raise ValueError("[intelligence] needs workspace_id and project_id")
        if self.candidate_enabled and not self.enabled:
            raise ValueError("[intelligence] candidate_enabled needs enabled")
        return self


class LifecycleConfig(BaseModel):
    """``[lifecycle]``: memory that follows a repository across harnesses. Off by default; see ``docs/lifecycle``.

    ``repository_id`` names the repository this project and store belong to;
    ``ncp lifecycle setup`` binds the three. ``principal`` is who a process
    without an authenticated connection (SDK, stdio, CLI) acts as.
    ``principal_scope``, ``access_policy``, ``sidecar`` and ``witness`` mean the
    same as in ``[knowledge]``, whose values are used instead if that is
    enabled. ``change_principals`` may report merges, besides reviewers.
    ``ledger`` is a file of its own, relative to the project: deleting it, or
    turning this off, changes nothing in the store. ``verified_findings`` lets
    the findings of one task be checked and used by another; see
    ``docs/intelligence/findings.md``. Their scope is that of ``[intelligence]``
    if it is enabled, else ``principal_scope`` and ``repository_id``.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    verified_findings: bool = False
    repository_id: str = Field(default="", max_length=200, pattern=r"^(?:[A-Za-z0-9][A-Za-z0-9._/-]*)?$")
    ledger: str = Field(default=".ncp/lifecycle.db", min_length=1)
    principal: str | None = None
    principal_scope: str = Field(default="repository", min_length=1)
    access_policy: str = Field(default="none", min_length=1)
    sidecar: str = Field(default=".ncp/consistency.db", min_length=1)
    witness: str = Field(default="store", min_length=1)
    change_principals: tuple[str, ...] = ()
    max_context_tokens: int = Field(default=840, ge=1, le=100_000)
    max_items: int = Field(default=6, ge=1, le=50)
    timeout_ms: int = Field(default=2000, ge=10, le=60_000)
    retention_days: int = Field(default=90, ge=1, le=3650)

    @model_validator(mode="after")
    def _complete(self) -> LifecycleConfig:
        if self.enabled and not self.repository_id:
            raise ValueError("[lifecycle] needs repository_id")
        return self


class PolicyConfig(BaseModel):
    """``[policy]``: drafts of a policy from confirmed incidents. Off by default; see ``docs/intelligence/policy.md``.

    The scope is that of ``[intelligence]``, which has to name it. ``generate``
    allows new drafts; without it everything there is can still be read and
    decided. ``owner`` is the principal who decides. ``cohorts`` are the only
    ones a proposal may be for: in the pilot, synthetic ones. ``threshold`` is
    how many independent incidents a draft needs.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    generate: bool = False
    owner: str = Field(default="", max_length=256)
    cohorts: tuple[str, ...] = ()
    threshold: int = Field(default=3, ge=2, le=1000)
    expires_days: int = Field(default=30, ge=1, le=365)

    @model_validator(mode="after")
    def _complete(self) -> PolicyConfig:
        if self.enabled and not (self.owner.strip() and self.cohorts):
            raise ValueError("[policy] needs owner and cohorts")
        if self.generate and not self.enabled:
            raise ValueError("[policy] generate needs enabled")
        return self


@dataclass(slots=True)
class NCPConfig:
    """Normalized NCP configuration."""

    values: dict[str, Any]
    project_root: Path
    # Where the settings of ``ncp.experience`` came from. Empty for a configuration that was not loaded.
    sources: Mapping[str, Setting] = field(default_factory=dict)

    @property
    def experience(self) -> ExperienceConfig:
        return ExperienceConfig.model_validate(self.values.get("experience", {}))

    @property
    def ontology(self) -> OntologyConfig:
        return OntologyConfig.model_validate(self.values.get("ontology", {}))

    @property
    def knowledge(self) -> KnowledgeConfig:
        return KnowledgeConfig.model_validate(self.values.get("knowledge", {}))

    @property
    def intelligence(self) -> IntelligenceConfig:
        return IntelligenceConfig.model_validate(self.values.get("intelligence", {}))

    @property
    def lifecycle(self) -> LifecycleConfig:
        return LifecycleConfig.model_validate(self.values.get("lifecycle", {}))

    @property
    def policy(self) -> PolicyConfig:
        return PolicyConfig.model_validate(self.values.get("policy", {}))

    @property
    def store_type(self) -> str:
        return str(self.values["store"]["type"])

    @property
    def store_path(self) -> Path:
        path = Path(str(self.values["store"]["path"]))
        if path.is_absolute():
            return path
        return self.project_root / path

    @property
    def pricing(self) -> dict[str, dict[str, float]]:
        return dict(self.values.get("providers", {}).get("pricing", {}))

    @property
    def redis_url(self) -> str:
        return str(self.values.get("redis", {}).get("url", ""))

    @property
    def redis_stream(self) -> str:
        return str(self.values.get("redis", {}).get("stream", "ncp:whispers"))

    @property
    def pgvector_dsn(self) -> str:
        return str(self.values.get("pgvector", {}).get("dsn", ""))

    @property
    def pgvector_schema(self) -> str:
        return str(self.values.get("pgvector", {}).get("schema", "ncp"))

    @property
    def pgvector_table_prefix(self) -> str:
        return str(self.values.get("pgvector", {}).get("table_prefix", "ncp_"))

    @property
    def consolidation_enabled(self) -> bool:
        return bool(self.values.get("consolidation", {}).get("enabled", True))

    @property
    def consolidation_similarity_threshold(self) -> float:
        return float(self.values.get("consolidation", {}).get("similarity_threshold", 0.65))

    @property
    def consolidation_trust_floor(self) -> float:
        return float(self.values.get("consolidation", {}).get("trust_floor", 0.10))

    @property
    def consolidation_model_provider(self) -> str | None:
        val = self.values.get("consolidation", {}).get("model_provider")
        return str(val) if val else None

    @property
    def consolidation_model(self) -> str | None:
        val = self.values.get("consolidation", {}).get("model")
        return str(val) if val else None

    @property
    def rerank_enabled(self) -> bool:
        return bool(self.values.get("retrieval", {}).get("rerank_enabled", False))

    @property
    def rerank_provider(self) -> str:
        return str(self.values.get("retrieval", {}).get("rerank_provider", "local"))

    @property
    def rerank_model(self) -> str | None:
        val = self.values.get("retrieval", {}).get("rerank_model")
        return str(val) if val else None

    @property
    def retrieval_generation_penalty_base(self) -> float:
        return float(self.values.get("retrieval", {}).get("generation_penalty_base", 0.9))

    @property
    def edge_expansion_enabled(self) -> bool:
        return bool(self.values.get("retrieval", {}).get("edge_expansion", True))

    @property
    def edge_expansion_decay(self) -> float:
        return float(self.values.get("retrieval", {}).get("edge_expansion_decay", 0.7))

    @property
    def edge_max_hops(self) -> int:
        """WI-G2: bound on BFS hops for edge expansion. 1 reproduces legacy behavior."""
        return max(0, int(self.values.get("retrieval", {}).get("edge_max_hops", 1)))

    @property
    def edge_expansion_types(self) -> list[str]:
        """WI-G2: edge types traversed during expansion, validated against the closed set."""
        from ncp.types import ChunkEdgeType

        valid_types = set(get_args(ChunkEdgeType))
        raw = self.values.get("retrieval", {}).get("edge_expansion_types", ["caused_by"])
        types = [str(item) for item in raw]
        invalid = [t for t in types if t not in valid_types]
        if invalid:
            raise ValueError(
                f"Invalid edge_expansion_types {invalid}; expected a subset of {sorted(valid_types)}"
            )
        return types

    @property
    def propagation_max_hops(self) -> int:
        """WI-G3: bound on caused_by trust-propagation hops. 1 reproduces legacy behavior."""
        return max(0, int(self.values.get("retrieval", {}).get("propagation_max_hops", 1)))

    @property
    def trust_propagation_factor(self) -> float:
        return float(self.values.get("retrieval", {}).get("trust_propagation_factor", 0.5))

    @property
    def dissent_weight(self) -> float:
        return float(self.values.get("retrieval", {}).get("dissent_weight", 0.2))

    @property
    def encoder_show_score(self) -> bool:
        return bool(self.values.get("encoder", {}).get("show_score", False))

    @property
    def encoder_pin_trust_per_session(self) -> bool:
        return bool(self.values.get("encoder", {}).get("pin_trust_per_session", True))

    @property
    def estimate_margin(self) -> float:
        return min(1.0, max(0.1, float(self.values.get("budget", {}).get("estimate_margin", 1.0))))

    @property
    def reduce_fanin_auto_min_writers(self) -> int:
        return max(0, int(self.values.get("retrieval", {}).get("reduce_fanin_auto_min_writers", 3)))

    @property
    def fit_swap_enabled(self) -> bool:
        return bool(self.values.get("retrieval", {}).get("fit_swap_enabled", True))

    @property
    def diversity_lambda(self) -> float:
        return float(self.values.get("retrieval", {}).get("diversity_lambda", 1.0))

    @property
    def usage_prior_weight(self) -> float:
        return float(self.values.get("retrieval", {}).get("usage_prior_weight", 1.0))

    @property
    def reputation_weight(self) -> float:
        return float(self.values.get("retrieval", {}).get("reputation_weight", 0.0))

    @property
    def fallback_to_trust_recency_enabled(self) -> bool:
        """Whether the assembler's hybrid retrieval falls back to a
        trust/recency-only ranking when the primary hybrid pass finds zero
        candidates. When disabled, a query with no lexical/vector match
        returns an honest empty result instead of the top-trust/most-recent
        chunks regardless of query content."""
        return bool(self.values.get("retrieval", {}).get("fallback_to_trust_recency_enabled", True))

    @property
    def reduce_fanin_enabled(self) -> bool:
        """WI-P3: deterministic fan-in reduction (cluster/merge/flag-contradictions)
        over the subconscious candidate pool before chunk-cap/MMR truncation. Off
        by default -- disabled preserves exact legacy retrieval behavior."""
        return bool(self.values.get("retrieval", {}).get("reduce_fanin_enabled", False))

    @property
    def reduce_fanin_min_cluster(self) -> int:
        """Minimum same-(layer,zone,pipeline_id) cluster size before the fan-in
        reducer acts; smaller clusters pass through unchanged."""
        return max(2, int(self.values.get("retrieval", {}).get("reduce_fanin_min_cluster", 3)))

    @property
    def reduce_fanin_similarity_threshold(self) -> float:
        """Calibrated against benchmarks/fanin_reduce: at realistic fan-in pool
        sizes, BM25 scores for genuine same-topic paraphrases of short technical
        claims cluster well below the 0.6+ that near-byte-identical text scores."""
        return float(self.values.get("retrieval", {}).get("reduce_fanin_similarity_threshold", 0.4))

    @property
    def reduce_fanin_contradict_floor(self) -> float:
        return float(self.values.get("retrieval", {}).get("reduce_fanin_contradict_floor", 0.15))

    @property
    def reduce_fanin_overfetch(self) -> int:
        """Multiplier applied to chunk_cap when reduce_fanin_enabled, so the
        reducer sees a wide-enough pool to actually dedup a high-fanout burst
        before the normal chunk_cap/MMR/budget-fit trim runs on its output."""
        return max(1, int(self.values.get("retrieval", {}).get("reduce_fanin_overfetch", 8)))

    @property
    def reputation_gain(self) -> float:
        return float(self.values.get("reputation", {}).get("gain", 4.0))

    @property
    def reputation_forget(self) -> float:
        return float(self.values.get("reputation", {}).get("forget", 0.99))

    @property
    def reputation_confidence_k(self) -> int:
        return int(self.values.get("reputation", {}).get("confidence_k", 20))

    @property
    def context_token_budget(self) -> int:
        return int(self.values.get("budget", {}).get("context_token_budget", 840))

    @property
    def max_tokens_per_call(self) -> int:
        return int(self.values.get("budget", {}).get("max_tokens_per_call", 4000))

    @property
    def chunk_cap_default(self) -> int:
        return int(self.values.get("budget", {}).get("chunk_cap_default", 4))

    @property
    def chunk_cap_high(self) -> int:
        return int(self.values.get("budget", {}).get("chunk_cap_high", 3))

    @property
    def chunk_cap_critical(self) -> int:
        return int(self.values.get("budget", {}).get("chunk_cap_critical", 2))

    @property
    def recent_slot_budget(self) -> int:
        return int(self.values.get("budget", {}).get("recent_slot_budget", 2))

    @property
    def whisper_cap_default(self) -> int:
        return int(self.values.get("budget", {}).get("whisper_cap_default", 3))

    @property
    def whisper_cap_high(self) -> int:
        return int(self.values.get("budget", {}).get("whisper_cap_high", 2))

    @property
    def whisper_cap_critical(self) -> int:
        return int(self.values.get("budget", {}).get("whisper_cap_critical", 1))

    @property
    def pipeline_budget_usd(self) -> float | None:
        """CAP-E2: per-pipeline $ spend ceiling. None (default) disables the governor."""
        val = self.values.get("budget", {}).get("pipeline_budget_usd")
        return None if val is None else float(val)

    @property
    def budget_warn_fraction(self) -> float:
        return float(self.values.get("budget", {}).get("budget_warn_fraction", 0.8))

    @property
    def budget_enforcement(self) -> str:
        """CAP-E2 enforcement mode: 'off' | 'warn' | 'block'. Falls back to 'warn' for unknown values."""
        val = str(self.values.get("budget", {}).get("budget_enforcement", "warn"))
        return val if val in {"off", "warn", "block"} else "warn"

    @property
    def adaptive_budget_enabled(self) -> bool:
        """CAP-C6: whether ncp_get_context adapts the token budget to turn difficulty."""
        return bool(self.values.get("budget", {}).get("adaptive_budget_enabled", True))

    @property
    def adaptive_budget_floor_tokens(self) -> int:
        return int(self.values.get("budget", {}).get("adaptive_budget_floor_tokens", 300))

    @property
    def adaptive_budget_ceiling_tokens(self) -> int:
        return int(self.values.get("budget", {}).get("adaptive_budget_ceiling_tokens", 2000))

    @property
    def protect_unproven_slots(self) -> bool:
        """R7: adaptive budget never shrinks slots without a success outcome."""
        return bool(self.values.get("budget", {}).get("protect_unproven_slots", True))

    @property
    def unproven_max_turns(self) -> int:
        """Slot age (turns) after which unproven-slot protection stops applying."""
        try:
            return max(0, int(self.values.get("budget", {}).get("unproven_max_turns", 5)))
        except (TypeError, ValueError):
            return 5

    @property
    def adaptive_allow_expand(self) -> bool:
        """Whether adaptive budget may exceed ``context_token_budget``."""
        return bool(self.values.get("budget", {}).get("adaptive_allow_expand", False))

    @property
    def tier_hints_enabled(self) -> bool:
        """CAP-E3: whether ncp_get_context emits the advisory tier_hint/complexity_signal fields."""
        return bool(self.values.get("tiering", {}).get("tier_hints_enabled", True))

    @property
    def drift_computed_enabled(self) -> bool:
        """CAP-T5: whether ncp_get_context overrides drift_score with a computed value."""
        return bool(self.values.get("drift", {}).get("drift_computed_enabled", False))

    @property
    def drift_window_turns(self) -> int:
        """CAP-T5: sliding-window size (in turns) computed drift considers."""
        return max(1, int(self.values.get("drift", {}).get("drift_window_turns", 5)))

    @property
    def drift_use_embeddings(self) -> bool:
        """CAP-T5: whether computed drift blends in local-embedding cosine distance."""
        return bool(self.values.get("drift", {}).get("drift_use_embeddings", False))

    @property
    def whisper_ttl_default(self) -> int:
        return int(self.values.get("whispers", {}).get("default_ttl_seconds", 1800))

    @property
    def notify_enabled(self) -> bool:
        return bool(self.values.get("notify", {}).get("enabled", True))

    @property
    def notify_backend(self) -> str:
        backend = str(self.values.get("notify", {}).get("backend", "auto")).strip().lower()
        return backend if backend in {"auto", "memory", "redis"} else "auto"

    @property
    def notify_max_subscribers(self) -> int:
        return max(1, int(self.values.get("notify", {}).get("max_subscribers", 64)))

    @property
    def notify_max_wait_seconds(self) -> float:
        return max(0.0, float(self.values.get("notify", {}).get("max_wait_seconds", 60)))

    @property
    def notify_poll_interval_seconds(self) -> float:
        """Configured store re-peek interval: 0 (off) or at least 0.25 seconds."""
        try:
            raw = float(self.values.get("notify", {}).get("poll_interval_seconds", 2.0))
        except (TypeError, ValueError):
            return 2.0
        if raw != raw or raw <= 0:
            return 0.0
        return max(0.25, raw)

    @property
    def tasks_enabled(self) -> bool:
        return bool(self.values.get("tasks", {}).get("enabled", False))

    @property
    def tasks_max_lease_seconds(self) -> float:
        return max(1.0, float(self.values.get("tasks", {}).get("max_lease_seconds", 3600)))

    @property
    def tasks_default_lease_seconds(self) -> float:
        raw = float(self.values.get("tasks", {}).get("default_lease_seconds", 300))
        return min(max(1.0, raw), self.tasks_max_lease_seconds)

    @property
    def tasks_default_max_attempts(self) -> int:
        return max(1, int(self.values.get("tasks", {}).get("default_max_attempts", 3)))

    @property
    def tasks_stale_open_seconds(self) -> float:
        return max(0.0, float(self.values.get("tasks", {}).get("stale_open_seconds", 1800)))

    @property
    def whisper_min_author_reputation(self) -> float:
        return float(self.values.get("whispers", {}).get("min_author_reputation", 0.0))

    @property
    def dissent_min_author_reputation(self) -> float:
        """CAP-T5: reputation floor (Beta posterior mean) below which record_dissent()
        dedup-records the attempt but does not increment dissent_count. 0.0 (default) = off."""
        return float(self.values.get("whispers", {}).get("dissent_min_author_reputation", 0.0))

    @property
    def embedding_enabled(self) -> bool:
        return bool(self.values.get("embedding", {}).get("enabled", False))

    @property
    def embedding_provider(self) -> str:
        return str(self.values.get("embedding", {}).get("provider", "local"))

    @property
    def embedding_model(self) -> str:
        return str(self.values.get("embedding", {}).get("model", "BAAI/bge-small-en-v1.5"))

    @property
    def distillation_enabled(self) -> bool:
        return bool(self.values.get("distillation", {}).get("enabled", True))

    @property
    def distillation_min_chunk_tokens(self) -> int:
        return int(self.values.get("distillation", {}).get("min_chunk_tokens", 120))

    @property
    def server_auth_token(self) -> str | None:
        val = self.values.get("server", {}).get("auth_token")
        return str(val) if val else None

    @property
    def principals_config(self) -> Any:
        """Raw ``[principals]`` value; parsed and validated by ``ncp.principals.load_principals``."""
        return self.values.get("principals", {})

    @property
    def pipeline_max_working_chunks(self) -> int:
        """Per-pipeline working-zone cap that triggers hard GC (``[pipeline]``)."""
        return max(1, int(self.values.get("pipeline", {}).get("max_working_chunks", 500)))

    @property
    def pipeline_gc_threshold(self) -> int:
        """Working-zone size hard GC evicts down to; clamped to ``[0, max_working_chunks]``."""
        raw = int(self.values.get("pipeline", {}).get("gc_threshold", 400))
        return min(max(0, raw), self.pipeline_max_working_chunks)

    @property
    def retention_max_working_chunks_per_pipeline(self) -> int:
        return int(self.values.get("retention", {}).get("max_working_chunks_per_pipeline", 0))

    @property
    def dedup_scan_limit(self) -> int:
        """Bound on write()'s duplicate-detection candidate scan (see DEFAULT_CONFIG['retention'])."""
        return max(0, int(self.values.get("retention", {}).get("dedup_scan_limit", 200)))

    @property
    def memoization_enabled(self) -> bool:
        return bool(self.values.get("memoization", {}).get("enabled", False))

    @property
    def memoization_max_age_hours(self) -> int:
        return int(self.values.get("memoization", {}).get("max_age_hours", 24))

    @property
    def memoization_min_outcome(self) -> float:
        return float(self.values.get("memoization", {}).get("min_outcome", 0.0))

    @property
    def memoization_allow_unverified(self) -> bool:
        return bool(self.values.get("memoization", {}).get("allow_unverified", False))

    @property
    def memoization_similarity_threshold(self) -> float:
        return float(self.values.get("memoization", {}).get("similarity_threshold", 0.95))

    @property
    def decisions_enabled(self) -> bool:
        return bool(self.values.get("decisions", {}).get("enabled", True))

    @property
    def decisions_escalate_min_confidence(self) -> float:
        return float(self.values.get("decisions", {}).get("escalate_min_confidence", 0.55))

    @property
    def decisions_precedent_min_confidence(self) -> float:
        return float(self.values.get("decisions", {}).get("precedent_min_confidence", 0.60))

    @property
    def decisions_surface_joint_confidence(self) -> bool:
        return bool(self.values.get("decisions", {}).get("surface_joint_confidence", False))

    @property
    def decisions_dual_write_chunks(self) -> bool:
        return bool(self.values.get("decisions", {}).get("dual_write_chunks", False))

    @property
    def decisions_strict_registered_schemas(self) -> bool:
        return bool(self.values.get("decisions", {}).get("strict_registered_schemas", False))

    @property
    def decisions_max_evidence(self) -> int:
        return max(1, int(self.values.get("decisions", {}).get("max_evidence", 12)))

    @property
    def decision_schemas(self) -> dict[str, Any]:
        """Inline registry entries from [decision_schemas], keyed by schema_id."""
        raw = self.values.get("decision_schemas", {})
        return dict(raw) if isinstance(raw, dict) else {}

    @property
    def calibration_self_report_weight(self) -> float:
        """``[calibration].self_report_weight`` clamped to [0, 1]; invalid -> 1.0."""
        raw = self.values.get("calibration", {}).get("self_report_weight", 1.0)
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            return 1.0
        return min(1.0, max(0.0, float(raw)))

    @property
    def calibration_auto_on_outcome(self) -> bool:
        return bool(self.values.get("calibration", {}).get("auto_on_outcome", True))

    @property
    def calibration_auto_outcome_step(self) -> float:
        """``[calibration].auto_outcome_step`` clamped to (0, 1]; invalid -> 0.1."""
        raw = self.values.get("calibration", {}).get("auto_outcome_step", 0.1)
        if isinstance(raw, bool) or not isinstance(raw, (int, float)) or not raw > 0:
            return 0.1
        return min(1.0, float(raw))

    @property
    def calibration_auto_min_interval_seconds(self) -> float:
        raw = self.values.get("calibration", {}).get("auto_min_interval_seconds", 60)
        if isinstance(raw, bool) or not isinstance(raw, (int, float)) or raw < 0:
            return 60.0
        return float(raw)

    @property
    def skill_cache_default_trust(self) -> float:
        return float(self.values.get("skill_cache", {}).get("default_trust", 0.60))

    @property
    def skill_cache_default_expiry_days(self) -> int:
        return int(self.values.get("skill_cache", {}).get("default_expiry_days", 30))

    @property
    def skill_cache_window_chars(self) -> int:
        return int(self.values.get("skill_cache", {}).get("window_chars", 1800))

    @property
    def skill_cache_enabled(self) -> bool:
        return bool(self.values.get("skill_cache", {}).get("enabled", False))

    @property
    def tool_profile(self) -> str:
        profile = str(self.values.get("tools", {}).get("profile", "standard")).lower()
        return profile if profile in {"minimal", "core", "standard", "full"} else "standard"

    @property
    def turn_result_full_max_chars(self) -> int:
        """``[turns].result_full_max_chars``: cap on a stored turn's result_full."""
        value = self.values.get("turns", {}).get("result_full_max_chars", 8000)
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError("[turns].result_full_max_chars must be a positive integer")
        return value

    @property
    def tool_compact_default(self) -> bool:
        """Default model-facing diagnostics; callers may request full detail."""
        value = self.values.get("tools", {}).get("compact_default", True)
        if not isinstance(value, bool):
            raise ValueError("[tools].compact_default must be a boolean")
        return value

    @property
    def require_signatures(self) -> bool:
        return bool(self.values.get("identity", {}).get("require_signatures", False))

    @property
    def require_routing_signatures(self) -> bool:
        """Require valid v2 signatures for all MCP whisper emissions."""
        value = self.values.get("identity", {}).get("require_routing_signatures", False)
        if not isinstance(value, bool):
            raise ValueError("[identity].require_routing_signatures must be a boolean")
        return value

    @property
    def require_grounded_high_trust(self) -> bool:
        """CAP-T2: whether ncp_write_memory demotes ungrounded tool_result/user_verified claims."""
        return bool(self.values.get("identity", {}).get("require_grounded_high_trust", False))

    @property
    def handoff_require_verified(self) -> bool:
        return bool(self.values.get("handoff", {}).get("require_verified", False))

    @property
    def infer_edges(self) -> bool:
        """CAP-C7/WI-P2: whether write() infers `refines` edges from recent content. Off by default."""
        return bool(self.values.get("graph", {}).get("infer_edges", False))

    @property
    def infer_similarity_threshold(self) -> float:
        return float(self.values.get("graph", {}).get("infer_similarity_threshold", 0.6))

    @property
    def infer_scan_limit(self) -> int:
        return max(0, int(self.values.get("graph", {}).get("infer_scan_limit", 50)))

    @property
    def infer_max_edges(self) -> int:
        return max(0, int(self.values.get("graph", {}).get("infer_max_edges", 3)))

    @property
    def refine_min_failed_outcomes(self) -> int:
        return max(1, int(self.values.get("refine", {}).get("min_failed_outcomes", 3)))

    @property
    def refine_max_bullets(self) -> int:
        return max(1, int(self.values.get("refine", {}).get("max_bullets", 5)))

    @property
    def refine_promote_trust(self) -> float:
        return float(self.values.get("refine", {}).get("promote_trust", 0.80))

    @property
    def refine_gate_ratio(self) -> float:
        return float(self.values.get("refine", {}).get("gate_ratio", 0.9))

    @property
    def refine_min_trial_outcomes(self) -> int:
        return max(1, int(self.values.get("refine", {}).get("min_trial_outcomes", 5)))

    @property
    def refine_min_anchor_outcomes(self) -> int:
        return max(1, int(self.values.get("refine", {}).get("min_anchor_outcomes", 5)))

    @property
    def refine_gate_split(self) -> str:
        value = str(self.values.get("refine", {}).get("gate_split", "auto")).strip().lower()
        if value not in ("auto", "holdout", "all"):
            raise ValueError(f"[refine].gate_split must be auto, holdout or all; got {value!r}")
        return value

    @property
    def improvement_warn_chars(self) -> int:
        return max(1, int(self.values.get("improvement", {}).get("warn_chars", 8000)))


def load_config(
    path: str | Path | None = None,
    *,
    cwd: str | Path | None = None,
    env: dict[str, str] | None = None,
) -> NCPConfig:
    """Load config from defaults, TOML, and environment overrides."""

    runtime_env = os.environ if env is None else env
    current_dir = Path.cwd() if cwd is None else Path(cwd)
    project_root = find_project_root(current_dir)
    config_path = Path(path) if path is not None else project_root / ".ncp" / "config.toml"
    file_values: dict[str, Any] = {}
    if config_path.exists():
        with config_path.open("rb") as handle:
            file_values = tomllib.load(handle)
    return config_from_values(file_values, project_root=project_root, env=runtime_env)


def config_from_values(
    file_values: dict[str, Any], *, project_root: Path, env: Mapping[str, str] | None = None,
) -> NCPConfig:
    """The configuration that a file with ``file_values`` would give. Reads and writes no file."""

    runtime_env = dict(os.environ if env is None else env)
    values = _deep_copy(DEFAULT_CONFIG)
    _deep_merge(values, _deep_copy(file_values))

    _apply_env_overrides(values, runtime_env)
    sources = apply_profile(values, file_values, runtime_env)
    store_type = str(values["store"]["type"])
    if store_type == "redis":
        raise NotImplementedError(
            f"Store type '{store_type}' is accepted for forward compatibility but not implemented in V1."
        )
    if store_type not in {"sqlite", "pgvector"}:
        raise ValueError(f"Unsupported store type: {store_type}")

    if not Path(str(values["store"]["path"])).is_absolute():
        values["store"]["path"] = str(project_root / str(values["store"]["path"]))

    ontology_values = values.get("ontology")
    if isinstance(ontology_values, dict) and isinstance(ontology_values.get("pack_paths"), list):
        ontology_values["pack_paths"] = [
            str(item) if Path(str(item)).is_absolute() else str(project_root / str(item))
            for item in ontology_values["pack_paths"]
        ]

    config = NCPConfig(values=values, project_root=project_root, sources=sources)
    if "ontology" in values:
        config.ontology  # Validate an explicitly configured ontology section at startup.
    if "knowledge" in values:
        config.knowledge  # A half-configured [knowledge] must not start as if it were off.
    if "intelligence" in values:
        config.intelligence
    if "lifecycle" in values:
        config.lifecycle
    if "policy" in values and config.policy.enabled and not (
            config.intelligence.workspace_id.strip() and config.intelligence.project_id.strip()):
        raise ValueError("[policy] needs workspace_id and project_id in [intelligence]")
    return config


def find_project_root(start: str | Path) -> Path:
    """Find the nearest initialized NCP or Git project root."""

    current = Path(start).resolve()
    for candidate in [current, *current.parents]:
        if (candidate / ".ncp" / "config.toml").is_file() or (candidate / ".git").exists():
            return candidate
    return current


def _apply_env_overrides(values: dict[str, Any], env: dict[str, str]) -> None:
    if "NCP_STORE_PATH" in env:
        values["store"]["path"] = env["NCP_STORE_PATH"]
    if env.get("NCP_ONTOLOGY_PACK_PATHS"):
        values.setdefault("ontology", {})["pack_paths"] = [
            item for item in env["NCP_ONTOLOGY_PACK_PATHS"].split(os.pathsep) if item
        ]
    if "NCP_LOG_LEVEL" in env:
        values["observability"]["log_level"] = env["NCP_LOG_LEVEL"]
    if "NCP_STORE_TYPE" in env:
        values["store"]["type"] = env["NCP_STORE_TYPE"]
    if "NCP_TOOL_PROFILE" in env:
        values["tools"]["profile"] = env["NCP_TOOL_PROFILE"]
    if "NCP_HANDOFF_REQUIRE_VERIFIED" in env:
        val = env["NCP_HANDOFF_REQUIRE_VERIFIED"].lower()
        values["handoff"]["require_verified"] = val in {"true", "1", "yes"}
    if "NCP_REDIS_URL" in env:
        values["redis"]["url"] = env["NCP_REDIS_URL"]
    if "NCP_REDIS_STREAM" in env:
        values["redis"]["stream"] = env["NCP_REDIS_STREAM"]
    if "NCP_PGVECTOR_DSN" in env:
        values["pgvector"]["dsn"] = env["NCP_PGVECTOR_DSN"]
    if "NCP_PGVECTOR_SCHEMA" in env:
        values["pgvector"]["schema"] = env["NCP_PGVECTOR_SCHEMA"]
    if "NCP_PGVECTOR_TABLE_PREFIX" in env:
        values["pgvector"]["table_prefix"] = env["NCP_PGVECTOR_TABLE_PREFIX"]
    if "NCP_RERANK_ENABLED" in env:
        val = env["NCP_RERANK_ENABLED"].lower()
        values["retrieval"]["rerank_enabled"] = val in {"true", "1", "yes"}
    if "NCP_RERANK_PROVIDER" in env:
        values["retrieval"]["rerank_provider"] = env["NCP_RERANK_PROVIDER"]
    if "NCP_RERANK_MODEL" in env:
        values["retrieval"]["rerank_model"] = env["NCP_RERANK_MODEL"]
    if "NCP_EMBEDDING_ENABLED" in env:
        val = env["NCP_EMBEDDING_ENABLED"].lower()
        values["embedding"]["enabled"] = val in {"true", "1", "yes"}
    if "NCP_EMBEDDING_PROVIDER" in env:
        values["embedding"]["provider"] = env["NCP_EMBEDDING_PROVIDER"]
    if "NCP_EMBEDDING_MODEL" in env:
        values["embedding"]["model"] = env["NCP_EMBEDDING_MODEL"]
    if "NCP_DISTILLATION_ENABLED" in env:
        val = env["NCP_DISTILLATION_ENABLED"].lower()
        values["distillation"]["enabled"] = val in {"true", "1", "yes"}
    if "NCP_DISTILLATION_MIN_CHUNK_TOKENS" in env:
        values["distillation"]["min_chunk_tokens"] = int(env["NCP_DISTILLATION_MIN_CHUNK_TOKENS"])
    if "NCP_GENERATION_PENALTY_BASE" in env:
        values["retrieval"]["generation_penalty_base"] = float(env["NCP_GENERATION_PENALTY_BASE"])
    if "NCP_EDGE_EXPANSION" in env:
        val = env["NCP_EDGE_EXPANSION"].lower()
        values["retrieval"]["edge_expansion"] = val in {"true", "1", "yes"}
    if "NCP_EDGE_MAX_HOPS" in env:
        values["retrieval"]["edge_max_hops"] = int(env["NCP_EDGE_MAX_HOPS"])
    if "NCP_EDGE_EXPANSION_TYPES" in env:
        values["retrieval"]["edge_expansion_types"] = [
            item.strip() for item in env["NCP_EDGE_EXPANSION_TYPES"].split(",") if item.strip()
        ]
    if "NCP_PROPAGATION_MAX_HOPS" in env:
        values["retrieval"]["propagation_max_hops"] = int(env["NCP_PROPAGATION_MAX_HOPS"])
    if "NCP_TRUST_PROPAGATION_FACTOR" in env:
        values["retrieval"]["trust_propagation_factor"] = float(env["NCP_TRUST_PROPAGATION_FACTOR"])
    if "NCP_DISSENT_WEIGHT" in env:
        values["retrieval"]["dissent_weight"] = float(env["NCP_DISSENT_WEIGHT"])
    if "NCP_DIVERSITY_LAMBDA" in env:
        values["retrieval"]["diversity_lambda"] = float(env["NCP_DIVERSITY_LAMBDA"])
    if "NCP_REDUCE_FANIN_ENABLED" in env:
        val = env["NCP_REDUCE_FANIN_ENABLED"].lower()
        values["retrieval"]["reduce_fanin_enabled"] = val in {"true", "1", "yes"}
    if "NCP_REDUCE_FANIN_MIN_CLUSTER" in env:
        values["retrieval"]["reduce_fanin_min_cluster"] = int(env["NCP_REDUCE_FANIN_MIN_CLUSTER"])
    if "NCP_REDUCE_FANIN_SIMILARITY_THRESHOLD" in env:
        values["retrieval"]["reduce_fanin_similarity_threshold"] = float(
            env["NCP_REDUCE_FANIN_SIMILARITY_THRESHOLD"]
        )
    if "NCP_REDUCE_FANIN_CONTRADICT_FLOOR" in env:
        values["retrieval"]["reduce_fanin_contradict_floor"] = float(env["NCP_REDUCE_FANIN_CONTRADICT_FLOOR"])
    if "NCP_REDUCE_FANIN_OVERFETCH" in env:
        values["retrieval"]["reduce_fanin_overfetch"] = int(env["NCP_REDUCE_FANIN_OVERFETCH"])
    if "NCP_REPUTATION_GAIN" in env:
        values["reputation"]["gain"] = float(env["NCP_REPUTATION_GAIN"])
    if "NCP_REPUTATION_FORGET" in env:
        values["reputation"]["forget"] = float(env["NCP_REPUTATION_FORGET"])
    if "NCP_REPUTATION_CONFIDENCE_K" in env:
        values["reputation"]["confidence_k"] = int(env["NCP_REPUTATION_CONFIDENCE_K"])
    if "NCP_AUTH_TOKEN" in env:
        values["server"]["auth_token"] = env["NCP_AUTH_TOKEN"]
    if "NCP_PIPELINE_BUDGET_USD" in env:
        raw_budget = env["NCP_PIPELINE_BUDGET_USD"]
        values["budget"]["pipeline_budget_usd"] = None if raw_budget == "" else float(raw_budget)
    if "NCP_BUDGET_WARN_FRACTION" in env:
        values["budget"]["budget_warn_fraction"] = float(env["NCP_BUDGET_WARN_FRACTION"])
    if "NCP_BUDGET_ENFORCEMENT" in env:
        values["budget"]["budget_enforcement"] = env["NCP_BUDGET_ENFORCEMENT"]
    if "NCP_TIER_HINTS_ENABLED" in env:
        val = env["NCP_TIER_HINTS_ENABLED"].lower()
        values["tiering"]["tier_hints_enabled"] = val in {"true", "1", "yes"}
    if "NCP_ADAPTIVE_BUDGET_ENABLED" in env:
        val = env["NCP_ADAPTIVE_BUDGET_ENABLED"].lower()
        values["budget"]["adaptive_budget_enabled"] = val in {"true", "1", "yes"}
    if "NCP_ADAPTIVE_BUDGET_FLOOR_TOKENS" in env:
        values["budget"]["adaptive_budget_floor_tokens"] = int(env["NCP_ADAPTIVE_BUDGET_FLOOR_TOKENS"])
    if "NCP_ADAPTIVE_BUDGET_CEILING_TOKENS" in env:
        values["budget"]["adaptive_budget_ceiling_tokens"] = int(env["NCP_ADAPTIVE_BUDGET_CEILING_TOKENS"])
    if "NCP_ADAPTIVE_ALLOW_EXPAND" in env:
        val = env["NCP_ADAPTIVE_ALLOW_EXPAND"].lower()
        values["budget"]["adaptive_allow_expand"] = val in {"true", "1", "yes"}
    if "NCP_DRIFT_COMPUTED_ENABLED" in env:
        val = env["NCP_DRIFT_COMPUTED_ENABLED"].lower()
        values["drift"]["drift_computed_enabled"] = val in {"true", "1", "yes"}
    if "NCP_DRIFT_WINDOW_TURNS" in env:
        values["drift"]["drift_window_turns"] = int(env["NCP_DRIFT_WINDOW_TURNS"])
    if "NCP_DRIFT_USE_EMBEDDINGS" in env:
        val = env["NCP_DRIFT_USE_EMBEDDINGS"].lower()
        values["drift"]["drift_use_embeddings"] = val in {"true", "1", "yes"}
    if "NCP_INFER_EDGES" in env:
        val = env["NCP_INFER_EDGES"].lower()
        values["graph"]["infer_edges"] = val in {"true", "1", "yes"}
    if "NCP_INFER_SIMILARITY_THRESHOLD" in env:
        values["graph"]["infer_similarity_threshold"] = float(env["NCP_INFER_SIMILARITY_THRESHOLD"])
    if "NCP_INFER_SCAN_LIMIT" in env:
        values["graph"]["infer_scan_limit"] = int(env["NCP_INFER_SCAN_LIMIT"])
    if "NCP_INFER_MAX_EDGES" in env:
        values["graph"]["infer_max_edges"] = int(env["NCP_INFER_MAX_EDGES"])
    if "NCP_DEDUP_SCAN_LIMIT" in env:
        values["retention"]["dedup_scan_limit"] = int(env["NCP_DEDUP_SCAN_LIMIT"])


def _deep_merge(target: dict[str, Any], updates: dict[str, Any]) -> None:
    for key, value in updates.items():
        if isinstance(value, dict) and isinstance(target.get(key), dict):
            _deep_merge(target[key], value)
        else:
            target[key] = value


def _deep_copy(value: dict[str, Any]) -> dict[str, Any]:
    copied: dict[str, Any] = {}
    for key, item in value.items():
        copied[key] = _deep_copy(item) if isinstance(item, dict) else item
    return copied
