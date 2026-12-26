"""10 / Collective blind spots.

Evaluates explicit or ontology-expanded versioned checklists against
authorized evidence with exact scoped-key matching and strict precedence:
1. Incomplete search / traversal -> ``unknown``
2. Complete search with no match -> ``missing``
3. Active conflicts -> ``contested``
4. Freshness / expiry -> ``stale``
5. Verification & independent root count -> ``unverified`` vs ``verified``

An empty checklist yields ``assessed=False`` and ``coverage_ratio=None`` (never
a perfect score). Changing a checklist version changes ``report_key``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from ncp.insights.consensus import assess_support
from ncp.insights.models import (
    InsightScope,
    Observation,
    PolicyContextError,
    Snapshot,
    SnapshotValidationError,
    ensure_nonnegative,
    ensure_scoped_id,
    ensure_utc_datetime,
    parse_scope_context,
)
from ncp.insights.snapshot import ImmutableRecordStore, recheck_access_before_export

SeverityLevel = Literal["low", "medium", "high", "critical"]


class RequirementSpec(BaseModel):
    """Explicit requirement with exact scoped key, freshness, min roots, and severity."""

    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    key: str
    scope_id: str
    freshness_seconds: float | None = None
    min_roots: int = Field(default=1, ge=1)
    severity: SeverityLevel = "medium"
    require_verified: bool = True
    description: str = ""

    @field_validator("key", "scope_id")
    @classmethod
    def _validate_ids(cls, value: str, info: object) -> str:
        return ensure_scoped_id(value, getattr(info, "field_name", "id"))

    @field_validator("freshness_seconds")
    @classmethod
    def _validate_freshness(cls, value: float | None) -> float | None:
        if value is None:
            return None
        return ensure_nonnegative(value, "freshness_seconds")

    @property
    def scoped_key(self) -> str:
        return f"{self.scope_id}:{self.key}"


class Checklist(BaseModel):
    """Versioned domain checklist of requirements."""

    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    checklist_id: str
    version: str
    domain: str = "general"
    requirements: tuple[RequirementSpec, ...] = ()
    search_complete: bool = True

    @field_validator("checklist_id", "version", "domain")
    @classmethod
    def _validate_ids(cls, value: str, info: object) -> str:
        return ensure_scoped_id(value, getattr(info, "field_name", "id"))


@dataclass(frozen=True, slots=True)
class AuthorizedEvidence:
    """Policy-scoped bundle of authorized evidence observations."""

    scope: InsightScope
    observations: tuple[Observation, ...]
    search_complete: bool = True
    store: Any | None = None


@dataclass(frozen=True, slots=True)
class CoverageFinding:
    """Outcome for one requirement in the coverage report (no raw text)."""

    key: str
    scope_id: str
    status: str
    severity: SeverityLevel
    min_roots: int
    independent_count: int
    root_ids: tuple[str, ...]
    evidence_ids: tuple[str, ...]
    reasons: tuple[str, ...]
    observed_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "scope_id": self.scope_id,
            "status": self.status,
            "severity": self.severity,
            "min_roots": self.min_roots,
            "independent_count": self.independent_count,
            "root_ids": list(self.root_ids),
            "evidence_ids": list(self.evidence_ids),
            "reasons": list(self.reasons),
            "observed_at": self.observed_at,
        }


@dataclass(frozen=True, slots=True)
class CoverageResult:
    """Result of ``coverage(requirements, authorized_evidence, as_of)``."""

    verified: tuple[CoverageFinding, ...]
    contested: tuple[CoverageFinding, ...]
    stale: tuple[CoverageFinding, ...]
    unverified: tuple[CoverageFinding, ...]
    missing: tuple[CoverageFinding, ...]
    unknown: tuple[CoverageFinding, ...]
    report_key: str
    checklist_id: str
    checklist_version: str
    assessed: bool
    coverage_ratio: float | None
    search_complete: bool
    as_of: str
    scope_id: str
    policy_revision: str
    reasons: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "report_key": self.report_key,
            "checklist_id": self.checklist_id,
            "checklist_version": self.checklist_version,
            "assessed": self.assessed,
            "coverage_ratio": self.coverage_ratio,
            "search_complete": self.search_complete,
            "as_of": self.as_of,
            "scope_id": self.scope_id,
            "policy_revision": self.policy_revision,
            "reasons": list(self.reasons),
            "verified": [f.to_dict() for f in self.verified],
            "contested": [f.to_dict() for f in self.contested],
            "stale": [f.to_dict() for f in self.stale],
            "unverified": [f.to_dict() for f in self.unverified],
            "missing": [f.to_dict() for f in self.missing],
            "unknown": [f.to_dict() for f in self.unknown],
        }


# Default relation-type -> requirement suffix expansion for ontology paths
_DEFAULT_RELATION_CHECKS: dict[str, tuple[tuple[str, SeverityLevel, float], ...]] = {
    "EXPOSES": (("api_compatibility", "high", 86400.0),),
    "DEPENDS_ON": (("idempotency", "high", 86400.0), ("rollback", "critical", 86400.0)),
    "PRODUCES": (("schema_compatibility", "high", 86400.0), ("partition_balance", "medium", 43200.0)),
    "CONSUMES": (("consumer_lag_budget", "medium", 43200.0), ("idempotency", "high", 86400.0)),
    "WRITES": (("rollback", "critical", 86400.0),),
    "READS": (("read_consistency", "medium", 86400.0),),
}


def expand_checklist_from_ontology(
    ontology_query_result: Mapping[str, Any] | Sequence[Mapping[str, Any]],
    *,
    checklist_id: str,
    version: str,
    domain: str,
    scope_id: str,
    relation_checks: Mapping[str, Sequence[tuple[str, SeverityLevel, float]]] | None = None,
    min_roots: int = 1,
) -> Checklist:
    """Expand a versioned domain checklist from authorized ontology paths.

    Accepts either the JSON dict returned by ``OntologyFacade.query(...)`` or a
    sequence of authorized path objects ``{"nodes": ..., "relations": [...]}``.
    If the ontology query indicates incomplete resolution/truncation/failure,
    ``Checklist.search_complete`` is marked ``False``.
    """
    checks_map = relation_checks or _DEFAULT_RELATION_CHECKS
    search_complete = True
    if isinstance(ontology_query_result, Mapping):
        if not ontology_query_result.get("ok", True) or ontology_query_result.get("resolved") is False:
            search_complete = False
        warnings = ontology_query_result.get("warnings") or ()
        if any("clamped" in str(w) or "forced" in str(w) for w in warnings):
            search_complete = False
        paths = ontology_query_result.get("paths") or ()
    else:
        paths = ontology_query_result

    seen_keys: set[tuple[str, str]] = set()
    reqs: list[RequirementSpec] = []

    for path in paths:
        for rel in path.get("relations", ()):
            status = str(rel.get("status", "verified"))
            if status == "revoked":
                continue
            if status != "verified":
                search_complete = False
            rel_type = str(rel.get("relation_type", ""))
            for suffix, severity, freshness in checks_map.get(rel_type, ()):
                key = f"{domain}.{suffix}"
                if (scope_id, key) in seen_keys:
                    continue
                seen_keys.add((scope_id, key))
                reqs.append(
                    RequirementSpec(
                        key=key,
                        scope_id=scope_id,
                        freshness_seconds=freshness,
                        min_roots=min_roots,
                        severity=severity,
                        require_verified=True,
                        description=f"Expanded from authorized {rel_type} ontology relation",
                    )
                )

    return Checklist(
        checklist_id=checklist_id,
        version=version,
        domain=domain,
        requirements=tuple(sorted(reqs, key=lambda r: (r.scope_id, r.key))),
        search_complete=search_complete,
    )


def _compute_report_key(
    *,
    scope: InsightScope,
    checklist_id: str,
    checklist_version: str,
    requirements: Sequence[RequirementSpec],
    as_of: datetime,
) -> str:
    payload = {
        "scope_id": scope.scope_id,
        "policy_revision": scope.policy_revision,
        "boundary_hash": scope.boundary_hash,
        "checklist_id": checklist_id,
        "checklist_version": checklist_version,
        "requirements": [r.model_dump(mode="json") for r in sorted(requirements, key=lambda x: x.scoped_key)],
        "as_of": as_of.isoformat(),
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()[:24]


def _normalize_checklist(
    requirements: Checklist | Sequence[RequirementSpec | Mapping[str, Any]],
    *,
    checklist_id: str,
    checklist_version: str,
) -> tuple[str, str, tuple[RequirementSpec, ...], bool]:
    if isinstance(requirements, Checklist):
        return (
            requirements.checklist_id,
            requirements.version,
            requirements.requirements,
            requirements.search_complete,
        )
    parsed: list[RequirementSpec] = []
    for item in requirements:
        if isinstance(item, RequirementSpec):
            parsed.append(item)
        elif isinstance(item, Mapping):
            parsed.append(RequirementSpec.model_validate(item))
        else:
            raise SnapshotValidationError(f"Unsupported requirement entry: {type(item).__name__}")
    return checklist_id, checklist_version, tuple(parsed), True


def _resolve_evidence(
    authorized_evidence: Snapshot | AuthorizedEvidence | Sequence[Observation],
    *,
    scope: InsightScope | Mapping[str, Any] | None,
    search_complete: bool | None,
    store: Any | None,
) -> tuple[InsightScope, tuple[Observation, ...], bool, Any | None]:
    if isinstance(authorized_evidence, Snapshot):
        resolved_scope = authorized_evidence.insight_scope()
        complete = authorized_evidence.search_complete if search_complete is None else search_complete
        return resolved_scope, authorized_evidence.observations, complete, store
    if isinstance(authorized_evidence, AuthorizedEvidence):
        complete = authorized_evidence.search_complete if search_complete is None else search_complete
        return (
            authorized_evidence.scope,
            authorized_evidence.observations,
            complete,
            store or authorized_evidence.store,
        )
    if scope is None:
        raise PolicyContextError(
            "Missing policy context: coverage requires a Snapshot, AuthorizedEvidence, or explicit scope"
        )
    resolved_scope = parse_scope_context(scope)
    complete = True if search_complete is None else search_complete
    return resolved_scope, tuple(authorized_evidence), complete, store


def coverage(
    requirements: Checklist | Sequence[RequirementSpec | Mapping[str, Any]],
    authorized_evidence: Snapshot | AuthorizedEvidence | Sequence[Observation],
    as_of: datetime | str | float | int,
    *,
    scope: InsightScope | Mapping[str, Any] | None = None,
    checklist_id: str = "explicit",
    checklist_version: str = "1",
    search_complete: bool | None = None,
    store: Any | None = None,
    max_depth: int = 8,
) -> CoverageResult:
    """Assess collective blind spots across explicit or ontology-expanded requirements."""
    as_of_dt = ensure_utc_datetime(as_of, "as_of")
    cid, cver, req_tuple, checklist_search_complete = _normalize_checklist(
        requirements, checklist_id=checklist_id, checklist_version=checklist_version
    )
    resolved_scope, raw_obs, evidence_search_complete, resolved_store = _resolve_evidence(
        authorized_evidence, scope=scope, search_complete=search_complete, store=store
    )
    effective_search_complete = bool(checklist_search_complete and evidence_search_complete)
    report_key = _compute_report_key(
        scope=resolved_scope,
        checklist_id=cid,
        checklist_version=cver,
        requirements=req_tuple,
        as_of=as_of_dt,
    )

    if not req_tuple:
        # An empty checklist yields no assessment, never a perfect score.
        return CoverageResult(
            verified=(),
            contested=(),
            stale=(),
            unverified=(),
            missing=(),
            unknown=(),
            report_key=report_key,
            checklist_id=cid,
            checklist_version=cver,
            assessed=False,
            coverage_ratio=None,
            search_complete=effective_search_complete,
            as_of=as_of_dt.isoformat(),
            scope_id=resolved_scope.scope_id,
            policy_revision=resolved_scope.policy_revision,
            reasons=("empty_checklist",),
        )

    # Filter evidence strictly by authorization scope before matching.
    visible_obs = tuple(
        obs
        for obs in raw_obs
        if resolved_scope.allows(
            pipeline_id=obs.pipeline_id,
            scope=obs.scope,
            base_trust=obs.base_trust,
            verified=obs.verified,
            src=obs.src,
        )
    )
    obs_by_id = {obs.id: obs for obs in visible_obs}
    rec_store = resolved_store or ImmutableRecordStore.from_observations(visible_obs)

    # Index by exact (scope_id, key)
    by_scoped_key: dict[tuple[str, str], list[Observation]] = {}
    for obs in visible_obs:
        if obs.key is None:
            continue
        obs_scope = obs.scope_id or obs.pipeline_id or ""
        by_scoped_key.setdefault((obs_scope, obs.key), []).append(obs)

    verified_list: list[CoverageFinding] = []
    contested_list: list[CoverageFinding] = []
    stale_list: list[CoverageFinding] = []
    unverified_list: list[CoverageFinding] = []
    missing_list: list[CoverageFinding] = []
    unknown_list: list[CoverageFinding] = []

    for req in sorted(req_tuple, key=lambda r: (r.scope_id, r.key)):
        matched = by_scoped_key.get((req.scope_id, req.key), [])
        # Exclude future observations beyond as_of (keep unknown-age observed_at=None for unknown handling)
        in_time = [
            obs for obs in matched if obs.observed_at is None or obs.observed_at <= as_of_dt
        ]
        # Exclude observations superseded by another visible observation observed by as_of
        superseded_ids = {
            obs.id
            for obs in in_time
            if obs.superseded_by
            and obs.superseded_by in obs_by_id
            and (
                obs_by_id[obs.superseded_by].observed_at is None
                or obs_by_id[obs.superseded_by].observed_at <= as_of_dt
            )
        }
        # Quarantined or tombstoned or superseded observations never contribute to coverage.
        active = [
            obs
            for obs in in_time
            if obs.id not in superseded_ids and not obs.tombstoned and not obs.quarantined
        ]

        if not active:
            if not effective_search_complete:
                unknown_list.append(
                    CoverageFinding(
                        key=req.key,
                        scope_id=req.scope_id,
                        status="unknown",
                        severity=req.severity,
                        min_roots=req.min_roots,
                        independent_count=0,
                        root_ids=(),
                        evidence_ids=(),
                        reasons=("incomplete_search",),
                    )
                )
            else:
                missing_list.append(
                    CoverageFinding(
                        key=req.key,
                        scope_id=req.scope_id,
                        status="missing",
                        severity=req.severity,
                        min_roots=req.min_roots,
                        independent_count=0,
                        root_ids=(),
                        evidence_ids=(),
                        reasons=("no_matching_evidence",),
                    )
                )
            continue

        evidence_ids = tuple(sorted(obs.id for obs in active))
        known_times = [obs.observed_at for obs in active if obs.observed_at is not None]
        latest_ts_iso = max(known_times).isoformat() if known_times else None

        # 1. Resolve conflicts FIRST
        has_explicit_contradiction = any(
            bool(obs.contradicted_by) or bool(obs.dissent_from) for obs in active
        )
        active_ids = set(evidence_ids)
        external_dissent = any(
            obs.dissent_from in active_ids
            for obs in visible_obs
            if (obs.observed_at is None or obs.observed_at <= as_of_dt)
            and not obs.tombstoned
            and not obs.quarantined
        )
        distinct_digests = {obs.value_digest for obs in active if obs.value_digest is not None}
        if has_explicit_contradiction or external_dissent or len(distinct_digests) > 1:
            contested_list.append(
                CoverageFinding(
                    key=req.key,
                    scope_id=req.scope_id,
                    status="contested",
                    severity=req.severity,
                    min_roots=req.min_roots,
                    independent_count=0,
                    root_ids=(),
                    evidence_ids=evidence_ids,
                    reasons=("conflicting_evidence",),
                    observed_at=latest_ts_iso,
                )
            )
            continue

        # 2. Check freshness (unknown age -> unknown when freshness_seconds is configured)
        fresh_obs: list[Observation] = []
        unknown_age_obs: list[Observation] = []
        for obs in active:
            if obs.expiry is not None and obs.expiry <= as_of_dt:
                continue
            if obs.valid_to is not None and obs.valid_to <= as_of_dt:
                continue
            if req.freshness_seconds is not None:
                if obs.observed_at is None:
                    unknown_age_obs.append(obs)
                    continue
                age = (as_of_dt - obs.observed_at).total_seconds()
                if age > req.freshness_seconds:
                    continue
            fresh_obs.append(obs)

        if not fresh_obs:
            if unknown_age_obs:
                unknown_list.append(
                    CoverageFinding(
                        key=req.key,
                        scope_id=req.scope_id,
                        status="unknown",
                        severity=req.severity,
                        min_roots=req.min_roots,
                        independent_count=0,
                        root_ids=(),
                        evidence_ids=evidence_ids,
                        reasons=("unknown_observation_age",),
                        observed_at=latest_ts_iso,
                    )
                )
            else:
                stale_list.append(
                    CoverageFinding(
                        key=req.key,
                        scope_id=req.scope_id,
                        status="stale",
                        severity=req.severity,
                        min_roots=req.min_roots,
                        independent_count=0,
                        root_ids=(),
                        evidence_ids=evidence_ids,
                        reasons=("stale_or_expired_evidence",),
                        observed_at=latest_ts_iso,
                    )
                )
            continue

        # 3. Check verification
        if req.require_verified:
            verified_obs = [obs for obs in fresh_obs if obs.verified]
        else:
            verified_obs = list(fresh_obs)

        fresh_known_times = [obs.observed_at for obs in fresh_obs if obs.observed_at is not None]
        fresh_latest_iso = max(fresh_known_times).isoformat() if fresh_known_times else None
        if not verified_obs:
            unverified_list.append(
                CoverageFinding(
                    key=req.key,
                    scope_id=req.scope_id,
                    status="unverified",
                    severity=req.severity,
                    min_roots=req.min_roots,
                    independent_count=0,
                    root_ids=(),
                    evidence_ids=tuple(sorted(obs.id for obs in fresh_obs)),
                    reasons=("unverified_evidence",),
                    observed_at=fresh_latest_iso,
                )
            )
            continue

        # 4. Check independence
        support = assess_support(
            claim_id=f"req:{req.scope_id}:{req.key}",
            supporting_ids=[obs.id for obs in verified_obs],
            scope=resolved_scope,
            store=rec_store,
            observations=visible_obs,
            max_depth=max_depth,
            now=as_of_dt.timestamp(),
        )
        ver_ids = tuple(sorted(obs.id for obs in verified_obs))
        ver_known_times = [obs.observed_at for obs in verified_obs if obs.observed_at is not None]
        ver_latest = max(ver_known_times).isoformat() if ver_known_times else None
        if support.incomplete:
            unknown_list.append(
                CoverageFinding(
                    key=req.key,
                    scope_id=req.scope_id,
                    status="unknown",
                    severity=req.severity,
                    min_roots=req.min_roots,
                    independent_count=support.independent_count,
                    root_ids=support.roots,
                    evidence_ids=ver_ids,
                    reasons=support.reasons,
                    observed_at=ver_latest,
                )
            )
        elif support.independent_count < req.min_roots:
            unverified_list.append(
                CoverageFinding(
                    key=req.key,
                    scope_id=req.scope_id,
                    status="unverified",
                    severity=req.severity,
                    min_roots=req.min_roots,
                    independent_count=support.independent_count,
                    root_ids=support.roots,
                    evidence_ids=ver_ids,
                    reasons=("insufficient_independent_roots", *support.reasons),
                    observed_at=ver_latest,
                )
            )
        else:
            verified_list.append(
                CoverageFinding(
                    key=req.key,
                    scope_id=req.scope_id,
                    status="verified",
                    severity=req.severity,
                    min_roots=req.min_roots,
                    independent_count=support.independent_count,
                    root_ids=support.roots,
                    evidence_ids=ver_ids,
                    reasons=support.reasons or ("verified_independent",),
                    observed_at=ver_latest,
                )
            )

    ratio = len(verified_list) / len(req_tuple)
    extra_reasons = (
        tuple(authorized_evidence.search_reasons)
        if isinstance(authorized_evidence, Snapshot) and authorized_evidence.search_reasons
        else (("incomplete_search",) if not effective_search_complete else ())
    )
    result = CoverageResult(
        verified=tuple(verified_list),
        contested=tuple(contested_list),
        stale=tuple(stale_list),
        unverified=tuple(unverified_list),
        missing=tuple(missing_list),
        unknown=tuple(unknown_list),
        report_key=report_key,
        checklist_id=cid,
        checklist_version=cver,
        assessed=True,
        coverage_ratio=ratio,
        search_complete=effective_search_complete,
        as_of=as_of_dt.isoformat(),
        scope_id=resolved_scope.scope_id,
        policy_revision=resolved_scope.policy_revision,
        reasons=extra_reasons,
    )
    recheck_access_before_export(
        scope=resolved_scope,
        exported_ids=(),
        records=obs_by_id,
        payload=result.to_dict(),
    )
    return result
