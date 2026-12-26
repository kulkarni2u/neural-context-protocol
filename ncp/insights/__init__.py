"""Read-only insights for evidence independence, coverage, ablation, regret, portability, and debt.

This package operates strictly read-only over baseline NCP interfaces and
explicitly authorized snapshots. It never mutates shared memory, never runs
calibration, and never calls external providers by default.
"""

from ncp.insights.consensus import ConsensusResult, assess_support, async_assess_support
from ncp.insights.coverage import (
    AuthorizedEvidence,
    Checklist,
    CoverageFinding,
    CoverageResult,
    RequirementSpec,
    coverage,
    expand_checklist_from_ontology,
)
from ncp.insights.models import (
    SCHEMA_VERSION_V1,
    InsightScope,
    Observation,
    Outcome,
    PolicyContextError,
    Selection,
    Snapshot,
    SnapshotValidationError,
    TaskInfo,
)

__all__ = [
    "AuthorizedEvidence",
    "Checklist",
    "ConsensusResult",
    "CoverageFinding",
    "CoverageResult",
    "InsightScope",
    "Observation",
    "Outcome",
    "PolicyContextError",
    "RequirementSpec",
    "SCHEMA_VERSION_V1",
    "Selection",
    "Snapshot",
    "SnapshotValidationError",
    "TaskInfo",
    "assess_support",
    "async_assess_support",
    "coverage",
    "expand_checklist_from_ontology",
]
