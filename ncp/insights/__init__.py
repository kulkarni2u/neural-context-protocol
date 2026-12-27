"""Read-only insights for evidence independence, coverage, ablation, regret, portability, and debt.

This package operates strictly read-only over baseline NCP interfaces and
explicitly authorized snapshots. It never mutates shared memory, never runs
calibration, and never calls external providers by default.
"""

from ncp.insights.ablation import (
    AblationResult,
    ContextItem,
    LiveEvaluationBlockedError,
    TrialOutcome,
    TurnContext,
    evaluate,
)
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
from ncp.insights.debt import (
    AdvisoryCheck,
    DebtIssue,
    DebtReport,
    IncompleteCoverageItem,
    rank_issues,
)
from ncp.insights.demo import build_kafka_demo_case, run_demo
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
from ncp.insights.portability import (
    ClaimSpec,
    PortabilityResult,
    RenderingCatalog,
    RenderingVariant,
    choose,
)
from ncp.insights.regret import (
    LaterSolution,
    RegretConfidence,
    RegretResult,
    RetrievalTraceWrapper,
    TurnSnapshot,
    missed,
)
from ncp.insights.report import InsightsReport, load_case_and_report, run_report_from_case

__all__ = [
    "AblationResult",
    "AdvisoryCheck",
    "AuthorizedEvidence",
    "Checklist",
    "ClaimSpec",
    "ConsensusResult",
    "ContextItem",
    "CoverageFinding",
    "CoverageResult",
    "DebtIssue",
    "DebtReport",
    "IncompleteCoverageItem",
    "InsightScope",
    "InsightsReport",
    "LaterSolution",
    "LiveEvaluationBlockedError",
    "Observation",
    "Outcome",
    "PolicyContextError",
    "PortabilityResult",
    "RegretConfidence",
    "RegretResult",
    "RenderingCatalog",
    "RenderingVariant",
    "RequirementSpec",
    "RetrievalTraceWrapper",
    "SCHEMA_VERSION_V1",
    "Selection",
    "Snapshot",
    "SnapshotValidationError",
    "TaskInfo",
    "TrialOutcome",
    "TurnContext",
    "TurnSnapshot",
    "assess_support",
    "async_assess_support",
    "build_kafka_demo_case",
    "choose",
    "coverage",
    "evaluate",
    "expand_checklist_from_ontology",
    "load_case_and_report",
    "missed",
    "rank_issues",
    "run_demo",
    "run_report_from_case",
]
