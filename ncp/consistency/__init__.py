"""Opt-in consistency overlay for NCP. See ``docs/consistency/README.md``.

Importing this package opens no file and starts no thread, timer or worker.
Bare NCP callers (``ncp.api``, the CLI, the MCP server) bypass the overlay.
"""

from ncp.consistency.access import ConfigDirectory, Grant, PrincipalDirectory, Scope, StaticDirectory
from ncp.consistency.aio import AsyncConsistency
from ncp.consistency.branches import Approval, Branch, BranchEntry, MergeResult, Proposal
from ncp.consistency.changes import Retention
from ncp.consistency.clock import Clock, ManualClock, SystemClock
from ncp.consistency.contracts import Assumption, Comparison, Contract, ContractStatus, Validation
from ncp.consistency.errors import ConsistencyError
from ncp.consistency.impact import ImpactResult, WalkLimits
from ncp.consistency.maintenance import Lease, MaintenanceLimits, MaintenanceReport, WorkerReport
from ncp.consistency.notify import (
    DeliveryPolicy, DeliveryReport, DisabledTransport, FacadeOntologyPaths, RecipientDecision, Subscription,
)
from ncp.consistency.quarantine import (
    GuardedChunk, ItemStatus, QuarantinePolicy, Recommendation, Signal, evaluate,
)
from ncp.consistency.risks import RiskPolicy
from ncp.consistency.state import Sidecar
from ncp.consistency.witness import FileWitness, Standing, StoreWitness, Witness
from ncp.consistency.wrapper import Consistency

__all__ = [
    "Approval", "Assumption", "AsyncConsistency", "Branch", "BranchEntry", "Clock", "Comparison",
    "ConfigDirectory", "Consistency", "ConsistencyError", "Contract", "ContractStatus", "DeliveryPolicy", "DeliveryReport",
    "DisabledTransport", "FacadeOntologyPaths", "FileWitness", "Grant", "GuardedChunk", "ImpactResult", "ItemStatus",
    "Lease", "MaintenanceLimits", "MaintenanceReport", "ManualClock", "MergeResult", "PrincipalDirectory",
    "Proposal", "QuarantinePolicy", "RecipientDecision", "Recommendation", "Retention", "RiskPolicy", "Scope", "Sidecar", "Signal",
    "Standing", "StaticDirectory", "StoreWitness", "Subscription", "SystemClock", "Validation", "WalkLimits",
    "Witness", "WorkerReport",
    "evaluate",
]
