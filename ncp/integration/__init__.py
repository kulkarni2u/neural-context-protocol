"""One read policy for consistency holds and insights (experimental, opt-in).

``ncp.consistency`` records which chunks are held back; ``ncp.insights`` and
context assembly read the NCP store. This package is the single place that
decides what a read may return. See ``docs/integration/README.md``.

Importing it opens no file and starts no thread, timer or worker.
"""

from ncp.integration.analysis import analyze, analyze_async
from ncp.integration.binding import bind_sidecar, store_identity
from ncp.integration.findings import Finding, Findings
from ncp.integration.reads import ProtectedStore, ReadInterrupted, RevalidationRequired
from ncp.integration.recovery import RecoveryLimits, enrol, reopen, witness_status
from ncp.integration.service import KnowledgeService
from ncp.integration.visibility import (
    AsyncReadGuard, AsyncVisibility, Boundary, ReadGuard, Resolution, TaskValidation, Visibility,
    VisibilityUnavailable, VisibleRecord,
)

__all__ = [
    "AsyncReadGuard", "AsyncVisibility", "Boundary", "Finding", "Findings", "KnowledgeService",
    "ProtectedStore", "ReadGuard",
    "ReadInterrupted", "RecoveryLimits", "Resolution", "RevalidationRequired", "TaskValidation", "Visibility",
    "VisibilityUnavailable", "VisibleRecord", "analyze", "analyze_async", "bind_sidecar", "enrol",
    "reopen", "store_identity", "witness_status",
]
