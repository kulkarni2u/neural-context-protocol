"""Opt-in consistency overlay for NCP. See ``docs/consistency/README.md``.

Importing this package opens no file and starts no thread, timer or worker.
Bare NCP callers (``ncp.api``, the CLI, the MCP server) bypass the overlay.
"""

from ncp.consistency.access import Grant, PrincipalDirectory, Scope, StaticDirectory
from ncp.consistency.clock import Clock, ManualClock, SystemClock
from ncp.consistency.contracts import Assumption, Comparison, Contract, ContractStatus, Validation
from ncp.consistency.errors import ConsistencyError
from ncp.consistency.impact import ImpactResult, WalkLimits
from ncp.consistency.state import Sidecar
from ncp.consistency.wrapper import Consistency

__all__ = [
    "Assumption", "Clock", "Comparison", "Consistency", "ConsistencyError", "Contract",
    "ContractStatus", "Grant", "ImpactResult", "ManualClock", "PrincipalDirectory", "Scope", "Sidecar",
    "StaticDirectory", "SystemClock", "Validation", "WalkLimits",
]
