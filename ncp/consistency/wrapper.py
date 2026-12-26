"""The opt-in wrapper: one principal, one pipeline, one sidecar.

    guarded = Consistency.open("team.db", store=store, directory=directory, scope=scope)

Only calls made through this object see contracts and holds.
``ncp.api``, the CLI, the MCP server and bare stores bypass the overlay.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

from ncp.config import NCPConfig
from ncp.consistency.access import Grant, PrincipalDirectory, Scope, authorize
from ncp.consistency.clock import Clock, SystemClock
from ncp.consistency.contracts import Assumption, Contract, ContractRegistry, Validation
from ncp.consistency.impact import ImpactEngine, ImpactResult, WalkLimits
from ncp.consistency.sources import SourceState, Sources
from ncp.consistency.state import Sidecar


class Consistency:
    """Synchronous wrapper over a ``SQLiteStore`` or ``PgvectorStore``."""

    def __init__(
        self, state: Sidecar, *, store: Any, directory: PrincipalDirectory, scope: Scope,
        clock: Clock | None = None, config: NCPConfig | None = None, limits: WalkLimits | None = None,
    ) -> None:
        self.state = state
        self.scope = scope
        self.directory = directory
        self.clock = clock or state.clock
        self.sources = Sources(store, config=config)
        self.contracts = ContractRegistry(state, self.sources, directory, self.clock)
        self.impacts = ImpactEngine(state, self.sources, directory, self.clock, limits=limits)

    @classmethod
    def open(
        cls, path: str | Path, *, store: Any, directory: PrincipalDirectory, scope: Scope,
        clock: Clock | None = None, **kwargs: Any,
    ) -> Consistency:
        """Open (creating if needed) the sidecar at ``path``. Starts nothing in the background."""
        clock = clock or SystemClock()
        return cls(Sidecar(path, clock=clock), store=store, directory=directory, scope=scope, clock=clock,
                   **kwargs)

    # -- sources ---------------------------------------------------------

    def source(self, source_id: str) -> SourceState:
        """The current version and revision token of a chunk, if this principal may read it."""
        grant = self._grant()
        return self.sources.resolve(
            source_id, lambda c: grant.can_see(c, self.scope.pipeline_id), now=self.clock.now()
        )

    def _grant(self) -> Grant:
        return authorize(self.directory, self.scope)

    # -- contracts (feature 03) -------------------------------------------

    def register(self, task: str, assumptions: Sequence[Assumption], expiry: float) -> Contract:
        return self.contracts.register(task, assumptions, expiry, self.scope)

    def validate(self, contract_id: str, revision: int) -> Validation:
        return self.contracts.validate(contract_id, revision, scope=self.scope)

    def revalidate(self, contract_id: str, expected_revision: int, evidence_ids: Sequence[str]) -> Validation:
        return self.contracts.revalidate(contract_id, expected_revision, evidence_ids, scope=self.scope)

    def renew(self, contract_id: str, expected_revision: int, expiry: float) -> Validation:
        return self.contracts.renew(contract_id, expected_revision, expiry, scope=self.scope)

    def retire(self, contract_id: str, expected_revision: int, reason: str) -> None:
        self.contracts.retire(contract_id, expected_revision, reason, scope=self.scope)

    def open_holds(self, contract_id: str) -> list[dict[str, Any]]:
        return self.contracts.open_holds(contract_id, self.scope)

    # -- impacts (feature 01) ----------------------------------------------

    def add_dependency(
        self, source_id: str, dependent_id: str, *, required: bool, justification: str
    ) -> None:
        self.impacts.add_dependency(
            source_id, dependent_id, scope=self.scope, required=required, justification=justification
        )

    def ingest(self, change_id: str, source: str, old_rev: str, new_rev: str, **kwargs: Any) -> ImpactResult:
        return self.impacts.ingest(change_id, source, old_rev, new_rev, self.scope, **kwargs)

    def resume(self, change_id: str, **kwargs: Any) -> ImpactResult:
        return self.impacts.resume(change_id, self.scope, **kwargs)

    def poll(self, **kwargs: Any) -> tuple[list[ImpactResult], str | None]:
        return self.impacts.poll(self.scope, **kwargs)
