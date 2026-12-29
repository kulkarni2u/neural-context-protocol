"""The opt-in wrapper: one principal, one pipeline, one sidecar.

    guarded = Consistency.open("team.db", store=store, directory=directory, scope=scope)

Only calls made through this object see contracts, holds, quarantine and branches.
``ncp.api``, the CLI, the MCP server and bare stores bypass the overlay.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from ncp.config import NCPConfig
from ncp.consistency.access import Grant, PrincipalDirectory, Scope, authorize
from ncp.consistency.branches import (
    Approval, Branch, BranchEntry, Branches, Difference, MergeResult, Proposal,
)
from ncp.consistency.changes import ChangeFeed, Retention
from ncp.consistency.clock import Clock, SystemClock
from ncp.consistency.contracts import Assumption, Contract, ContractRegistry, Validation
from ncp.consistency.impact import ImpactEngine, ImpactResult, WalkLimits
from ncp.consistency.maintenance import (
    Lease, Maintenance, MaintenanceLimits, MaintenanceReport, StopToken, WorkerReport,
)
from ncp.consistency.notify import (
    DeliveryPolicy, DeliveryReport, Notifier, OntologyPaths, Subscription, Transport,
)
from ncp.consistency.quarantine import (
    GuardedChunk, GuardedReads, ItemStatus, Quarantine, QuarantinePolicy, Recommendation, SignalKind, State,
)
from ncp.consistency.risks import RiskPolicy
from ncp.consistency.sources import SourceState, Sources
from ncp.consistency.state import Sidecar
from ncp.consistency.witness import StoreWitness, Witness
from ncp.types import Whisper


class Consistency:
    """Synchronous wrapper over a ``SQLiteStore`` or ``PgvectorStore``."""

    def __init__(
        self, state: Sidecar, *, store: Any, directory: PrincipalDirectory, scope: Scope,
        clock: Clock | None = None, config: NCPConfig | None = None, limits: WalkLimits | None = None,
        transport: Transport | None = None, delivery: DeliveryPolicy | None = None,
        ontology: OntologyPaths | None = None, quarantine_policy: QuarantinePolicy | None = None,
        publishing: bool = True, witness: Witness | None = None, risks: RiskPolicy | None = None,
    ) -> None:
        self.state = state
        self.scope = scope
        self.directory = directory
        self.clock = clock or state.clock
        self.sources = Sources(store, config=config)
        if witness is not None:
            state.witness = witness
        elif state.witness is None and store is not None:
            state.witness = StoreWitness(self.sources.store)
        self.contracts = ContractRegistry(state, self.sources, directory, self.clock)
        self.notifier = Notifier(state, self.sources, directory, self.clock, transport=transport,
                                 policy=delivery, ontology=ontology)
        self.impacts = ImpactEngine(state, self.sources, directory, self.clock, limits=limits,
                                    planner=self.notifier)
        self.quarantine = Quarantine(state, self.sources, directory, self.clock, self.contracts,
                                     policy=quarantine_policy)
        self.reads = GuardedReads(state, self.sources, directory, self.clock)
        self.branches = Branches(state, self.sources, directory, self.clock, self.contracts, self.impacts,
                                 publishing=publishing)
        self.changes = ChangeFeed(state, directory, self.clock)
        self.maintenance = Maintenance(state, self.sources, directory, self.clock, self.impacts, self.notifier,
                                       risks=risks)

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

    # -- whispers (feature 07) ---------------------------------------------

    def subscribe(self, *, role: str, expires_at: float, **selector: Any) -> Subscription:
        return self.notifier.subscribe(self.scope, role=role, expires_at=expires_at, **selector)

    def cancel_subscription(self, subscription_id: str) -> None:
        self.notifier.cancel(subscription_id, self.scope)

    def describe_source(self, source_id: str, entity_id: str) -> None:
        self.notifier.describe_source(source_id, entity_id, self.scope)

    def deliver_due(self, *, now: float | None = None, limit: int = 100) -> DeliveryReport:
        return self.notifier.deliver_due(self.clock.now() if now is None else now, limit, self.scope)

    def receive(self, whisper: Whisper) -> bool:
        return self.notifier.receive(whisper, self.scope)

    def warnings(self, *, limit: int = 100) -> list[dict[str, Any]]:
        return self.notifier.warnings(self.scope, limit=limit)

    def decision_log(self, change_id: str) -> list[dict[str, Any]]:
        return self.notifier.decision_log(change_id, self.scope)

    # -- quarantine (feature 04) -------------------------------------------

    def record_signal(self, item_id: str, kind: SignalKind, *, evidence_id: str = "") -> None:
        self.quarantine.record_signal(item_id, kind, self.scope, evidence_id=evidence_id)

    def assess(self, item_id: str) -> Recommendation:
        return self.quarantine.assess(item_id, self.scope)

    def item_status(self, item_id: str) -> ItemStatus:
        return self.quarantine.status(item_id, self.scope)

    def transition(
        self, item_id: str, expected_revision: int, reason: str, evidence_id: str | None = None, *, to: State
    ) -> ItemStatus:
        return self.quarantine.transition(item_id, expected_revision, self.scope, reason, evidence_id, to=to)

    def item_history(self, item_id: str) -> list[dict[str, Any]]:
        return self.quarantine.history(item_id, self.scope)

    # -- filtered reads ----------------------------------------------------

    def search(self, text: str, *, k: int = 4, **options: Any) -> list[GuardedChunk]:
        return self.reads.search(text, self.scope, k=k, **options)

    def read(self, chunk_ids: Sequence[str]) -> list[GuardedChunk]:
        return self.reads.read(chunk_ids, self.scope)

    def lookup_memo(self, signature: str) -> dict[str, object] | None:
        return self.reads.lookup_memo(signature, self.scope)

    # -- branches (feature 08) ---------------------------------------------

    def fork(self, base_revisions: Mapping[str, str], *, name: str) -> Branch:
        return self.branches.fork(base_revisions, self.scope, name=name)

    def branch(self, branch_id: str) -> Branch:
        return self.branches.get(branch_id, self.scope)

    def put_entry(self, branch_id: str, expected_revision: int, entry: BranchEntry) -> int:
        return self.branches.put(branch_id, expected_revision, entry, self.scope)

    def reject_entry(
        self, branch_id: str, expected_revision: int, item_key: str, reason: str,
        *, conditions: Sequence[str] = (),
    ) -> int:
        return self.branches.reject(
            branch_id, expected_revision, item_key, reason, self.scope, conditions=conditions
        )

    def rebase(self, branch_id: str, expected_revision: int, base_revisions: Mapping[str, str]) -> int:
        return self.branches.rebase(branch_id, expected_revision, base_revisions, self.scope)

    def abandon(self, branch_id: str, expected_revision: int, reason: str) -> None:
        self.branches.abandon(branch_id, expected_revision, reason, self.scope)

    def compare(self, left: str, right: str = "main") -> list[Difference]:
        return self.branches.compare(left, right, self.scope)

    def propose_merge(self, branch_id: str, expected_base: Mapping[str, str]) -> Proposal:
        return self.branches.propose_merge(branch_id, expected_base, self.scope)

    def approve(self, proposal_id: str, expected_digest: str, reason: str) -> Approval:
        return self.branches.approve(proposal_id, expected_digest, reason, self.scope)

    def apply(self, approval_id: str, request_id: str) -> MergeResult:
        return self.branches.apply(approval_id, request_id, self.scope)

    def unfinished_merges(self) -> list[dict[str, str | None]]:
        return self.branches.unfinished(self.scope)

    # -- change feed ---------------------------------------------------------

    def enable_changes(self, retention: Retention | None = None) -> None:
        self.changes.enable(self.scope, retention)

    def disable_changes(self) -> bool:
        return self.changes.disable(self.scope)

    def remove_changes(self) -> bool:
        return self.changes.remove(self.scope)

    # -- maintenance (feature 12) --------------------------------------------

    def plan(self, *, now: float | None = None, limits: MaintenanceLimits | None = None) -> MaintenanceReport:
        return self.maintenance.plan(self.clock.now() if now is None else now, limits, self.scope)

    def run_once(
        self, *, dry_run: bool = True, limits: MaintenanceLimits | None = None, lease: Lease | None = None,
        stop_token: StopToken | None = None,
    ) -> MaintenanceReport:
        return self.maintenance.run_once(
            self.scope, dry_run=dry_run, limits=limits, lease=lease, stop_token=stop_token
        )

    def worker(
        self, interval: float, lease: Lease, stop_token: StopToken, *, dry_run: bool = True,
        limits: MaintenanceLimits | None = None, max_passes: int | None = None,
        on_report: Callable[[MaintenanceReport], None] | None = None,
    ) -> WorkerReport:
        """Blocks until ``stop_token`` is set. Start it in a thread or process of your own."""
        return self.maintenance.worker(
            interval, lease, stop_token, self.scope, dry_run=dry_run, limits=limits,
            max_passes=max_passes, on_report=on_report,
        )

    def pause_maintenance(self, reason: str) -> None:
        self.maintenance.pause(self.scope, reason)

    def unpause_maintenance(self, reason: str) -> None:
        self.maintenance.unpause(self.scope, reason)

    def maintenance_status(self) -> dict[str, Any]:
        return self.maintenance.status(self.scope)

    def recommendations(self, *, limit: int = 100) -> list[dict[str, Any]]:
        return self.maintenance.recommendations(self.scope, limit=limit)
