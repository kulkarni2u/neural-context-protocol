"""Feature 03: knowledge dependency contracts.

A contract records what a task assumed, at which revision. ``validate``
re-reads the sources; it can only ever make a contract worse. Clearing a hold
takes :meth:`ContractRegistry.revalidate` with evidence for the latest
revision. No result authorizes a write: re-check the revision at the target.
"""

from __future__ import annotations

import json
import math
import sqlite3
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Any, Literal
from uuid import uuid4

from ncp.consistency.access import (
    Grant, PrincipalDirectory, Scope, authorize, in_pipeline, require_text, require_token,
)
from ncp.consistency.changes import record_changes
from ncp.consistency.clock import Clock
from ncp.consistency.errors import (
    AccessDenied, AssumptionFailed, EvidenceRejected, EvidenceUnavailable, ImpactIncomplete,
    InvalidInput, NotFound, RevisionConflict,
)
from ncp.consistency.sources import SourceState, Sources, is_held, read_value
from ncp.consistency.state import Sidecar, digest, dumps
from ncp.consistency.witness import last_recovery, recovery_pending, require_reviewed

MAX_ASSUMPTIONS = 256
MAX_UPSTREAM = 256
# "Evidence" has to be an observation or a human statement, not an inference.
EVIDENCE_SRC = frozenset({"tool_result", "user_verified"})
_REGISTER_ATTEMPTS = 5


class ContractStatus(str, Enum):
    VALID = "VALID"
    STALE = "STALE"
    UNKNOWN = "UNKNOWN"
    EXPIRED = "EXPIRED"


@dataclass(frozen=True, slots=True)
class Comparison:
    """A typed check on a source. Build with one of the class methods."""

    op: Literal["revision", "eq", "min"]
    path: str | None = None
    value: str | bool | int | float | None = None

    @classmethod
    def revision(cls) -> Comparison:
        """Only the revision has to match; use for prose sources."""
        return cls("revision")

    @classmethod
    def equals(cls, path: str, value: str | bool | int | float) -> Comparison:
        return cls("eq", path, value)

    @classmethod
    def minimum(cls, path: str, value: int | float) -> Comparison:
        return cls("min", path, value)

    def __post_init__(self) -> None:
        if self.op == "revision":
            if self.path is not None or self.value is not None:
                raise InvalidInput("a revision comparison takes no path or value")
            return
        if self.op not in ("eq", "min"):
            raise InvalidInput(f"unknown comparison {self.op!r}")
        require_token(self.path, "path")
        kind = _kind(self.value)
        if kind is None or (self.op == "min" and kind not in ("int", "float")):
            raise InvalidInput(f"ambiguous or unsupported value type for {self.op!r}")
        if isinstance(self.value, str) and len(self.value) > 200:
            raise InvalidInput("string values are limited to 200 characters")

    def check(self, state: SourceState) -> str | None:
        """Why the comparison does not hold, or None. No value is ever coerced."""
        if self.op == "revision":
            return None
        assert state.chunk is not None and self.path is not None
        try:
            actual = read_value(state.chunk, self.path)
        except LookupError:
            return "value_unreadable"
        actual_kind, expected_kind = _kind(actual), _kind(self.value)
        if self.op == "min":
            if actual_kind not in ("int", "float"):
                return "type_mismatch"
            return None if actual >= self.value else "comparison_failed"  # type: ignore[operator]
        if actual_kind != expected_kind:
            return "type_mismatch"
        return None if actual == self.value else "comparison_failed"


def _kind(value: object) -> str | None:
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float" if math.isfinite(value) else None
    return "str" if isinstance(value, str) else None


@dataclass(frozen=True, slots=True)
class Assumption:
    """One thing a task relies on. ``expected_revision=None`` captures the current one."""

    key: str
    source_id: str
    comparison: Comparison = field(default_factory=Comparison.revision)
    expected_revision: str | None = None
    max_age_seconds: float | None = None
    required: bool = True

    def __post_init__(self) -> None:
        require_token(self.key, "key")
        require_token(self.source_id, "source_id")
        if self.max_age_seconds is not None and not (
            math.isfinite(self.max_age_seconds) and self.max_age_seconds > 0
        ):
            raise InvalidInput("max_age_seconds must be a positive number")


@dataclass(frozen=True, slots=True)
class Contract:
    contract_id: str
    revision: int
    task: str
    expires_at: float
    assumptions: tuple[Assumption, ...]
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Reason:
    """Why an assumption is not satisfied. ``current_revision`` only if the caller can read it."""

    code: str
    key: str | None = None
    current_revision: str | None = None

    def to_dict(self) -> dict[str, str]:
        pairs = (("code", self.code), ("key", self.key), ("current_revision", self.current_revision))
        return {name: value for name, value in pairs if value is not None}


@dataclass(frozen=True, slots=True)
class Validation:
    status: ContractStatus
    contract_id: str
    contract_revision: int | None
    checked_at: float
    reasons: tuple[Reason, ...] = ()
    warnings: tuple[Reason, ...] = ()
    # key -> revision read just now; pass these to the target's own revision check.
    observed_revisions: Mapping[str, str] = field(default_factory=dict)
    # Always False. A VALID result is a reading, not a permission or a lock.
    authorizes_write: Literal[False] = False

    @property
    def valid(self) -> bool:
        return self.status is ContractStatus.VALID

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value, "contract_id": self.contract_id,
            "contract_revision": self.contract_revision, "checked_at": self.checked_at,
            "reasons": [r.to_dict() for r in self.reasons],
            "warnings": [w.to_dict() for w in self.warnings],
            "observed_revisions": dict(self.observed_revisions), "authorizes_write": False,
        }


class ContractRegistry:
    def __init__(
        self, state: Sidecar, sources: Sources, directory: PrincipalDirectory, clock: Clock
    ) -> None:
        self.state = state
        self.sources = sources
        self.directory = directory
        self.clock = clock

    # -- register --------------------------------------------------------

    def register(
        self, task: str, assumptions: Sequence[Assumption], expiry: float, scope: Scope
    ) -> Contract:
        """Bind ``assumptions`` to the revisions that are current now.

        A required assumption has to be readable and hold already. A change
        ingested between the read and the commit makes this read again, so a
        contract is never registered behind an impact it should have been in.
        """
        require_token(task, "task")
        items = tuple(assumptions)
        if not items or len(items) > MAX_ASSUMPTIONS:
            raise InvalidInput(f"a contract needs 1 to {MAX_ASSUMPTIONS} assumptions")
        if len({item.key for item in items}) != len(items):
            raise InvalidInput("assumption keys must be unique within a contract")
        if not math.isfinite(expiry) or expiry <= self.clock.now():
            raise InvalidInput("expiry must be a future epoch time")
        for _ in range(_REGISTER_ATTEMPTS):
            grant = authorize(self.directory, scope)
            seq = self._impact_seq(scope)
            captured, warnings, states = self._capture(items, scope, grant)
            parents, notes = self._upstream(states, scope)
            warnings.extend(notes)
            touched = {i.source_id for i in items} | set(parents)
            touched |= {link for s in states.values() for link in s.chain}
            contract = Contract(f"ctr_{uuid4().hex}", 1, task, float(expiry), captured, tuple(warnings))
            with self.state.transaction() as connection:
                if self._changed_since(connection, scope, seq, touched):
                    continue
                self._insert(connection, scope, contract, states, parents, grant.access_filter is not None)
                return contract
        raise RevisionConflict("sources kept changing during registration; try again")

    def _capture(
        self, items: Sequence[Assumption], scope: Scope, grant: Grant
    ) -> tuple[tuple[Assumption, ...], list[str], dict[str, SourceState]]:
        now = self.clock.now()
        states = self.sources.resolve_many(
            {i.source_id for i in items}, lambda c: grant.can_see(c, scope.pipeline_id), now=now
        )
        held = self.sources.held(self.state, scope)
        captured: list[Assumption] = []
        warnings: list[str] = []
        for item in items:
            current = states[item.source_id]
            code: str | None
            if current.chunk is None or is_held(current.chunk, held):
                code = "evidence_unavailable"
            elif item.expected_revision not in (None, current.revision):
                code = "revision_changed"
            elif _too_old(item, current, now):
                code = "freshness_exceeded"
            else:
                code = item.comparison.check(current)
            if code is not None and item.required:
                message = f"assumption {item.key!r}: {code}"
                if code == "evidence_unavailable":
                    raise EvidenceUnavailable(message)
                if code == "revision_changed":
                    raise RevisionConflict(message)
                raise AssumptionFailed(message)
            if code is not None:
                warnings.append(f"optional:{item.key}:{code}")
            captured.append(replace(item, expected_revision=item.expected_revision or current.revision))
        return tuple(captured), warnings, states

    def _upstream(
        self, states: Mapping[str, SourceState], scope: Scope
    ) -> tuple[dict[str, SourceState], list[str]]:
        """What the current versions were derived from, to be watched as well, and warnings."""
        ids, truncated = self.sources.upstream(
            {s.chain[-1] for s in states.values() if s.available}, limit=MAX_UPSTREAM
        )
        parents = self.sources.resolve_many(ids, self._pipeline_view(scope), now=self.clock.now())
        notes = ["upstream_watch_truncated"] if truncated else []
        if any(p.available and p.chain[-1] != p.source_id for p in parents.values()):
            notes.append("derived_from_superseded_source")
        return parents, notes

    def _insert(
        self, connection: sqlite3.Connection, scope: Scope, contract: Contract,
        states: Mapping[str, SourceState], parents: Mapping[str, SourceState], access_filtered: bool,
    ) -> None:
        now = self.clock.now()
        connection.execute(
            "INSERT INTO contracts VALUES (?,?,?,?,?,1,'active',?,?,?)",
            (*scope.key, contract.contract_id, scope.principal, contract.task, contract.expires_at, now, now),
        )
        for item in contract.assumptions:
            connection.execute(
                "INSERT INTO assumptions VALUES (?,?,?,?,?,?,?,?,?,?,?,NULL)",
                (*scope.key, contract.contract_id, item.key, item.source_id, item.expected_revision,
                 item.comparison.op, item.comparison.path,
                 None if item.comparison.op == "revision" else dumps(item.comparison.value),
                 item.max_age_seconds, int(item.required)),
            )
            for source_id in {item.source_id, *states[item.source_id].chain}:
                link(connection, scope, source_id, "contract", contract.contract_id, "assumes",
                     required=item.required, now=now)
        watch(connection, scope, (*states.values(), *parents.values()), now)
        self.state.audit(connection, scope, "contract_registered", "contract", contract.contract_id,
                         to_state="active", assumptions=len(contract.assumptions),
                         access_filtered=access_filtered)
        self._changed(connection, scope, contract.contract_id, 1)

    # -- read ------------------------------------------------------------

    def get(self, contract_id: str, scope: Scope) -> Contract:
        authorize(self.directory, scope)
        with self.state.read() as connection:
            loaded = self._load(connection, scope, contract_id)
        if loaded is None:
            raise NotFound("contract not found")
        return loaded[0]

    def active_for_task(self, task: str, scope: Scope) -> list[tuple[str, int]]:
        """``(contract_id, revision)`` of this principal's active contracts for a task, oldest first."""
        authorize(self.directory, scope)
        with self.state.read() as connection:
            return active_contracts(connection, scope, task)

    def _load(
        self, connection: sqlite3.Connection, scope: Scope, contract_id: str
    ) -> tuple[Contract, list[sqlite3.Row]] | None:
        """An active contract of this principal with its open holds. Others' look missing."""
        row = connection.execute(
            "SELECT * FROM contracts WHERE principal_scope=? AND pipeline_id=? AND contract_id=?"
            " AND principal=? AND status='active'",
            (*scope.key, contract_id, scope.principal),
        ).fetchone()
        if row is None:
            return None
        items = connection.execute(
            "SELECT * FROM assumptions WHERE principal_scope=? AND pipeline_id=? AND contract_id=? ORDER BY key",
            (*scope.key, contract_id),
        ).fetchall()
        holds = connection.execute(
            "SELECT * FROM holds WHERE principal_scope=? AND pipeline_id=? AND contract_id=?"
            " AND status='open' ORDER BY created_at, hold_id",
            (*scope.key, contract_id),
        ).fetchall()
        contract = Contract(
            contract_id, int(row["revision"]), row["task"], float(row["expires_at"]),
            tuple(_assumption(item) for item in items),
        )
        return contract, holds

    def open_holds(self, contract_id: str, scope: Scope) -> list[dict[str, Any]]:
        """What has to be resolved. The source is named only if the caller can read it."""
        grant = authorize(self.directory, scope)
        with self.state.read() as connection:
            loaded = self._load(connection, scope, contract_id)
        if loaded is None:
            raise NotFound("contract not found")
        states = self.sources.resolve_many(
            {h["source_id"] for h in loaded[1]}, lambda c: grant.can_see(c, scope.pipeline_id),
            now=self.clock.now(),
        )
        out = []
        for hold in loaded[1]:
            entry: dict[str, Any] = {"hold_id": hold["hold_id"], "opened_at": hold["created_at"]}
            current = states[hold["source_id"]]
            if current.available:
                entry |= {"source_id": hold["source_id"], "latest_revision": current.revision}
            out.append(entry)
        return out

    # -- validate --------------------------------------------------------

    def validate(self, contract_id: str, revision: int, *, scope: Scope, record: bool = True) -> Validation:
        """Re-read every source and report VALID, STALE, UNKNOWN or EXPIRED.

        ``revision`` is the contract revision the caller holds. An older one is
        STALE: something (a hold, a renewal) happened since. Drift found here is
        recorded as a hold, so it cannot fade if the source changes back; with
        ``record=False`` it is only reported.
        """
        now = self.clock.now()

        def unknown(code: str) -> Validation:
            return Validation(ContractStatus.UNKNOWN, contract_id, None, now, (Reason(code),))

        try:
            grant = authorize(self.directory, scope)
        except AccessDenied:
            return unknown("contract_unavailable")
        with self.state.read() as connection:
            loaded = self._load(connection, scope, contract_id)
            incomplete = _incomplete(connection, scope)
        if loaded is None:
            return unknown("contract_unavailable")
        contract, holds = loaded

        def result(status: ContractStatus, reasons: Sequence[Reason], **kwargs: Any) -> Validation:
            return Validation(status, contract_id, kwargs.pop("revision", contract.revision), now,
                              tuple(reasons), **kwargs)

        if contract.expires_at <= now:
            return result(ContractStatus.EXPIRED, [Reason("contract_expired")])
        check = self._check(contract, scope, grant)
        reasons = list(check.reasons)
        if revision != contract.revision:
            reasons.insert(0, Reason("contract_revision_superseded"))
        reasons.extend(Reason("active_hold") for _ in holds)
        current = contract.revision
        if check.drift and record:
            current = self._record_drift(contract, check, scope)
        if any(reason.code in _STALE_CODES for reason in reasons):
            status = ContractStatus.STALE
        elif reasons:
            status = ContractStatus.UNKNOWN
        elif incomplete:
            status, reasons = ContractStatus.UNKNOWN, [Reason("impact_incomplete")]
        else:
            # Something may have been committed while the sources were being read.
            with self.state.read() as connection:
                latest = self._load(connection, scope, contract_id)
                incomplete = _incomplete(connection, scope)
                pending = recovery_pending(connection)
            if latest is None:
                return unknown("contract_unavailable")
            if latest[0].revision != contract.revision:
                return result(ContractStatus.STALE, [Reason("contract_revision_superseded")],
                              revision=latest[0].revision, warnings=check.warnings)
            if incomplete:
                return result(ContractStatus.UNKNOWN, [Reason("impact_incomplete")], warnings=check.warnings)
            if pending:  # holds may be missing from a restored copy
                return result(ContractStatus.UNKNOWN, [Reason("recovery_pending")], warnings=check.warnings)
            status = ContractStatus.VALID
        return result(status, reasons, revision=current, warnings=check.warnings,
                      observed_revisions=check.observed)

    def _check(self, contract: Contract, scope: Scope, grant: Grant) -> _Check:
        now = self.clock.now()
        states = self.sources.resolve_many(
            {a.source_id for a in contract.assumptions},
            lambda c: grant.can_see(c, scope.pipeline_id), now=now,
        )
        held = self.sources.held(self.state, scope)
        check = _Check(states=states)
        for item in contract.assumptions:
            current = states[item.source_id]
            found: list[Reason] = []
            if current.chunk is None:
                found.append(Reason("evidence_unavailable", item.key))
            elif is_held(current.chunk, held):
                found.append(Reason("evidence_held", item.key))
            else:
                assert current.revision is not None
                check.observed[item.key] = current.revision
                if current.revision != item.expected_revision:
                    found.append(Reason("revision_changed", item.key, current.revision))
                    if item.required:
                        check.drift[current.revision] = item.source_id
                if _too_old(item, current, now):
                    found.append(Reason("freshness_exceeded", item.key, current.revision))
                failed = item.comparison.check(current)
                if failed is not None:
                    found.append(Reason(failed, item.key, current.revision))
            (check.reasons if item.required else check.warnings_list).extend(found)
        return check

    def _record_drift(self, contract: Contract, check: _Check, scope: Scope) -> int:
        # The whole lineage, as in an impact: the hold may be filed under an older id.
        lineages = {s: self.sources.lineage(check.states[s]) for s in check.drift.values()}
        with self.state.transaction() as connection:
            latest = self._load(connection, scope, contract.contract_id)
            if latest is None:
                return contract.revision
            if latest[0].revision != contract.revision:
                return latest[0].revision  # already moved on; this reading is out of date
            opened = [
                place_hold(
                    self.state, connection, scope, contract.contract_id, source_id, source_id,
                    required_revision, change_id="validate",
                    lineage=lineages[source_id],
                ) for required_revision, source_id in check.drift.items()
            ]
            if any(opened):
                record_changes(self.state, connection, scope, [contract.contract_id], "source_changed",
                               f"validate:{contract.contract_id}:{contract.revision}")
            refreshed = self._load(connection, scope, contract.contract_id)
            assert refreshed is not None
            return refreshed[0].revision

    # -- recover ---------------------------------------------------------

    def revalidate(
        self, contract_id: str, expected_revision: int, evidence_ids: Sequence[str], *, scope: Scope
    ) -> Validation:
        """Clear holds and rebind to the latest revisions, given evidence for each.

        Evidence is a live, unheld ``tool_result`` or ``user_verified`` chunk
        whose ``source_refs`` name the revision token it was gathered against.
        If the sidecar was restored, it has to be newer than the end of that
        recovery: older evidence may have been overtaken by a hold that is lost.
        """
        grant = authorize(self.directory, scope)
        now = self.clock.now()
        seq = self._impact_seq(scope)
        with self.state.read() as connection:
            loaded = self._load(connection, scope, contract_id)
            if _incomplete(connection, scope):
                raise ImpactIncomplete("an impact walk in this scope is incomplete; resume it first")
            pending = recovery_pending(connection)
            closed = None if pending else require_reviewed(connection)
        if loaded is None:
            raise NotFound("contract not found")
        contract, holds = loaded
        if contract.revision != expected_revision:
            raise RevisionConflict(f"contract is at revision {contract.revision}")
        if contract.expires_at <= now:
            return Validation(ContractStatus.EXPIRED, contract_id, contract.revision, now,
                              (Reason("contract_expired"),))
        if pending:  # the holds that evidence would have to answer may be missing
            return Validation(ContractStatus.UNKNOWN, contract_id, contract.revision, now,
                              (Reason("recovery_pending"),))
        check = self._check(contract, scope, grant)
        blocking = [r for r in check.reasons if r.code != "revision_changed"]
        if blocking:
            status = (ContractStatus.STALE if any(r.code in _STALE_CODES for r in blocking)
                      else ContractStatus.UNKNOWN)
            return Validation(status, contract_id, contract.revision, now, tuple(blocking), check.warnings,
                              check.observed)
        view = self._pipeline_view(scope)
        held_sources = self.sources.resolve_many({h["source_id"] for h in holds}, view, now=now)
        needed: set[str] = set(check.drift)
        for hold in holds:
            current = held_sources[hold["source_id"]]
            if not current.available:
                raise EvidenceUnavailable("a held source is not readable, so its hold cannot be cleared")
            assert current.revision is not None
            needed.add(current.revision)
        cited = self.evidence(evidence_ids, needed, scope, grant, not_before=None if closed is None else closed.at)
        # The new versions may have been derived from sources nobody watches yet.
        parents, notes = self._upstream(check.states, scope)
        check.warnings_list.extend(Reason(note) for note in notes)
        touched = {a.source_id for a in contract.assumptions} | set(parents)
        touched |= {link for s in (*check.states.values(), *held_sources.values()) for link in s.chain}
        with self.state.transaction() as connection:
            latest = self._load(connection, scope, contract_id)
            if latest is None or latest[0].revision != expected_revision:
                raise RevisionConflict("the contract changed while evidence was being checked")
            if (self._changed_since(connection, scope, seq, touched) or recovery_pending(connection)
                    or require_reviewed(connection) != closed):
                raise RevisionConflict("a newer change arrived while evidence was being checked")
            for hold in latest[1]:
                connection.execute(
                    "UPDATE holds SET status='cleared', closed_at=?, required_revision=?, evidence_json=?"
                    " WHERE principal_scope=? AND pipeline_id=? AND hold_id=?",
                    (now, held_sources[hold["source_id"]].revision, dumps(sorted(set(cited.values()))),
                     *scope.key, hold["hold_id"]),
                )
            for item in contract.assumptions:
                observed = check.observed.get(item.key)
                if observed in cited and observed != item.expected_revision:
                    connection.execute(
                        "UPDATE assumptions SET expected_revision=?, evidence_id=? WHERE principal_scope=?"
                        " AND pipeline_id=? AND contract_id=? AND key=?",
                        (observed, cited[observed], *scope.key, contract_id, item.key),
                    )
                    for source_id in check.states[item.source_id].chain:
                        link(connection, scope, source_id, "contract", contract_id, "assumes",
                             required=item.required, now=now)
            watch(connection, scope, parents.values(), now)
            new_revision = bump(connection, scope, contract_id, now)
            self.state.audit(connection, scope, "contract_revalidated", "contract", contract_id,
                             from_state="held" if holds else "active", to_state="active",
                             holds_cleared=len(latest[1]), evidence=sorted(set(cited.values())))
            self._changed(connection, scope, contract_id, new_revision)
        return Validation(ContractStatus.VALID, contract_id, new_revision, now, (), check.warnings,
                          check.observed)

    def renew(self, contract_id: str, expected_revision: int, expiry: float, *, scope: Scope) -> Validation:
        """Extend a contract whose assumptions still hold and which has no open hold."""
        grant = authorize(self.directory, scope)
        now = self.clock.now()
        if not math.isfinite(expiry) or expiry <= now:
            raise InvalidInput("expiry must be a future epoch time")
        with self.state.read() as connection:
            loaded = self._load(connection, scope, contract_id)
            incomplete = _incomplete(connection, scope)
            pending = recovery_pending(connection)
        if loaded is None:
            raise NotFound("contract not found")
        contract, holds = loaded
        if contract.revision != expected_revision:
            raise RevisionConflict(f"contract is at revision {contract.revision}")
        check = self._check(contract, scope, grant)
        reasons = [*check.reasons, *(Reason("active_hold") for _ in holds)]
        if reasons or incomplete or pending:
            stale = any(r.code in _STALE_CODES for r in reasons)
            return Validation(
                ContractStatus.STALE if stale else ContractStatus.UNKNOWN, contract_id, contract.revision,
                now, tuple(reasons) or (Reason("impact_incomplete" if incomplete else "recovery_pending"),),
                check.warnings, check.observed,
            )
        with self.state.transaction() as connection:
            latest = self._load(connection, scope, contract_id)
            if latest is None or latest[0].revision != expected_revision:
                raise RevisionConflict("the contract changed while it was being renewed")
            connection.execute(
                "UPDATE contracts SET expires_at=? WHERE principal_scope=? AND pipeline_id=? AND contract_id=?",
                (float(expiry), *scope.key, contract_id),
            )
            new_revision = bump(connection, scope, contract_id, now)
            self.state.audit(connection, scope, "contract_renewed", "contract", contract_id, to_state="active")
            self._changed(connection, scope, contract_id, new_revision)
        return Validation(ContractStatus.VALID, contract_id, new_revision, now, (), check.warnings,
                          check.observed)

    def retire(self, contract_id: str, expected_revision: int, reason: str, *, scope: Scope) -> None:
        """End a contract whose task is over. Its holds and audit rows are kept."""
        authorize(self.directory, scope)
        require_text(reason, "reason", limit=300)
        now = self.clock.now()
        with self.state.transaction() as connection:
            loaded = self._load(connection, scope, contract_id)
            if loaded is None:
                raise NotFound("contract not found")
            if loaded[0].revision != expected_revision:
                raise RevisionConflict(f"contract is at revision {loaded[0].revision}")
            connection.execute(
                "UPDATE contracts SET status='retired' WHERE principal_scope=? AND pipeline_id=? AND contract_id=?",
                (*scope.key, contract_id),
            )
            new_revision = bump(connection, scope, contract_id, now)
            self.state.audit(connection, scope, "contract_retired", "contract", contract_id,
                             from_state="active", to_state="retired", reason=reason,
                             open_holds=len(loaded[1]))
            self._changed(connection, scope, contract_id, new_revision)

    def hold_active(self, change_id: str, scope: Scope) -> None:
        """Make every active contract of the pipeline need fresh evidence, whoever owns it. Reviewers only.

        Each required assumption without an open hold gets one, also at a revision
        that was resolved before. Repeating it with the same ``change_id`` adds nothing.
        """
        authorize(self.directory, scope, reviewer=True)
        required = (
            "SELECT a.contract_id, a.source_id FROM assumptions a JOIN contracts c ON c.principal_scope=a.principal_scope"
            " AND c.pipeline_id=a.pipeline_id AND c.contract_id=a.contract_id WHERE a.principal_scope=? AND"
            " a.pipeline_id=? AND a.required AND c.status='active' ORDER BY a.contract_id, a.key")
        with self.state.read() as connection:
            wanted = {row["source_id"] for row in connection.execute(required, scope.key)}
        states = self.sources.resolve_many(wanted, self._pipeline_view(scope), now=self.clock.now())
        lineages = {source_id: self.sources.lineage(state) for source_id, state in states.items()}
        with self.state.transaction() as connection:
            opened = [
                contract_id for contract_id, source_id in connection.execute(required, scope.key).fetchall()
                if source_id in states  # else it was registered just now, against what is current
                and place_hold(self.state, connection, scope, contract_id, source_id, source_id,
                               states[source_id].revision or f"{source_id}@{'0' * 16}", change_id=change_id,
                               lineage=lineages[source_id], again=True)
            ]
            if opened:
                # What is held is part of it: with the same change_id, a contract registered since is another event.
                held = connection.execute(
                    "SELECT contract_id, revision FROM contracts WHERE principal_scope=? AND pipeline_id=? AND"
                    " contract_id IN (SELECT value FROM json_each(?)) ORDER BY contract_id",
                    (*scope.key, dumps(sorted(set(opened))))).fetchall()
                record_changes(self.state, connection, scope, opened, "hold_changed",
                               f"hold:{change_id}:{digest(*map(tuple, held))[:16]}")

    # -- helpers ---------------------------------------------------------

    def _changed(self, connection: sqlite3.Connection, scope: Scope, contract_id: str, revision: int) -> None:
        record_changes(self.state, connection, scope, [contract_id], "contract_changed",
                       f"contract:{contract_id}:{revision}")

    def evidence(
        self, evidence_ids: Sequence[str], revisions: set[str], scope: Scope, grant: Grant,
        *, not_before: float | None = None, not_by: str | None = None,
    ) -> dict[str, str]:
        """Map each revision to the evidence that cites it, or refuse.

        ``not_before`` and ``not_by`` ask for evidence gathered after a point
        in time and written by someone other than the given author.
        """
        if not revisions:
            return {}
        ids = [require_token(e, "evidence_id") for e in evidence_ids]
        states = self.sources.resolve_many(
            ids, lambda c: grant.can_see(c, scope.pipeline_id), now=self.clock.now()
        )
        held = self.sources.held(self.state, scope)
        cited: dict[str, str] = {}
        for evidence_id in ids:
            current = states[evidence_id]
            if current.chunk is None or is_held(current.chunk, held):
                raise EvidenceUnavailable("evidence is not readable")
            if current.chunk.chunk_id != evidence_id:
                raise EvidenceRejected("evidence was superseded; cite the current version")
            if current.chunk.src not in EVIDENCE_SRC:
                raise EvidenceRejected("evidence must be a tool_result or user_verified chunk")
            if not_before is not None and current.created_at < not_before:
                raise EvidenceRejected("evidence is older than the state it should resolve")
            if not_by is not None and current.chunk.written_by == not_by:
                raise EvidenceRejected("evidence was written by the author of the item it supports")
            for revision in revisions & set(current.chunk.source_refs):
                cited.setdefault(revision, evidence_id)
        if revisions - set(cited):
            raise EvidenceRejected("no evidence cites the latest revision of every changed source")
        return cited

    def readable_evidence(self, evidence_id: str, scope: Scope, grant: Grant) -> SourceState:
        """A live, unheld chunk this caller can read, or refuse."""
        current = self.sources.resolve(
            evidence_id, lambda c: grant.can_see(c, scope.pipeline_id), now=self.clock.now()
        )
        if current.chunk is None or is_held(current.chunk, self.sources.held(self.state, scope)):
            raise EvidenceUnavailable("evidence is not readable")
        return current

    @staticmethod
    def _pipeline_view(scope: Scope) -> Any:
        return lambda chunk: in_pipeline(chunk, scope.pipeline_id)

    def _impact_seq(self, scope: Scope) -> int:
        with self.state.read() as connection:
            row = connection.execute(
                "SELECT coalesce(max(seq), 0) AS seq FROM impacts WHERE principal_scope=? AND pipeline_id=?",
                scope.key,
            ).fetchone()
        return int(row["seq"])

    @staticmethod
    def _changed_since(connection: sqlite3.Connection, scope: Scope, seq: int, touched: set[str]) -> bool:
        rows = connection.execute(
            "SELECT status, cursor_json FROM impacts WHERE principal_scope=? AND pipeline_id=? AND seq>?",
            (*scope.key, seq),
        ).fetchall()
        for row in rows:
            cursor = json.loads(row["cursor_json"])
            if row["status"] == "incomplete" or touched & (set(cursor["lineage"]) | set(cursor["visited"])):
                return True
        return False


@dataclass(slots=True)
class _Check:
    states: dict[str, SourceState]
    reasons: list[Reason] = field(default_factory=list)
    warnings_list: list[Reason] = field(default_factory=list)
    observed: dict[str, str] = field(default_factory=dict)
    # current revision -> source id, for required assumptions that moved
    drift: dict[str, str] = field(default_factory=dict)

    @property
    def warnings(self) -> tuple[Reason, ...]:
        return tuple(self.warnings_list)


_STALE_CODES = frozenset({
    "contract_revision_superseded", "revision_changed", "comparison_failed", "freshness_exceeded",
    "active_hold",
})


def _too_old(item: Assumption, current: SourceState, now: float) -> bool:
    return item.max_age_seconds is not None and now - current.created_at > item.max_age_seconds


def _assumption(row: sqlite3.Row) -> Assumption:
    value = None if row["value_json"] is None else json.loads(row["value_json"])
    return Assumption(
        key=row["key"], source_id=row["source_id"],
        comparison=Comparison(row["op"], row["path"], value),
        expected_revision=row["expected_revision"], max_age_seconds=row["max_age_seconds"],
        required=bool(row["required"]),
    )


def active_contracts(connection: sqlite3.Connection, scope: Scope, task: str) -> list[tuple[str, int]]:
    """``(contract_id, revision)`` of this principal's active contracts for a task, oldest first."""
    rows = connection.execute(
        "SELECT contract_id, revision FROM contracts WHERE principal_scope=? AND pipeline_id=?"
        " AND principal=? AND task=? AND status='active' ORDER BY created_at, rowid",
        (*scope.key, scope.principal, task),
    ).fetchall()
    return [(row["contract_id"], int(row["revision"])) for row in rows]


def contract_set_id(connection: sqlite3.Connection, scope: Scope, task: str) -> str | None:
    """An opaque name for all of this principal's active contracts for a task, as they are now; None without any.

    A revision only counts the changes of one contract, and a new contract
    starts at 1 again. So two readings are about the same agreement only if this
    is equal: it changes when a contract is registered, replaced, retired, held,
    revalidated or renewed, and with every restore of the sidecar and every
    review of one. It is a digest, so it names no contract to who sees it, and it
    is bound to the scope: nobody else's reading has the same one.
    """
    rows = connection.execute(
        "SELECT contract_id, revision, updated_at FROM contracts WHERE principal_scope=? AND pipeline_id=?"
        " AND principal=? AND task=? AND status='active' ORDER BY contract_id",
        (*scope.key, scope.principal, task),
    ).fetchall()
    if not rows:
        return None
    recovery = last_recovery(connection)
    return "cset_" + digest(
        "contract-set/1", *scope.key, scope.principal, task, None if recovery is None else list(recovery),
        [[row["contract_id"], int(row["revision"]), float(row["updated_at"])] for row in rows],
    )


def _incomplete(connection: sqlite3.Connection, scope: Scope) -> bool:
    return connection.execute(
        "SELECT 1 FROM impacts WHERE principal_scope=? AND pipeline_id=? AND status='incomplete' LIMIT 1",
        scope.key,
    ).fetchone() is not None


def bump(connection: sqlite3.Connection, scope: Scope, contract_id: str, now: float) -> int:
    row = connection.execute(
        "UPDATE contracts SET revision=revision+1, updated_at=? WHERE principal_scope=? AND pipeline_id=?"
        " AND contract_id=? RETURNING revision",
        (now, *scope.key, contract_id),
    ).fetchone()
    return int(row["revision"])


def link(
    connection: sqlite3.Connection, scope: Scope, source_id: str, kind: str, dependent_id: str,
    relation: str, *, required: bool, now: float, justification: str | None = None,
) -> None:
    """Add a row to the reverse index. A required link is never weakened."""
    connection.execute(
        "INSERT INTO dependencies VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT DO UPDATE SET"
        " required=max(required, excluded.required)",
        (*scope.key, source_id, kind, dependent_id, relation, int(required), justification, now),
    )


def watch(connection: sqlite3.Connection, scope: Scope, states: Iterable[SourceState], now: float) -> None:
    """Let polling follow these sources. An existing watermark stays: it marks what was handled."""
    connection.executemany(
        "INSERT INTO sources VALUES (?,?,?,?,?) ON CONFLICT DO NOTHING",
        [(*scope.key, state.source_id, state.revision, now) for state in states],
    )


def place_hold(
    state: Sidecar, connection: sqlite3.Connection, scope: Scope, contract_id: str, source_id: str,
    via_id: str, required_revision: str, *, change_id: str, lineage: frozenset[str], again: bool = False,
) -> bool:
    """Open a hold unless the contract already has, or has resolved, this exact change.

    Only the most recent hold on the source counts, so a source that returns
    to an earlier revision is held again. A newer hold replaces an open one.

    ``again`` is for a change that is not in the source: it holds a revision that
    was resolved before as well, unless a hold is open or this change had its own.
    """
    now = state.clock.now()
    marks = ",".join("?" * len(lineage))
    where = ("principal_scope=? AND pipeline_id=? AND contract_id=?"
             f" AND source_id IN ({marks})")
    key = (*scope.key, contract_id, *sorted(lineage))
    latest = connection.execute(
        f"SELECT status, required_revision, change_id FROM holds WHERE {where} ORDER BY rowid DESC LIMIT 1", key
    ).fetchone()
    if latest is not None and (
            latest["status"] == "open" or latest["change_id"] == change_id if again
            else latest["required_revision"] == required_revision):
        return False
    hold_id = f"hld_{uuid4().hex}"
    connection.execute(
        f"UPDATE holds SET status='superseded', closed_at=? WHERE {where} AND status='open'", (now, *key)
    )
    connection.execute(
        "INSERT INTO holds VALUES (?,?,?,?,?,?,?,?,'open',?,NULL,NULL)",
        (*scope.key, hold_id, contract_id, source_id, via_id, required_revision, change_id, now),
    )
    bump(connection, scope, contract_id, now)
    state.audit(connection, scope, "hold_opened", "contract", contract_id, from_state="active",
                to_state="held", hold_id=hold_id, required_revision=required_revision, change_id=change_id)
    return True
