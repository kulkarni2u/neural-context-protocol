"""The one decision about what a protected read may return.

``decide`` is pure. ``Visibility`` loads what it needs from the consistency
sidecar and the NCP store; ``AsyncVisibility`` runs the same loader in a worker
thread, where an async-native store is called back on its own event loop.

Rules, all of which have to pass:

1. the caller is a principal the directory knows now, allowed in the pipeline;
2. the chunk is in that pipeline, or global, and passes the principal's access
   filter and the filter of the selected context policy;
3. nothing the chunk is a version of is held: not itself, not a chunk it was
   merged into, not the original it is a filtered copy of; and it carries no
   quarantine marker of its own. A marker can add a hold but never lift one.

A hold is never the same thing as a stale contract. ``resolve`` knows only
holds; ``validate`` answers for one task and hides nothing from others.

Everything that is left out looks missing. Why it was left out is kept in
``Resolution.internal_reasons`` for tests and operators and must not be put
in a response, a report or a log a caller can read.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import stat
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from enum import Enum
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import anyio.to_thread

from ncp.config import NCPConfig
from ncp.consistency.access import Grant, PrincipalDirectory, Scope, authorize, require_token
from ncp.consistency.clock import Clock, SystemClock
from ncp.consistency.contracts import (
    ContractRegistry, ContractStatus, _incomplete, active_contracts, contract_set_id,
)
from ncp.consistency.errors import ConsistencyError, StateError
from ncp.consistency.sources import AsyncStoreBridge, Sources, revision_token
from ncp.consistency.state import Sidecar, digest, dumps, hold_rows, ids_of_holds
from ncp.consistency.witness import (
    Marks, Position, Record, Standing, StoreWitness, Witness, read_marks, standing,
)
from ncp.context_policy import AccessFilter
from ncp.insights.snapshot import QUARANTINE_MARKERS, UNRESOLVED_REFERENCE
from ncp.integration.binding import expected_binding, read_binding, store_identity
from ncp.types import SubconsciousChunk

if TYPE_CHECKING:
    from ncp.integration.findings import Findings
    from ncp.integration.reads import ProtectedStore
    from ncp.principals import Principal

logger = logging.getLogger(__name__)

# Longest alias or raw_ref chain that is followed. A chunk at the end of a longer one is never returned.
MAX_LINKS = 64
# Refusals kept next to the witness record, for whoever reviews them.
MAX_REFUSALS = 50
# How often a read is settled under the write lock if somebody writes again each time. Then it is refused.
MAX_ROUNDS = 10


class VisibilityUnavailable(ConsistencyError):
    """Holds cannot be checked, so nothing protected may be read. The cause is in ``__cause__``."""

    code = "visibility_unavailable"

    def __init__(self) -> None:
        super().__init__("protected knowledge is unavailable")


class Reason(str, Enum):
    """Internal only: telling a caller why something is missing tells it that it exists."""

    RESTRICTED = "restricted"
    HELD = "held"
    STALE = "stale"
    UNRESOLVED = "unresolved"


@dataclass(frozen=True, slots=True)
class Facts:
    """Everything ``decide`` looks at, loaded beforehand."""

    records: Mapping[str, Mapping[str, Any]]
    aliases: Mapping[str, str]
    # Ids that were looked up, whether or not they exist.
    loaded: frozenset[str]
    held: frozenset[str]


@dataclass(frozen=True, slots=True)
class VisibleRecord:
    """A chunk the caller may read. ``chunk`` is the merged one if ``source_id`` was merged away."""

    source_id: str
    chunk: SubconsciousChunk
    revision: str
    # Superseded, expired or not valid at the requested time. Still readable, no longer current.
    stale: bool = False


@dataclass(frozen=True, slots=True)
class Resolution:
    """What may be read out of the ids that were asked for. The rest is simply not in ``records``."""

    records: Mapping[str, VisibleRecord]
    # False if a chain was cyclic or too long to follow, so absence proves nothing.
    complete: bool = True
    internal_reasons: Mapping[str, Reason] = field(default_factory=dict, repr=False)

    def __contains__(self, source_id: object) -> bool:
        return source_id in self.records

    def may_name(self, reference: str) -> bool:
        """Whether a reference may be shown: to something readable, or to no chunk of this store at all."""
        if reference in self.records:
            return True
        return self.complete and self.internal_reasons.get(reference) is Reason.UNRESOLVED

    def only(self, allows: Callable[[SubconsciousChunk], bool]) -> Resolution:
        """This resolution for a stricter request. What it excludes is as unreadable as anything else."""
        excluded = {source_id for source_id, record in self.records.items() if not allows(record.chunk)}
        if not excluded:
            return self
        return replace(
            self, records={i: record for i, record in self.records.items() if i not in excluded},
            internal_reasons={**self.internal_reasons, **dict.fromkeys(excluded, Reason.RESTRICTED)},
        )


@dataclass(frozen=True, slots=True)
class Boundary:
    """What a scope may see right now, before holds."""

    principal: str
    principal_scope: str
    pipeline_id: str
    access_filter: AccessFilter | None

    @property
    def identity(self) -> str:
        """A digest for cache keys: equal only for the same principal, pipeline and filter."""
        described = None if self.access_filter is None else json.dumps(self.access_filter.describe(), sort_keys=True)
        return digest("read-boundary/1", self.principal_scope, self.principal, self.pipeline_id, described)


@dataclass(frozen=True, slots=True)
class TaskValidation:
    """Whether what a task assumed still holds. A reading: it locks nothing."""

    task_id: str
    status: ContractStatus
    checked_at: float
    # False if this principal has no active contract for the task. Then ``status`` is UNKNOWN.
    registered: bool
    revision: int | None = None
    # ``code`` and, for one assumption, the ``key`` the caller gave it.
    warnings: tuple[tuple[str, str | None], ...] = ()
    authorizes_write: Literal[False] = False
    # Opaque; names every active contract and its revision. Only with VALID. ``revision`` alone does not say which
    # contract it is about: see :func:`ncp.consistency.contracts.contract_set_id`.
    contract_set_id: str | None = None

    @property
    def requires_revalidation(self) -> bool:
        return self.status is not ContractStatus.VALID

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id, "status": self.status.value, "checked_at": self.checked_at,
            "registered": self.registered, "revision": self.revision, "contract_set_id": self.contract_set_id,
            "requires_revalidation": self.requires_revalidation,
            "warnings": [{"code": code} if key is None else {"code": code, "key": key} for code, key in self.warnings],
            "authorizes_write": False,
        }


# -- the decision ---------------------------------------------------------


def intersect_filters(left: AccessFilter | None, right: AccessFilter | None) -> AccessFilter | None:
    """A filter that allows exactly what both allow. An empty set allows nothing."""
    if left is None or right is None:
        return left or right

    def both(a: frozenset | None, b: frozenset | None) -> frozenset | None:
        return b if a is None else a if b is None else a & b

    trusts = [t for t in (left.min_trust, right.min_trust) if t is not None]
    return AccessFilter(
        pipelines=both(left.pipelines, right.pipelines),
        min_trust=max(trusts) if trusts else None,
        require_verified=left.require_verified or right.require_verified,
        allowed_src=both(left.allowed_src, right.allowed_src),
    )


def decide(
    source_id: str, facts: Facts, *, grant: Grant, pipeline_id: str, access_filter: AccessFilter | None, as_of: float,
) -> tuple[VisibleRecord | None, Reason | None, bool]:
    """``(record or None, internal reason, whether every link could be followed)``. Reads nothing."""
    if source_id == UNRESOLVED_REFERENCE:
        return None, Reason.UNRESOLVED, True  # reserved; a chunk of that name would fill in for hidden ones
    chunk_id = source_id
    seen = {chunk_id}
    while chunk_id in facts.aliases:
        chunk_id = facts.aliases[chunk_id]
        if chunk_id in seen:
            return None, Reason.UNRESOLVED, False
        seen.add(chunk_id)
    if chunk_id not in facts.loaded:
        return None, Reason.UNRESOLVED, False
    chunk = _live_chunk(facts, chunk_id)
    if chunk is None:
        return None, Reason.HELD if seen & facts.held else Reason.UNRESOLVED, True
    if not grant.can_see(chunk, pipeline_id) or not (access_filter is None or access_filter.allows_chunk(chunk)):
        return None, Reason.RESTRICTED, True
    if QUARANTINE_MARKERS & set(chunk.conditions):
        return None, Reason.HELD, True
    if seen & facts.held:
        return None, Reason.HELD, True
    # The originals this text was copied from. Only holds matter here, not who may read them.
    # The chain is followed even if nothing is held, so its length does not tell whether something is.
    link = chunk.raw_ref
    copies = {chunk_id}
    while link and link not in copies:
        if link in facts.held:
            return None, Reason.HELD, True
        if link not in facts.loaded:
            return None, Reason.UNRESOLVED, False
        copies.add(link)
        original = _live_chunk(facts, link)
        link = facts.aliases.get(link) or (None if original is None else original.raw_ref)
    stale = chunk.superseded_by is not None or not _valid_at(chunk, as_of)
    return VisibleRecord(source_id, chunk, revision_token(chunk), stale), Reason.STALE if stale else None, True


def _live_chunk(facts: Facts, chunk_id: str) -> SubconsciousChunk | None:
    record = facts.records.get(chunk_id)
    return None if record is None or record.get("tombstoned") else record.get("chunk")


def _valid_at(chunk: SubconsciousChunk, at: float) -> bool:
    return (
        (chunk.expiry is None or chunk.expiry > at)
        and (chunk.valid_from is None or chunk.valid_from <= at)
        and (chunk.valid_to is None or chunk.valid_to > at)
    )


# -- loading --------------------------------------------------------------


class Visibility:
    """Protected reads over one project's store and sidecar.

    Build it in trusted code. ``scope`` has to come from an identity that was
    already authenticated; never take it, or the sidecar path, from a model.

    Nothing is opened until the first read, and the file is checked again on
    each one, so reads recover by themselves once a missing sidecar is back.
    A missing, unsafe, unreadable, outdated or wrongly bound sidecar raises
    :class:`VisibilityUnavailable`. It is never created or migrated here, and
    there is no fallback to the bare store. A file that is older than one this
    object has already read is refused too; after restoring a backup, compare
    its holds with what happened since and start again. A sidecar that is enrolled
    with a ``witness`` (default: the store) is compared with it on every read, so
    an older copy is refused by a new process as well. After ``Sidecar.restore``
    nothing is read until a reviewer has closed the recovery.

    ``strict`` makes the checks of a running answer read every fact each time a
    rule asks for it, as before ``ncp.integration.checks``. The rules are the same,
    and so is when a check is made; it is there to compare with and to go back to.
    """

    def __init__(
        self, sidecar: str | Path, *, store: Any, project: str | Path, directory: PrincipalDirectory,
        clock: Clock | None = None, config: NCPConfig | None = None, strict: bool = False,
        witness: Witness | None = None,
    ) -> None:
        self.path = Path(sidecar).expanduser().absolute()
        self.directory = directory
        self.clock = clock or SystemClock()
        self.strict = strict
        self.sources = Sources(store, config=config)
        self.own_store = store
        self._witness = witness
        self._binding = expected_binding(store, project)
        self._opened: tuple[tuple[int, ...], Sidecar] | None = None
        self._newest = 0

    @property
    def witness(self) -> Witness:
        """Looked up when it is used: ``AsyncVisibility`` replaces ``sources`` after this object is built."""
        return self._witness or StoreWitness(self.sources.store)

    def guard(self, scope: Scope, *, access_filter: AccessFilter | None = None) -> ReadGuard:
        """This policy for one scope. ``access_filter`` narrows the principal's own; it cannot widen it."""
        return ReadGuard(self, scope, access_filter)

    def boundary(self, scope: Scope, *, access_filter: AccessFilter | None = None) -> Boundary:
        grant = authorize(self.directory, scope)
        return Boundary(scope.principal, scope.principal_scope, scope.pipeline_id,
                        intersect_filters(grant.access_filter, access_filter))

    def resolve(
        self, scope: Scope, chunk_ids: Iterable[str], as_of: float | None = None, *,
        access_filter: AccessFilter | None = None,
    ) -> Resolution:
        """The chunks of ``chunk_ids`` this scope may read now.

        ``as_of`` only decides what counts as stale. Access and holds are
        always the current ones: looking at the past does not lift a hold.
        One batch of store reads per link followed, whatever the number of ids.
        """
        grant = authorize(self.directory, scope)
        held = frozenset(self.held_ids(scope))
        ids = [i for i in dict.fromkeys(chunk_ids) if i]
        facts = self._load(ids, held)
        at = self.clock.now() if as_of is None else as_of
        records: dict[str, VisibleRecord] = {}
        reasons: dict[str, Reason] = {}
        complete = True
        for source_id in ids:
            record, reason, followed = decide(
                source_id, facts, grant=grant, pipeline_id=scope.pipeline_id, access_filter=access_filter, as_of=at,
            )
            complete = complete and followed
            if record is not None:
                records[source_id] = record
            if reason is not None:
                reasons[source_id] = reason
        return Resolution(records, complete, reasons)

    def held_ids(self, scope: Scope) -> set[str]:
        """Internal: held ids, with the ids they were merged into. Never show them to a caller."""
        held = set(self.recorded_holds(scope))
        return held | set(self.sources.aliases(held).values())

    def recorded_holds(self, scope: Scope) -> frozenset[str]:
        """Internal: held ids as the sidecar records them, without asking the store."""
        with self.reading(scope) as connection:
            return frozenset(self._open().held_ids(scope, connection))

    def _load(self, ids: list[str], held: frozenset[str]) -> Facts:
        records: dict[str, Mapping[str, Any]] = {}
        aliases: dict[str, str] = {}
        loaded: set[str] = set()
        frontier = set(ids)
        for _ in range(MAX_LINKS):
            if not frontier:
                break
            batch = sorted(frontier)
            found = self.sources.records(batch)
            records.update(found)
            aliases.update(self.sources.aliases(batch))
            loaded |= frontier
            frontier = {aliases[i] for i in batch if i in aliases}
            frontier |= {r["chunk"].raw_ref for r in found.values() if r.get("chunk") is not None
                         and r["chunk"].raw_ref}
            frontier -= loaded
        return Facts(records, aliases, frozenset(loaded), held)

    def validate(self, scope: Scope, task_id: str, revision: int | None = None, *,
                 record: bool = True) -> TaskValidation:
        """Re-check every active contract this principal has for a task; the worst one counts.

        ``revision`` is the revision of the newest contract the caller holds;
        an older one is STALE. It says nothing about which contract that is: a
        replacement starts at revision 1 again, so a caller that has to know
        whether it is still the same agreement compares ``contract_set_id``.
        Drift found here is recorded as a hold on the
        contract, as :meth:`ncp.consistency.Consistency.validate` does, unless
        ``record`` is False.

        The sidecar is read several times for this and may be replaced in
        between. So VALID takes one more read, compared with the witness, that
        shows the same contracts and no newer hold. If it does not, everything
        is asked once more; if it still does not, the answer is UNKNOWN.
        """
        require_token(task_id, "task_id")
        authorize(self.directory, scope)
        for _ in range(2):
            answer, stands = self._validate(scope, task_id, revision, record)
            if stands:
                return answer
        return replace(answer, status=ContractStatus.UNKNOWN, contract_set_id=None,
                       warnings=tuple(sorted((*answer.warnings, ("state_changed", None)), key=_by_code)))

    def _validate(self, scope: Scope, task_id: str, revision: int | None, record: bool) -> tuple[TaskValidation, bool]:
        """An answer, and whether it stands: False only for VALID, if the sidecar no longer shows what it rests on."""
        with self.reading(scope) as connection:
            active = active_contracts(connection, scope, task_id)
            identity = contract_set_id(connection, scope, task_id)
            held = frozenset(ids_of_holds(hold_rows(connection, scope)))
        with _unavailable():
            contracts = ContractRegistry(self._open(), _Holding(self.sources, held), self.directory, self.clock)
            checks = [
                contracts.validate(
                    contract_id, current if revision is None or index < len(active) - 1 else revision, scope=scope,
                    record=record)
                for index, (contract_id, current) in enumerate(active)
            ]
        now = self.clock.now()
        if not checks:
            return TaskValidation(
                task_id, ContractStatus.UNKNOWN, now, False, None, (("contract_unavailable", None),)), True
        found = {
            # A hold looks like any other source that cannot be read.
            ("evidence_unavailable" if reason.code == "evidence_held" else reason.code, reason.key)
            for check in checks for reason in (*check.reasons, *check.warnings)
        }
        answer = TaskValidation(
            task_id, max((c.status for c in checks), key=_SEVERITY.index), now, True, checks[-1].contract_revision,
            tuple(sorted(found, key=_by_code)),
        )
        if answer.requires_revalidation:
            return answer, True
        with self.reading(scope) as connection:
            # The same identity means the same contracts at the same revisions.
            return replace(answer, contract_set_id=identity), (
                contract_set_id(connection, scope, task_id) == identity and not _incomplete(connection, scope)
                and ids_of_holds(hold_rows(connection, scope)) <= held)

    def require_store(self, store: Any) -> None:
        """Refuse to judge the rows of another store than the one the sidecar is bound to."""
        with _unavailable():
            if store is self.own_store or store is self.sources.store:
                return
            if store_identity(store) != self._binding["store"]:
                raise StateError("the guard belongs to another store")

    @contextmanager
    def reading(
        self, scope: Scope, *, witnessed: bool = True, recorded: tuple[str | None] | None = None,
    ) -> Iterator[sqlite3.Connection]:
        """Internal: one read of the checked sidecar, so binding and rows are from the same moment.

        ``witnessed=False`` is for a caller that ends with a witnessed read before it relies on this one.
        ``recorded`` is the record in the witness, if the caller has read it already, in this same check.
        It may be a little old: a commit since then puts the sidecar ahead of it, which is looked at again.
        """
        with _unavailable():
            settled: Position | None = None
            for _ in range(MAX_ROUNDS):
                # Before the sidecar is opened, because an open read keeps others from writing.
                record = self._recorded(recorded) if witnessed else None
                recorded = None
                with self._open().read() as connection:
                    marks = self._check(connection, scope)
                    if not witnessed or marks.at == settled or self._agrees(marks, record):
                        yield connection
                        return
                settled = self._settle(scope)
            raise StateError("the sidecar changed each time it was compared with its witness")

    def _recorded(self, known: tuple[str | None] | None = None) -> Record | None:
        """What the witness knows. ``known`` is what it says, if it was asked already."""
        raw = self.witness.read(self._binding["project"]) if known is None else known[0]
        return None if raw is None else Record.from_json(raw)

    def _agrees(self, marks: Marks, record: Record | None) -> bool:
        """Compare, and once more with a new record: a writer may have finished in between. No other can commit now."""
        found = self._standing(marks, record)
        if found is Standing.UNRESOLVED:  # a writer may be waiting for this read to end
            return False
        return found.ok or self._standing(marks, self._recorded()).ok

    def _standing(self, marks: Marks, record: Record | None) -> Standing:
        return standing(marks.enrolment, marks.at, record, self.witness)

    def _settle(self, scope: Scope) -> Position:
        """Compare while no writer is between its reservation and its commit, and refuse if it is no better.

        Returns where the sidecar was then. A read opened later may find another file or a newer one.
        """
        with self._open().exclusive() as connection:
            marks = self._check(connection, scope)
            record = self._recorded()
            found = self._standing(marks, record)
        if not found.ok:
            self._note(found, marks.at, record)
            raise StateError(f"the sidecar does not match its witness: {found.value}")
        return marks.at

    def project_in(self, store: Any) -> str | None:
        """Internal: the key of the witness record if it is kept in ``store``, so that it can be read along."""
        witness = self.witness
        return self._binding["project"] if type(witness) is StoreWitness and witness._store is store else None

    def _note(self, found: Standing, at: Position, record: Record | None) -> None:
        """Leave a trace of a refusal: numbers only, each refusal once. It never gets in the way of the refusal."""
        refusal = {
            "standing": found.value, "seq": at.seq, "intended": None if record is None else record.intended.seq,
            "confirmed": None if record is None else record.confirmed.seq,
        }
        logger.warning("protected reads refused: sidecar %s (seq=%s, intended=%s, confirmed=%s)", *refusal.values())
        key = f"refused:{self._binding['project']}"
        try:
            for _ in range(3):
                raw = self.witness.read(key)
                noted = [] if raw is None else json.loads(raw)
                if any({**entry, "at": None} == {**refusal, "at": None} for entry in noted):
                    return
                noted.append({"at": self.clock.now(), **refusal})
                if self.witness.advance(key, raw, dumps(noted[-MAX_REFUSALS:])):
                    return
        except Exception as exc:
            logger.warning("the refusal could not be noted (%s)", type(exc).__name__)

    def _open(self) -> Sidecar:
        info = os.lstat(self.path)
        seen = (info.st_dev, info.st_ino, stat.S_IFMT(info.st_mode), stat.S_IMODE(info.st_mode), info.st_uid)
        opened = self._opened  # one read: other threads may replace it
        if opened is None or opened[0] != seen:
            opened = self._opened = (seen, Sidecar(self.path, clock=self.clock, create=False, witness=self.witness))
        return opened[1]

    def _check(self, connection: sqlite3.Connection, scope: Scope) -> Marks:
        if read_binding(connection, scope.principal_scope) != self._binding:
            raise StateError("the sidecar is not bound to this project and store")
        # Nobody can write during this read (rollback journal), so a lower number is an older file.
        marks = read_marks(connection)
        if marks.at.seq < self._newest:
            raise StateError("the sidecar was replaced by an older copy")
        self._newest = marks.at.seq
        marks.require_reviewed()
        return marks


class _Holding(Sources):
    """:class:`Sources` with the holds of one read that was compared with the witness, whatever the file shows later."""

    def __init__(self, sources: Sources, recorded: frozenset[str]) -> None:
        super().__init__(sources.store, config=sources.config)
        self._recorded = recorded

    def held(self, state: Sidecar, scope: Scope) -> set[str]:
        return {*self._recorded, *self.aliases(self._recorded).values()}


def _by_code(warning: tuple[str, str | None]) -> tuple[str, str]:
    return warning[0], warning[1] or ""


_SEVERITY = [ContractStatus.VALID, ContractStatus.UNKNOWN, ContractStatus.STALE, ContractStatus.EXPIRED]


@contextmanager
def _unavailable() -> Iterator[None]:
    """Any failure to read the sidecar, a damaged row included, stops the read."""
    try:
        yield
    except (StateError, OSError, ValueError) as exc:
        raise VisibilityUnavailable() from exc


@dataclass(frozen=True, slots=True)
class ReadGuard:
    """A :class:`Visibility` for one principal in one pipeline. This is what readers are given."""

    visibility: Visibility
    scope: Scope
    access_filter: AccessFilter | None = None

    def narrowed(self, access_filter: AccessFilter | None) -> ReadGuard:
        """This guard for a request that asks for less."""
        return replace(self, access_filter=intersect_filters(self.access_filter, access_filter))

    def require_store(self, store: Any) -> None:
        self.visibility.require_store(store)

    def boundary(self) -> Boundary:
        return self.visibility.boundary(self.scope, access_filter=self.access_filter)

    def agent_id(self) -> str:
        """The agent this principal acts as: its own name if it is not tied to one."""
        return authorize(self.visibility.directory, self.scope).agent_id

    def held_ids(self) -> set[str]:
        """Internal: every id that is held in this scope."""
        return self.visibility.held_ids(self.scope)

    def principal(self) -> Principal:
        """The authenticated caller, as the directory has it now, and only while the sidecar can be read."""
        self.visibility.recorded_holds(self.scope)
        return authorize(self.visibility.directory, self.scope).principal

    def store(self) -> ProtectedStore:
        """The store, limited to what this scope may read."""
        from ncp.integration.reads import ProtectedStore

        return ProtectedStore(self)

    def resolve(self, chunk_ids: Iterable[str], as_of: float | None = None) -> Resolution:
        return self.visibility.resolve(self.scope, chunk_ids, as_of, access_filter=self.access_filter)

    @property
    def own_store(self) -> Any:
        """The store itself, for trusted code that applies this guard. Unguarded.

        For an async-native store it works only in the worker threads of ``AsyncReadGuard.call``.
        """
        return self.visibility.sources.store

    def findings(self) -> Findings:
        """Open holds and unresolved impacts this principal may know of, for ``rank_issues``."""
        from ncp.integration.findings import load_findings

        return load_findings(self)

    def validate(self, task_id: str, revision: int | None = None, *, record: bool = True) -> TaskValidation:
        return self.visibility.validate(self.scope, task_id, revision, record=record)


class AsyncVisibility:
    """:class:`Visibility` with awaitable methods, over any store. An async-native one must be open."""

    def __init__(self, sidecar: str | Path, *, store: Any, project: str | Path, **options: Any) -> None:
        self._sync = Visibility(sidecar, store=store, project=project, **options)
        if hasattr(store, "async_get_chunk_records_by_ids"):
            self._sync.sources = Sources(AsyncStoreBridge(store), config=options.get("config"))

    def guard(self, scope: Scope, *, access_filter: AccessFilter | None = None) -> AsyncReadGuard:
        return AsyncReadGuard(self._sync.guard(scope, access_filter=access_filter))

    async def resolve(
        self, scope: Scope, chunk_ids: Iterable[str], as_of: float | None = None, *,
        access_filter: AccessFilter | None = None,
    ) -> Resolution:
        return await self.guard(scope, access_filter=access_filter).resolve(chunk_ids, as_of)

    async def validate(self, scope: Scope, task_id: str, revision: int | None = None) -> TaskValidation:
        return await self.guard(scope).validate(task_id, revision)


@dataclass(frozen=True, slots=True)
class AsyncReadGuard:
    """:class:`ReadGuard`, awaitable. The rules run in a worker thread, off the event loop."""

    sync: ReadGuard

    @property
    def scope(self) -> Scope:
        return self.sync.scope

    def require_store(self, store: Any) -> None:
        self.sync.visibility.require_store(store)

    async def call(self, function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Run a synchronous guarded reader, such as ``ncp.get_context`` or ``ncp.run``, with this guard."""
        return await anyio.to_thread.run_sync(partial(function, *args, guard=self.sync, **kwargs))

    @property
    def own_store(self) -> Any:
        return self.sync.visibility.own_store

    async def findings(self) -> Findings:
        return await anyio.to_thread.run_sync(self.sync.findings)

    async def boundary(self) -> Boundary:
        return await anyio.to_thread.run_sync(self.sync.boundary)

    async def resolve(self, chunk_ids: Iterable[str], as_of: float | None = None) -> Resolution:
        return await anyio.to_thread.run_sync(partial(self.sync.resolve, list(chunk_ids), as_of))

    async def validate(self, task_id: str, revision: int | None = None) -> TaskValidation:
        return await anyio.to_thread.run_sync(partial(self.sync.validate, task_id, revision))
