"""One check of a running answer, with each fact read once.

:class:`~ncp.integration.reads.Emission` asks before every piece whether the
answer may go on. The rules for that are in ``ProtectedStore.basis_of``,
``decide`` and ``ContractRegistry``; asked one after the other, each of them
loads the same holds again. Here the facts are read together and handed to the
same rules:

1. the sidecar, in one transaction, which ends before the store is asked
   because an open read keeps others from writing;
2. the store: records first, then what was merged into what, so a merge that is
   committed before that second read is noticed;
3. the sidecar once more. If a hold or a contract of the task changed while the
   store was being read, the strict path decides.

A hold or a contract is therefore noticed up to the end of a check, like in the
strict path. A change in the store that is committed after step 2 is noticed by
the next check; the strict path, which asks the store more often, may see it in
this one. Whatever was committed before a check began is always noticed.

Nothing outlives a check. No verdict is reused, and no counter is trusted to
tell that nothing changed. ``Visibility(..., strict=True)`` goes back to asking
one after the other.

Either way, a changed source that a contract of the task requires is recorded as
a hold, from the reading that showed the change. A second reading could find it
changed back.
"""

from __future__ import annotations

import copy
import sqlite3
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from ncp.consistency.access import Scope, authorize
from ncp.consistency.contracts import Contract, ContractRegistry, _incomplete, active_contracts
from ncp.consistency.sources import Sources, revision_token
from ncp.consistency.state import Sidecar, hold_rows, ids_of_holds
from ncp.integration.visibility import Visibility, _unavailable

if TYPE_CHECKING:
    from ncp.integration.reads import Basis, ProtectedStore, Shown


class FactsOnce(Sources):
    """:class:`Sources` that asks the store for each id at most once. Made for one check, then dropped."""

    def __init__(self, sources: Sources, recorded_holds: frozenset[str] = frozenset()) -> None:
        super().__init__(sources.store, config=sources.config)
        self.recorded_holds = recorded_holds
        self._held: set[str] | None = None
        self._records: dict[str, dict[str, Any]] = {}
        self._loaded_at: dict[str, float] = {}
        self._keepers: dict[str, str] = {}
        self._asked: dict[str, set[str]] = {"records": set(), "aliases": set()}

    def _new(self, kind: str, ids: Iterable[str]) -> list[str]:
        new = [i for i in dict.fromkeys(ids) if i and i not in self._asked[kind]]
        self._asked[kind].update(new)
        return new

    def records(self, ids: Iterable[str]) -> dict[str, dict[str, Any]]:
        wanted = list(ids)
        new = self._new("records", wanted)
        self._loaded_at.update(dict.fromkeys(new, time.time()))  # before the store is asked: rather too old than too young
        self._records.update(super().records(new))
        return {i: self._records[i] for i in wanted if i in self._records}

    def keep(self, records: Mapping[str, dict[str, Any]]) -> None:
        """Take over what somebody else has read, so it is not asked for again."""
        self._asked["records"].update(records)
        self._records.update(records)

    def _read_at(self, chunk_id: str, now: float) -> float:
        return self._loaded_at.get(chunk_id, now)

    def aliases(self, ids: Iterable[str]) -> dict[str, str]:
        wanted = list(ids)
        self._keepers.update(super().aliases(self._new("aliases", wanted)))
        out: dict[str, str] = {}
        for merged in wanted:  # the whole chain of each, as the store returns it
            while merged in self._keepers and merged not in out:
                out[merged] = self._keepers[merged]
                merged = out[merged]
        return out

    def load(self, ids: Sequence[str]) -> None:
        """What is known to be needed, in as few queries as possible. The rules may still ask for more."""
        self.records(ids)
        self.aliases([*ids, *self.recorded_holds])

    def held_now(self) -> set[str]:
        """The recorded holds and what they were merged into. Built once; do not change it."""
        if self._held is None:
            self._held = {*self.recorded_holds, *self.aliases(self.recorded_holds).values()}
        return self._held

    def held(self, state: Sidecar, scope: Scope) -> set[str]:
        return self.held_now()


class Remembering(Sources):
    """:class:`Sources` that asks the store every time, as the strict path does, and keeps what it saw in ``facts``.

    An id may be read more than once. A version other than the one in ``revisions`` is not forgotten for a later one.
    """

    def __init__(self, sources: Sources, revisions: Mapping[str, str]) -> None:
        super().__init__(sources.store, config=sources.config)
        self.facts = FactsOnce(sources)
        self._revisions = revisions
        self._changed: set[str] = set()

    def records(self, ids: Iterable[str]) -> dict[str, dict[str, Any]]:
        found = super().records(ids)
        self.facts.keep({i: record for i, record in found.items() if i not in self._changed})
        self._changed.update(
            i for i, record in found.items()
            if record.get("chunk") is not None
            and revision_token(record["chunk"]).rpartition("@")[2] != self._revisions.get(i))
        return found


class _Over(Visibility):
    """A :class:`Visibility` that reads the store through other :class:`Sources`."""

    def __init__(self, visibility: Visibility, sources: Sources) -> None:
        vars(self).update(vars(visibility))
        self.sources = sources


class _Loaded(_Over):
    """The same over facts that are loaded already. It does not open the sidecar."""

    sources: FactsOnce

    def held_ids(self, scope: Scope) -> set[str]:
        return self.sources.held_now()


def _reading(store: ProtectedStore, visibility: Visibility) -> ProtectedStore:
    reader = copy.copy(store)
    reader.guard = replace(store.guard, visibility=visibility)
    return reader


def _all_valid(
    registry: ContractRegistry, contracts: Sequence[tuple[Contract, list[sqlite3.Row]] | None], scope: Scope,
) -> bool:
    """Whether every contract holds. A changed source is recorded as a hold on each contract that requires it."""
    now = registry.clock.now()
    grant = authorize(registry.directory, scope)
    valid = bool(contracts)
    for loaded in contracts:  # all of them, as each keeps its own holds
        if loaded is None or loaded[0].expires_at <= now:
            valid = False
            continue
        contract, holds_open = loaded
        check = registry._check(contract, scope, grant)
        if check.drift:  # what was seen here, not a second reading: the source may be changed back by then
            registry._record_drift(contract, check, scope)
        valid = valid and not holds_open and not check.reasons
    return valid


def basis_as_remembered(
    store: ProtectedStore, shown: Shown, basis: Basis, as_of: float | None,
) -> tuple[Basis | None, FactsOnce]:
    """What the answer rests on now, each fact read again whenever a rule asks, and what was read for it."""
    visibility = store.guard.visibility
    sources = Remembering(visibility.sources, basis.revisions)
    return _reading(store, _Over(visibility, sources)).basis_of(shown, as_of), sources.facts


def hold_changes(store: ProtectedStore, task_id: str, facts: FactsOnce) -> None:
    """Record for the contracts of a task what ``facts`` already show to have changed."""
    visibility, scope = store.guard.visibility, store.guard.scope
    with visibility.reading(scope) as connection:
        facts.recorded_holds = frozenset(ids_of_holds(hold_rows(connection, scope)))
        registry = ContractRegistry(visibility._open(), facts, visibility.directory, visibility.clock)
        contracts = [registry._load(connection, scope, contract_id)
                     for contract_id, _ in active_contracts(connection, scope, task_id)]
    with _unavailable():
        _all_valid(registry, contracts, scope)


def still_supported(
    store: ProtectedStore, shown: Shown, basis: Basis, *, as_of: float | None = None, task_id: str | None = None,
) -> bool | None:
    """Whether everything an answer rests on, and the contract of its task, is as it was.

    If a source that the contract requires has changed, that is recorded as a hold,
    as :meth:`ReadGuard.validate` does.

    None if a hold or a contract changed while this was being found out. It may
    concern something else, so the caller has to ask the strict path.
    """
    visibility, scope = store.guard.visibility, store.guard.scope

    def recorded(connection: sqlite3.Connection) -> tuple[list[str], list[tuple[str, int]], bool]:
        """Holds, contracts of the task in their revision, and whether an impact walk is unfinished."""
        if task_id is None:
            return hold_rows(connection, scope), [], False
        return hold_rows(connection, scope), active_contracts(connection, scope, task_id), _incomplete(connection, scope)

    authorize(visibility.directory, scope)
    with visibility.reading(scope) as connection:
        before = recorded(connection)
        holds, active, unfinished = before
        facts = FactsOnce(visibility.sources, frozenset(ids_of_holds(holds)))
        registry = ContractRegistry(visibility._open(), facts, visibility.directory, visibility.clock)
        contracts = [registry._load(connection, scope, contract_id) for contract_id, _ in active]
    assumed = [a.source_id for loaded in contracts if loaded for a in loaded[0].assumptions]
    facts.load([*basis.revisions, *assumed])

    now = _reading(store, _Loaded(visibility, facts)).basis_of(shown, as_of)
    valid = True
    if task_id is not None:  # also if the answer has to stop anyway: its task may rest on what changed
        with _unavailable():
            valid = _all_valid(registry, contracts, scope) and not unfinished
    if not valid or not basis.supported_by(now):
        return False
    with visibility.reading(scope) as connection:
        return True if recorded(connection) == before else None
