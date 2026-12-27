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
"""

from __future__ import annotations

import copy
import sqlite3
import time
from collections.abc import Iterable, Sequence
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from ncp.consistency.access import Scope, authorize
from ncp.consistency.contracts import ContractRegistry, _incomplete, active_contracts
from ncp.consistency.sources import Sources
from ncp.consistency.state import Sidecar, hold_rows, ids_of_holds
from ncp.integration.visibility import Visibility, _unavailable

if TYPE_CHECKING:
    from ncp.integration.reads import Basis, ProtectedStore, Shown


class FactsOnce(Sources):
    """:class:`Sources` that asks the store for each id at most once. Made for one check, then dropped."""

    def __init__(self, sources: Sources, recorded_holds: frozenset[str]) -> None:
        super().__init__(sources.store, config=sources.config)
        self._recorded_holds = recorded_holds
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
        self.aliases([*ids, *self._recorded_holds])

    def held_now(self) -> set[str]:
        """The recorded holds and what they were merged into. Built once; do not change it."""
        if self._held is None:
            self._held = {*self._recorded_holds, *self.aliases(self._recorded_holds).values()}
        return self._held

    def held(self, state: Sidecar, scope: Scope) -> set[str]:
        return self.held_now()


class _Loaded(Visibility):
    """A :class:`Visibility` over facts that are loaded already. It does not open the sidecar."""

    def __init__(self, visibility: Visibility, facts: FactsOnce) -> None:
        vars(self).update(vars(visibility))
        self.sources: FactsOnce = facts

    def held_ids(self, scope: Scope) -> set[str]:
        return self.sources.held_now()


def still_supported(
    store: ProtectedStore, shown: Shown, basis: Basis, *, as_of: float | None = None, task_id: str | None = None,
) -> bool | None:
    """Whether everything an answer rests on, and the contract of its task, is as it was.

    If the answer is, but a source of the task has changed, that is recorded as a
    hold on the contract, as :meth:`ReadGuard.validate` does.

    None if a hold or a contract changed while this was being found out. It may
    concern something else, so the caller has to ask the strict path.
    """
    guard, visibility, scope = store.guard, store.guard.visibility, store.guard.scope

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

    reader = copy.copy(store)
    reader.guard = replace(guard, visibility=_Loaded(visibility, facts))
    if not basis.supported_by(reader.basis_of(shown, as_of)):
        return False
    if task_id is not None:
        with _unavailable():
            now = visibility.clock.now()
            grant = authorize(visibility.directory, scope)
            valid = bool(contracts) and not unfinished
            for loaded in contracts:  # all of them, as each keeps its own holds
                if loaded is None or loaded[0].expires_at <= now:
                    valid = False
                    continue
                contract, holds_open = loaded
                check = registry._check(contract, scope, grant)
                if check.drift:  # what was seen here, not a second reading: the source may be changed back by then
                    registry._record_drift(contract, check, scope)
                valid = valid and not holds_open and not check.reasons
        if not valid:
            return False
    with visibility.reading(scope) as connection:
        return True if recorded(connection) == before else None
