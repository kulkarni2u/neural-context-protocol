"""Feature 01: causal invalidation.

``ingest`` finds what a changed source affects and opens holds, together with
the warnings to send, in one sidecar transaction. It never edits or retracts
a chunk. The walk is breadth-first and bounded; what is left over is saved
and continued with ``resume``.

Followed: registered required dependencies, and ``derived_from`` edges of at
least ``min_weight``. Listed as review candidates but not followed:
``caused_by``, ``refines``, ``supports`` and ``contradicts`` edges, light
``derived_from`` edges, and optional dependencies.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

from ncp.consistency.access import (
    PrincipalDirectory, Scope, authorize, in_pipeline, require_text, require_token,
)
from ncp.consistency.changes import record_changes
from ncp.consistency.clock import Clock
from ncp.consistency.contracts import link, place_hold, watch
from ncp.consistency.errors import (
    ChangeConflict, EvidenceUnavailable, InvalidInput, NotFound, RevisionConflict,
)
from ncp.consistency.sources import (
    SourceState, Sources, require_revision, revision_token, token_head,
)
from ncp.consistency.state import Sidecar, digest, dumps

FOLLOWED = "derived_from"
CANDIDATES = ("caused_by", "refines", "supports", "contradicts")
MAX_PENDING = 200


@dataclass(frozen=True, slots=True)
class WalkLimits:
    max_nodes: int = 500
    max_depth: int = 16
    # Edges read per node. A node with more is retried with a doubled limit on resume.
    max_edges: int = 200
    min_weight: float = 0.5

    def __post_init__(self) -> None:
        if min(self.max_nodes, self.max_depth, self.max_edges) < 1:
            raise InvalidInput("walk limits must be at least 1")


@dataclass(frozen=True, slots=True)
class ImpactResult:
    change_id: str
    impact_ref: str
    source_id: str
    # None when the caller may not read the current version.
    current_revision: str | None
    # The caller's own contracts; a reviewer sees everyone's.
    impacted_contracts: tuple[str, ...]
    # Affected chunk ids the caller may see, each once, and their revisions.
    affected_ids: tuple[str, ...]
    affected_revisions: dict[str, str]
    pending_checks: tuple[dict[str, str], ...]
    incomplete: bool
    out_of_order: bool
    replayed: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "change_id": self.change_id, "impact_ref": self.impact_ref, "source_id": self.source_id,
            "current_revision": self.current_revision,
            "impacted_contracts": list(self.impacted_contracts), "affected_ids": list(self.affected_ids),
            "affected_revisions": dict(self.affected_revisions),
            "pending_checks": [dict(p) for p in self.pending_checks], "incomplete": self.incomplete,
            "out_of_order": self.out_of_order, "replayed": self.replayed,
        }


@dataclass(slots=True)
class Walk:
    """Resumable state of one impact, stored as JSON in ``impacts.cursor_json``."""

    lineage: list[str]
    frontier: list[list[Any]]  # [chunk_id, edge_limit]
    visited: dict[str, str] = field(default_factory=dict)  # chunk id -> revision
    pending: list[dict[str, str]] = field(default_factory=list)
    contracts: list[str] = field(default_factory=list)
    changed: bool = True

    def add_pending(self, entry: dict[str, str]) -> None:
        if entry in self.pending or len(self.pending) > MAX_PENDING:
            return
        full = len(self.pending) == MAX_PENDING
        self.pending.append({"id": "*", "reason": "pending_checks_truncated"} if full else entry)

    def to_json(self) -> str:
        return dumps({name: getattr(self, name) for name in self.__slots__})

    @classmethod
    def from_json(cls, raw: str) -> Walk:
        return cls(**json.loads(raw))


@dataclass(frozen=True, slots=True)
class Committed:
    """What the notifier needs, handed over inside the impact transaction."""

    event_id: str
    impact_ref: str
    source_id: str
    affected_revision: str
    lineage: frozenset[str]
    affected: frozenset[str]
    contract_owners: tuple[str, ...]
    # Whatever ``IntentPlanner.prepare`` returned for this pass.
    prepared: Any = None


class IntentPlanner(Protocol):
    def prepare(self, scope: Scope, chunk_ids: frozenset[str]) -> Any:
        """Slow or fallible lookups, done before the transaction. Must not raise."""

    def enqueue(self, connection: sqlite3.Connection, scope: Scope, impact: Committed) -> None:
        """Queue warnings in the transaction that opens the holds."""


class ImpactEngine:
    def __init__(
        self, state: Sidecar, sources: Sources, directory: PrincipalDirectory, clock: Clock,
        *, limits: WalkLimits | None = None, planner: IntentPlanner | None = None,
    ) -> None:
        self.state = state
        self.sources = sources
        self.directory = directory
        self.clock = clock
        self.limits = limits or WalkLimits()
        self.planner = planner

    # -- registered dependencies -----------------------------------------

    def add_dependency(
        self, source_id: str, dependent_id: str, *, scope: Scope, required: bool, justification: str
    ) -> None:
        """Register that ``dependent_id`` (a chunk) relies on ``source_id`` (a chunk)."""
        grant = authorize(self.directory, scope)
        require_token(source_id, "source_id")
        require_token(dependent_id, "dependent_id")
        require_text(justification, "justification", limit=300)
        if source_id == dependent_id:
            raise InvalidInput("a chunk cannot depend on itself")
        states = self.sources.resolve_many(
            [source_id, dependent_id], lambda c: grant.can_see(c, scope.pipeline_id), now=self.clock.now()
        )
        if not all(s.available for s in states.values()):
            raise EvidenceUnavailable("both ends of a dependency must be readable")
        with self.state.transaction() as connection:
            now = self.clock.now()
            link(connection, scope, source_id, "item", dependent_id, "requires", required=required,
                 now=now, justification=justification)
            watch(connection, scope, [states[source_id]], now)
            self.state.audit(connection, scope, "dependency_added", "source", source_id,
                             reason=justification, dependent_id=dependent_id, required=required)

    # -- ingest ----------------------------------------------------------

    def ingest(
        self, change_id: str, source: str, old_rev: str, new_rev: str, scope: Scope,
        *, limits: WalkLimits | None = None,
    ) -> ImpactResult:
        """Record one change and hold what depends on it. Replays are harmless.

        The event is a hint: the store is read again, and holds require the
        revision found there, so late or reordered events cannot bind a
        contract to an outdated revision.
        """
        authorize(self.directory, scope)
        require_token(change_id, "change_id")
        require_token(source, "source")
        require_revision(old_rev, "old_rev")
        require_revision(new_rev, "new_rev")
        payload = digest(source, old_rev, new_rev)
        existing = self._row(scope, change_id)
        if existing is not None:
            return self._replay(existing, payload, scope)

        current = self.sources.resolve(source, self._view(scope), now=self.clock.now())
        lineage = self.sources.lineage(current)
        current_revision = current.revision or f"{source}@{'0' * 16}"
        changed, in_place = self._assess(scope, lineage, current, current_revision, old_rev)
        walk = Walk(sorted(lineage), [], changed=changed)
        if not current.available:
            walk.add_pending({"id": source, "reason": "source_unavailable"})
        if walk.changed:
            # Children of the new head were made from the new version, unless the
            # head was rewritten in place and is itself the old version.
            fresh_head = current.available and not in_place
            for chunk_id in sorted(lineage):
                walk.visited[chunk_id] = current_revision
                if not (fresh_head and chunk_id == current.chain[-1]):
                    walk.frontier.append([chunk_id, (limits or self.limits).max_edges])
        else:
            walk.add_pending({"id": source, "reason": "announced_revision_not_observed"})
        affected = {**walk.visited, **self._advance(walk, scope, limits or self.limits)}
        prepared = self._prepare(scope, walk, affected)
        with self.state.transaction() as connection:
            raced = connection.execute(
                "SELECT * FROM impacts WHERE principal_scope=? AND pipeline_id=? AND change_id=?",
                (*scope.key, change_id),
            ).fetchone()
            if raced is None:
                impact_ref = "imp_" + digest(*scope.key, change_id)[:24]
                now = self.clock.now()
                self._commit(connection, scope, walk, affected, source, current_revision, change_id,
                             impact_ref, prepared, 1)
                connection.execute(
                    "INSERT INTO impacts (principal_scope, pipeline_id, change_id, impact_ref, payload_sha256,"
                    " actor, source_id, old_revision, new_revision, current_revision, out_of_order, status,"
                    " walk_revision, cursor_json, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,1,?,?,?)",
                    (*scope.key, change_id, impact_ref, payload, scope.principal, source, old_rev, new_rev,
                     current_revision, int(current_revision != new_rev),
                     "incomplete" if walk.frontier else "complete", walk.to_json(), now, now),
                )
                if walk.changed:
                    # Only a walk may move the watermark: otherwise polling would
                    # take a change nobody followed up for one already handled.
                    connection.execute(
                        "INSERT INTO sources VALUES (?,?,?,?,?) ON CONFLICT DO UPDATE SET"
                        " revision=excluded.revision, checked_at=excluded.checked_at",
                        (*scope.key, source, current.revision, now),
                    )
                self.state.audit(connection, scope, "impact_recorded", "impact", change_id,
                                 to_state="incomplete" if walk.frontier else "complete",
                                 source_id=source, current_revision=current_revision,
                                 contracts=len(walk.contracts))
        row = self._row(scope, change_id)
        assert row is not None
        return self._result(row, scope) if raced is None else self._replay(row, payload, scope)

    def _assess(
        self, scope: Scope, lineage: frozenset[str], current: SourceState, current_revision: str, old_rev: str
    ) -> tuple[bool, bool]:
        """Whether there is a change to follow up, and whether the head was rewritten in place.

        An announcement alone does not hold anybody's contract. If every known
        id of the source was last handled at the current revision, ``old_rev``
        must be a version the store still has.
        """
        if current_revision == old_rev:
            return False, False
        with self.state.read() as connection:
            rows = connection.execute(
                "SELECT revision FROM sources WHERE principal_scope=? AND pipeline_id=?"
                " AND source_id IN (SELECT value FROM json_each(?))", (*scope.key, dumps(sorted(lineage))),
            ).fetchall()
        handled = [row["revision"] for row in rows]
        old_head = token_head(old_rev)
        if handled and all(revision == current.revision for revision in handled):
            record = self.sources.records([old_head]).get(old_head) if old_head in lineage else None
            chunk = None if record is None else record.get("chunk")
            if chunk is None or revision_token(chunk) != old_rev:
                return False, False
        head = current.chain[-1] if current.available else None
        in_place = old_head == head or any(
            r is not None and r != current.revision and token_head(r) == head for r in handled
        )
        return True, in_place

    def resume(self, change_id: str, scope: Scope, *, limits: WalkLimits | None = None) -> ImpactResult:
        """Continue a truncated walk from its saved frontier."""
        authorize(self.directory, scope)
        row = self._row(scope, change_id)
        if row is None:
            raise NotFound("impact not found")
        if row["status"] == "complete":
            return self._result(row, scope, replayed=True)
        walk = Walk.from_json(row["cursor_json"])
        affected = self._advance(walk, scope, limits or self.limits)
        prepared = self._prepare(scope, walk, affected)
        with self.state.transaction() as connection:
            self._commit(connection, scope, walk, affected, row["source_id"], row["current_revision"],
                         change_id, row["impact_ref"], prepared, row["walk_revision"] + 1)
            updated = connection.execute(
                "UPDATE impacts SET status=?, cursor_json=?, walk_revision=walk_revision+1, updated_at=?"
                " WHERE seq=? AND walk_revision=?",
                ("incomplete" if walk.frontier else "complete", walk.to_json(), self.clock.now(),
                 row["seq"], row["walk_revision"]),
            ).rowcount
            if updated != 1:
                raise RevisionConflict("another caller resumed this walk")
            self.state.audit(connection, scope, "impact_resumed", "impact", change_id,
                             from_state="incomplete", to_state="incomplete" if walk.frontier else "complete")
        refreshed = self._row(scope, change_id)
        assert refreshed is not None
        return self._result(refreshed, scope)

    def poll(
        self, scope: Scope, *, after: str = "", limit: int = 100, limits: WalkLimits | None = None
    ) -> tuple[list[ImpactResult], str | None]:
        """Compare watched sources with the store and ingest what moved.

        Finds changes made outside the wrapper or while it was down. Returns
        the impacts and the cursor for the next page (None at the end).
        """
        authorize(self.directory, scope)
        rows, next_cursor = self.watched(scope, after=after, limit=limit)
        states = self.sources.resolve_many(
            [r["source_id"] for r in rows], self._view(scope), now=self.clock.now()
        )
        results = []
        for row in rows:
            current = states[row["source_id"]]
            if row["revision"] == current.revision:
                continue
            results.append(self.ingest_observed(row, current, scope, limits=limits))
        with self.state.transaction() as connection:
            connection.executemany(
                "UPDATE sources SET checked_at=? WHERE principal_scope=? AND pipeline_id=? AND source_id=?",
                [(self.clock.now(), *scope.key, row["source_id"]) for row in rows],
            )
        return results, next_cursor

    def watched(self, scope: Scope, *, after: str, limit: int) -> tuple[list[sqlite3.Row], str | None]:
        """One page of watched sources, and the cursor for the next page."""
        authorize(self.directory, scope)
        with self.state.read() as connection:
            rows = connection.execute(
                "SELECT source_id, revision, checked_at FROM sources WHERE principal_scope=? AND pipeline_id=?"
                " AND source_id>? ORDER BY source_id LIMIT ?",
                (*scope.key, after, max(1, limit)),
            ).fetchall()
        return rows, rows[-1]["source_id"] if len(rows) == max(1, limit) else None

    def ingest_observed(
        self, row: sqlite3.Row, current: SourceState, scope: Scope, *, limits: WalkLimits | None = None
    ) -> ImpactResult:
        """Ingest a difference found by reading. The id depends on the last check, so a
        source that returns to an earlier revision is a new event."""
        source_id = row["source_id"]
        nothing = f"{source_id}@{'0' * 16}"
        old, new = row["revision"] or nothing, current.revision or nothing
        change_id = "poll:" + digest(*scope.key, source_id, old, new, row["checked_at"])[:40]
        return self.ingest(change_id, source_id, old, new, scope, limits=limits)

    # -- walk ------------------------------------------------------------

    def _advance(self, walk: Walk, scope: Scope, limits: WalkLimits) -> dict[str, str]:
        """Visit up to ``max_nodes`` frontier entries; return the chunks newly reached."""
        view = self._view(scope)
        reached: dict[str, str] = {}
        oversized: list[list[Any]] = []
        budget, depth = limits.max_nodes, 0
        while walk.frontier and budget > 0 and depth < limits.max_depth:
            level, walk.frontier = walk.frontier[:budget], walk.frontier[budget:]
            budget -= len(level)
            depth += 1
            children: list[str] = []
            for chunk_id, edge_limit in level:
                edges = self.sources.edges_from_dependents(chunk_id, (FOLLOWED, *CANDIDATES), edge_limit + 1)
                if len(edges) > edge_limit:
                    # Not finished with this node: read it again with more room,
                    # in this pass if that stays within the node limit.
                    retry = [chunk_id, edge_limit * 2]
                    (walk.frontier if edge_limit * 2 <= limits.max_nodes else oversized).append(retry)
                    edges = edges[:edge_limit]
                for edge in edges:
                    if edge.edge_type == FOLLOWED and edge.weight >= limits.min_weight:
                        children.append(edge.src_chunk_id)
                    else:
                        walk.add_pending({"id": edge.src_chunk_id, "reason": "review_candidate",
                                          "relation": edge.edge_type, "from": chunk_id})
                for dependent_id, required in self._registered(scope, chunk_id):
                    if required:
                        children.append(dependent_id)
                    else:
                        walk.add_pending({"id": dependent_id, "reason": "review_candidate",
                                          "relation": "optional_dependency", "from": chunk_id})
            fresh = [c for c in dict.fromkeys(children) if c not in walk.visited]
            states = self.sources.resolve_many(fresh, view, now=self.clock.now())
            for chunk_id in fresh:
                current = states[chunk_id]
                if current.available and current.chain[-1] != chunk_id:
                    continue  # already replaced by a newer version, which has its own derivation
                walk.visited[chunk_id] = current.revision or f"{chunk_id}@{'0' * 16}"
                reached[chunk_id] = walk.visited[chunk_id]
                walk.frontier.append([chunk_id, limits.max_edges])
        walk.frontier.extend(oversized)
        return reached

    def _registered(self, scope: Scope, chunk_id: str) -> list[tuple[str, bool]]:
        with self.state.read() as connection:
            rows = connection.execute(
                "SELECT dependent_id, required FROM dependencies WHERE principal_scope=? AND pipeline_id=?"
                " AND source_id=? AND dependent_kind='item' ORDER BY dependent_id",
                (*scope.key, chunk_id),
            ).fetchall()
        return [(row["dependent_id"], bool(row["required"])) for row in rows]

    # -- commit ----------------------------------------------------------

    def _prepare(self, scope: Scope, walk: Walk, affected: dict[str, str]) -> Any:
        if self.planner is None or not walk.changed:
            return None
        return self.planner.prepare(scope, frozenset(walk.lineage) | frozenset(affected))

    def _commit(
        self, connection: sqlite3.Connection, scope: Scope, walk: Walk, affected: dict[str, str],
        source_id: str, current_revision: str, change_id: str, impact_ref: str, prepared: Any, walk_pass: int,
    ) -> None:
        """Open holds and queue warnings for the chunks reached in this pass.

        The reverse index is read here, in the write transaction, so a contract
        committed while the graph was being walked is included.
        """
        if not walk.changed:
            return
        lineage = frozenset(walk.lineage)
        owners: list[str] = []
        held: list[str] = []
        for chunk_id in affected:
            rows = connection.execute(
                "SELECT c.contract_id, c.principal, c.expires_at, a.key, a.expected_revision, a.required"
                " FROM dependencies d JOIN contracts c ON c.principal_scope=d.principal_scope"
                " AND c.pipeline_id=d.pipeline_id AND c.contract_id=d.dependent_id AND c.status='active'"
                " JOIN assumptions a ON a.principal_scope=c.principal_scope AND a.pipeline_id=c.pipeline_id"
                " AND a.contract_id=c.contract_id"
                " WHERE d.principal_scope=? AND d.pipeline_id=? AND d.source_id=?"
                " AND d.dependent_kind='contract' ORDER BY c.contract_id, a.key",
                (*scope.key, chunk_id),
            ).fetchall()
            for row in rows:
                if not self._assumes(row, chunk_id, lineage):
                    continue
                if chunk_id in lineage and row["expected_revision"] == current_revision:
                    continue  # already bound to what the store holds now
                if not row["required"]:
                    walk.add_pending({"id": row["contract_id"], "reason": "optional_assumption",
                                      "key": row["key"]})
                    continue
                opened = place_hold(self.state, connection, scope, row["contract_id"], source_id, chunk_id,
                                    current_revision, change_id=change_id, lineage=lineage)
                if opened:
                    held.append(row["contract_id"])
                if opened or self._is_open(connection, scope, row["contract_id"], current_revision):
                    if row["contract_id"] not in walk.contracts:
                        walk.contracts.append(row["contract_id"])
                    if row["expires_at"] > self.clock.now():
                        owners.append(row["principal"])
        # Each pass is a change of its own: a task it reaches may have been reported, and checked, before.
        record_changes(self.state, connection, scope, held, "source_changed", f"impact:{change_id}:{walk_pass}")
        if self.planner is not None:
            # Same transaction as the holds: neither can exist without the other.
            self.planner.enqueue(connection, scope, Committed(
                change_id, impact_ref, source_id, current_revision, lineage, frozenset(affected),
                tuple(dict.fromkeys(owners)), prepared,
            ))

    @staticmethod
    def _assumes(row: sqlite3.Row, chunk_id: str, lineage: frozenset[str]) -> bool:
        """The index lists contracts; pick the assumption that names this chunk."""
        head = token_head(row["expected_revision"]) if row["expected_revision"] else None
        return head == chunk_id or (chunk_id in lineage and head in lineage)

    @staticmethod
    def _is_open(connection: sqlite3.Connection, scope: Scope, contract_id: str, revision: str) -> bool:
        return connection.execute(
            "SELECT 1 FROM holds WHERE principal_scope=? AND pipeline_id=? AND contract_id=?"
            " AND required_revision=? AND status='open'",
            (*scope.key, contract_id, revision),
        ).fetchone() is not None

    # -- results ---------------------------------------------------------

    def _row(self, scope: Scope, change_id: str) -> sqlite3.Row | None:
        with self.state.read() as connection:
            return connection.execute(
                "SELECT * FROM impacts WHERE principal_scope=? AND pipeline_id=? AND change_id=?",
                (*scope.key, change_id),
            ).fetchone()

    def _replay(self, row: sqlite3.Row, payload: str, scope: Scope) -> ImpactResult:
        if row["payload_sha256"] != payload:
            raise ChangeConflict("change_id was already used for a different change")
        return self._result(row, scope, replayed=True)

    def _result(self, row: sqlite3.Row, scope: Scope, *, replayed: bool = False) -> ImpactResult:
        """The impact as this caller may see it: chunks hidden from them are left out."""
        grant = authorize(self.directory, scope)
        walk = Walk.from_json(row["cursor_json"])
        candidates = [p["id"] for p in walk.pending if p["reason"] == "review_candidate"]
        head = token_head(row["current_revision"])
        records = self.sources.records([*walk.visited, *candidates, head])
        seen = {
            chunk_id for chunk_id, record in records.items()
            if record.get("chunk") is not None and grant.can_see(record["chunk"], scope.pipeline_id)
        }
        affected = {c: r for c, r in walk.visited.items() if c in seen and token_head(r) in seen}
        contracts = set(walk.contracts)
        mine = contracts | {p["id"] for p in walk.pending if p["reason"] == "optional_assumption"}
        if not grant.is_reviewer:
            mine = self._own_contracts(mine, scope)
            contracts &= mine
        pending = [
            p for p in walk.pending
            if (p["id"] in seen if p["reason"] == "review_candidate"
                else p["id"] in mine if p["reason"] == "optional_assumption" else True)
        ]
        if head not in seen:
            # Hidden and missing sources give the same answer.
            pending = [p for p in pending if p["id"] != row["source_id"]]
            pending.append({"id": row["source_id"], "reason": "source_unavailable"})
        return ImpactResult(
            change_id=row["change_id"], impact_ref=row["impact_ref"], source_id=row["source_id"],
            current_revision=row["current_revision"] if head in seen else None,
            impacted_contracts=tuple(sorted(contracts)),
            affected_ids=tuple(sorted(affected)), affected_revisions=affected,
            pending_checks=tuple(pending),
            incomplete=row["status"] == "incomplete", out_of_order=bool(row["out_of_order"]),
            replayed=replayed,
        )

    def _own_contracts(self, contract_ids: set[str], scope: Scope) -> set[str]:
        if not contract_ids:
            return set()
        with self.state.read() as connection:
            rows = connection.execute(
                "SELECT contract_id FROM contracts WHERE principal_scope=? AND pipeline_id=? AND principal=?"
                " AND contract_id IN (SELECT value FROM json_each(?))",
                (*scope.key, scope.principal, dumps(sorted(contract_ids))),
            ).fetchall()
        return {row["contract_id"] for row in rows}

    def incomplete(self, scope: Scope, *, limit: int = 100) -> Sequence[str]:
        authorize(self.directory, scope)
        with self.state.read() as connection:
            rows = connection.execute(
                "SELECT change_id FROM impacts WHERE principal_scope=? AND pipeline_id=?"
                " AND status='incomplete' ORDER BY seq LIMIT ?",
                (*scope.key, max(1, limit)),
            ).fetchall()
        return [row["change_id"] for row in rows]

    def visited(self, change_id: str, scope: Scope) -> int:
        """How many chunks a walk has reached. For budgets; it counts hidden chunks too."""
        row = self._row(scope, change_id)
        return 0 if row is None else len(Walk.from_json(row["cursor_json"]).visited)

    @staticmethod
    def _view(scope: Scope) -> Callable[[Any], bool]:
        return lambda chunk: in_pipeline(chunk, scope.pipeline_id)
