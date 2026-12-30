"""Feature 04: reversible quarantine.

``evaluate`` turns signals into a recommendation and nothing more. Holding an
item back, or releasing it, takes an authorized reviewer, the current item
state revision, and (for a release) fresh evidence. The NCP chunk itself is
never edited: its content, trust, verified flag and history stay as they are.

``GuardedReads`` leaves held items out of what the wrapper returns. A bare
NCP store still returns them.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from ncp.consistency.access import (
    Grant, PrincipalDirectory, Scope, authorize, require_text, require_token,
)
from ncp.consistency.changes import active_feed, record_changes
from ncp.consistency.clock import Clock
from ncp.consistency.contracts import ContractRegistry
from ncp.consistency.errors import (
    AccessDenied, EvidenceRejected, EvidenceUnavailable, InvalidInput, NotFound, RevisionConflict, TransitionRefused,
)
from ncp.consistency.sources import Sources, SourceState, is_held, revision_token
from ncp.consistency.state import Sidecar, dumps
from ncp.consistency.witness import require_reviewed
from ncp.stores.graph import parse_supersedes_ids
from ncp.stores.memo import memo_ineligibility
from ncp.types import SubconsciousChunk

SignalKind = Literal["contradiction", "rejected_derivation", "trust_jump"]
SIGNAL_KINDS = ("contradiction", "rejected_derivation", "trust_jump")
State = Literal["observed", "contested", "quarantined", "restored", "retired"]
MAX_SIGNALS_PER_ORIGIN = 20
HELD_STATES = frozenset({"quarantined", "retired"})

# (from, to) -> needs a reviewer. Anything not listed is refused; retired is final.
TRANSITIONS: dict[tuple[str, str], bool] = {
    ("observed", "contested"): False,
    ("restored", "contested"): False,
    ("contested", "observed"): True,
    ("observed", "quarantined"): True,
    ("contested", "quarantined"): True,
    ("restored", "quarantined"): True,
    ("quarantined", "restored"): True,
    ("observed", "retired"): True,
    ("contested", "retired"): True,
    ("restored", "retired"): True,
    ("quarantined", "retired"): True,
}


@dataclass(frozen=True, slots=True)
class Signal:
    """One objection to an item. ``origin`` is the identity that raised it."""

    kind: SignalKind
    origin: str
    evidence_id: str = ""


@dataclass(frozen=True, slots=True)
class QuarantinePolicy:
    # Distinct origins needed before a recommendation goes beyond observing.
    contest_origins: int = 1
    review_origins: int = 2
    # A new version with this much more base_trust than the one it replaces is a jump.
    trust_jump_margin: float = 0.2

    def __post_init__(self) -> None:
        if not 1 <= self.contest_origins <= self.review_origins:
            raise InvalidInput("need 1 <= contest_origins <= review_origins")


@dataclass(frozen=True, slots=True)
class Recommendation:
    """Advice for a reviewer. Never applied automatically."""

    item_id: str
    action: Literal["observe", "contest", "review_for_quarantine"]
    origins: dict[str, tuple[str, ...]]
    signals_received: int
    applied: Literal[False] = False

    @property
    def distinct_origins(self) -> int:
        return len({origin for origins in self.origins.values() for origin in origins})

    def to_dict(self) -> dict[str, Any]:
        return {
            "item_id": self.item_id, "action": self.action,
            "origins": {kind: list(names) for kind, names in self.origins.items()},
            "distinct_origins": self.distinct_origins, "signals_received": self.signals_received,
            "applied": False,
        }


def evaluate(source: str, signals: Iterable[Signal], policy: QuarantinePolicy | None = None) -> Recommendation:
    """Weigh signals by how many different identities raised them, not by how many there are."""
    policy = policy or QuarantinePolicy()
    received = list(signals)
    origins: dict[str, set[str]] = {}
    for signal in received:
        if signal.kind not in SIGNAL_KINDS:
            raise InvalidInput(f"unknown signal kind {signal.kind!r}")
        origins.setdefault(signal.kind, set()).add(signal.origin)
    distinct = len(set().union(*origins.values())) if origins else 0
    action: Literal["observe", "contest", "review_for_quarantine"] = "observe"
    if distinct >= policy.review_origins:
        action = "review_for_quarantine"
    elif distinct >= policy.contest_origins:
        action = "contest"
    return Recommendation(
        source, action, {kind: tuple(sorted(names)) for kind, names in sorted(origins.items())}, len(received)
    )


@dataclass(frozen=True, slots=True)
class ItemStatus:
    item_id: str
    state: State
    revision: int
    updated_at: float | None = None

    @property
    def held(self) -> bool:
        return self.state in HELD_STATES


class Quarantine:
    def __init__(
        self, state: Sidecar, sources: Sources, directory: PrincipalDirectory, clock: Clock,
        contracts: ContractRegistry, *, policy: QuarantinePolicy | None = None,
    ) -> None:
        self.state = state
        self.sources = sources
        self.directory = directory
        self.clock = clock
        self.contracts = contracts
        self.policy = policy or QuarantinePolicy()

    # -- signals ---------------------------------------------------------

    def record_signal(self, item_id: str, kind: SignalKind, scope: Scope, *, evidence_id: str = "") -> None:
        """Object to an item. The origin is the authenticated principal, never a claimed name."""
        grant = authorize(self.directory, scope)
        if kind not in SIGNAL_KINDS:
            raise InvalidInput(f"unknown signal kind {kind!r}")
        if evidence_id:
            require_token(evidence_id, "evidence_id")
        self._item(item_id, scope, grant)
        if evidence_id and not self._visible([evidence_id], scope, grant):
            raise EvidenceUnavailable("evidence is not readable")
        with self.state.transaction() as connection:
            given = connection.execute(
                "SELECT count(*) FROM signals WHERE principal_scope=? AND pipeline_id=? AND item_id=? AND origin=?",
                (*scope.key, item_id, grant.agent_id),
            ).fetchone()[0]
            if given >= MAX_SIGNALS_PER_ORIGIN:
                raise InvalidInput(f"at most {MAX_SIGNALS_PER_ORIGIN} signals per item from one principal")
            connection.execute(
                "INSERT INTO signals VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                (*scope.key, item_id, kind, grant.agent_id, evidence_id, self.clock.now()),
            )
            self.state.audit(connection, scope, "signal_recorded", "item", item_id, reason=kind,
                             evidence_id=evidence_id or None)

    def signals(self, item_id: str, scope: Scope, *, limit: int = 1000) -> list[Signal]:
        """Recorded signals plus those the store shows: open contradictions and trust jumps.

        Repeats of one kind by one identity are one signal, so ``limit`` counts identities.
        """
        grant = authorize(self.directory, scope)
        item = self._item(item_id, scope, grant)
        with self.state.read() as connection:
            rows = connection.execute(
                "SELECT kind, origin, max(evidence_id) AS evidence_id FROM signals WHERE principal_scope=?"
                " AND pipeline_id=? AND item_id=? GROUP BY kind, origin ORDER BY min(observed_at) LIMIT ?",
                (*scope.key, item_id, limit),
            ).fetchall()
        readable = self._visible([row["evidence_id"] for row in rows], scope, grant)
        found = [Signal(row["kind"], row["origin"], row["evidence_id"] if row["evidence_id"] in readable else "")
                 for row in rows]
        edges = self.sources.store.get_chunk_edges(
            [item_id], edge_types=["contradicts"], direction="both", limit=limit
        )
        others = [e.src_chunk_id if e.dst_chunk_id == item_id else e.dst_chunk_id for e in edges]
        view = self.sources.resolve_many(
            others, lambda c: grant.can_see(c, scope.pipeline_id), now=self.clock.now()
        )
        for other in dict.fromkeys(others):
            opponent = view[other]
            # A superseded or withdrawn objection counts as resolved.
            if opponent.chunk is not None and opponent.chunk.chunk_id == other:
                found.append(Signal("contradiction", opponent.chunk.written_by, other))
        # NCP itself caps derived chunks at their sources. What it allows is a new version
        # that claims far more trust without a better kind of source.
        replaced = [r["chunk"] for r in self.sources.records(parse_supersedes_ids(item.supersedes)).values()
                    if r.get("chunk") is not None and grant.can_see(r["chunk"], scope.pipeline_id)]
        before = [float(c.base_trust) for c in replaced if c.src == item.src]
        if before and float(item.base_trust) > max(before) + self.policy.trust_jump_margin:
            found.append(Signal("trust_jump", item.written_by, item_id))
        return found

    def assess(self, item_id: str, scope: Scope) -> Recommendation:
        """``evaluate`` over everything known about an item. Changes nothing."""
        return evaluate(item_id, self.signals(item_id, scope), self.policy)

    # -- states ----------------------------------------------------------

    def status(self, item_id: str, scope: Scope) -> ItemStatus:
        self._item(item_id, scope, authorize(self.directory, scope))
        return self._status(item_id, scope)

    def _status(self, item_id: str, scope: Scope) -> ItemStatus:
        with self.state.read() as connection:
            row = connection.execute(
                "SELECT state, revision, updated_at FROM quarantines WHERE principal_scope=? AND pipeline_id=?"
                " AND item_id=?", (*scope.key, item_id),
            ).fetchone()
        if row is None:
            return ItemStatus(item_id, "observed", 0)
        return ItemStatus(item_id, row["state"], int(row["revision"]), row["updated_at"])

    def transition(
        self, item_id: str, expected_revision: int, actor: Scope, reason: str,
        evidence_id: str | None = None, *, to: State,
    ) -> ItemStatus:
        """Move an item to state ``to``, if ``expected_revision`` is still its state revision."""
        grant = authorize(self.directory, actor)
        require_text(reason, "reason", limit=300)
        if evidence_id is not None:
            require_token(evidence_id, "evidence_id")
        item = self._item(item_id, actor, grant)
        closed = None
        if to == "restored":  # the evidence, or the item again, may have a hold that is missing
            with self.state.read() as connection:
                closed = require_reviewed(connection)
        current = self._status(item_id, actor)
        needs_reviewer = TRANSITIONS.get((current.state, to))
        if current.revision != expected_revision:
            raise RevisionConflict(f"item state is at revision {current.revision}")
        if needs_reviewer is None:
            raise TransitionRefused(f"cannot move an item from {current.state} to {to}")
        if needs_reviewer and not grant.is_reviewer:
            raise AccessDenied(f"principal {actor.principal!r} is not an authorized reviewer")
        item_revision = revision_token(item)
        if to == "restored":
            if evidence_id is None:
                raise EvidenceRejected("a release needs evidence gathered after the quarantine")
            self.contracts.evidence(
                [evidence_id], {item_revision}, actor, grant,
                # What is older than a recovery may have been overtaken by a hold that is lost.
                not_before=current.updated_at if closed is None else max(current.updated_at or 0.0, closed.at),
                not_by=item.written_by,
            )
        elif evidence_id is not None:
            self.contracts.readable_evidence(evidence_id, actor, grant)
        covered = self.sources.copies(item)
        covered.update(self.sources.aliases(covered).values())
        versions = self._versions(item_id, covered)
        now = self.clock.now()
        with self.state.transaction() as connection:
            if to == "restored" and require_reviewed(connection) != closed:
                raise RevisionConflict("the sidecar was restored and reviewed while this release was being checked")
            row = connection.execute(
                "SELECT revision, covered_json FROM quarantines WHERE principal_scope=? AND pipeline_id=? AND item_id=?",
                (*actor.key, item_id),
            ).fetchone()
            if (0 if row is None else int(row["revision"])) != expected_revision:
                raise RevisionConflict("the item state changed while this transition was being checked")
            connection.execute(
                "INSERT INTO quarantines VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO UPDATE SET"
                " state=excluded.state, revision=excluded.revision, covered_json=excluded.covered_json,"
                " item_revision=excluded.item_revision, reason=excluded.reason, actor=excluded.actor,"
                " evidence_id=excluded.evidence_id, updated_at=excluded.updated_at",
                (*actor.key, item_id, to, expected_revision + 1, dumps(sorted(covered)), item_revision,
                 reason, actor.principal, evidence_id, now),
            )
            self.state.audit(connection, actor, "state_changed", "item", item_id, from_state=current.state,
                             to_state=to, reason=reason, evidence_id=evidence_id,
                             item_revision=item_revision, revision=expected_revision + 1)
            if HELD_STATES & {current.state, to}:
                before = [] if row is None else json.loads(row["covered_json"])
                self._holds_changed(connection, actor, versions | set(before), f"{item_id}:{expected_revision + 1}")
        return ItemStatus(item_id, to, expected_revision + 1, now)

    def _versions(self, item_id: str, covered: set[str]) -> set[str]:
        """The ids a contract may know the held text by. Asking one contract too many is safe, one too few is not."""
        with self.state.read() as connection:
            if active_feed(connection) is None:
                return covered
        return set(self.sources.lineage(SourceState(item_id, chain=tuple(sorted(covered)))))

    def _holds_changed(
        self, connection: sqlite3.Connection, scope: Scope, versions: set[str], change: str
    ) -> None:
        relying = connection.execute(
            "SELECT DISTINCT dependent_id FROM dependencies WHERE principal_scope=? AND pipeline_id=?"
            " AND dependent_kind='contract' AND required AND source_id IN (SELECT value FROM json_each(?))"
            " AND EXISTS (SELECT 1 FROM contracts c WHERE c.principal_scope=dependencies.principal_scope"
            " AND c.pipeline_id=dependencies.pipeline_id AND c.contract_id=dependent_id AND c.status='active')",
            (*scope.key, dumps(sorted(versions))),
        ).fetchall()
        record_changes(self.state, connection, scope, [row[0] for row in relying], "hold_changed", f"item:{change}",
                       sources=versions)

    def history(self, item_id: str, scope: Scope) -> list[dict[str, Any]]:
        """Every signal and state change recorded for an item, oldest first."""
        grant = authorize(self.directory, scope)
        self._item(item_id, scope, grant)
        rows = self.state.timeline(scope, "item", item_id)
        readable = self._visible([row["evidence_id"] or "" for row in rows], scope, grant)
        # Say that there was evidence, but name it only to those who can read it.
        return [{**row, "evidence_id": row["evidence_id"] if row["evidence_id"] in readable else None,
                 "had_evidence": row["evidence_id"] is not None} for row in rows]

    def _visible(self, chunk_ids: Iterable[str], scope: Scope, grant: Grant) -> set[str]:
        return {chunk_id for chunk_id, record in self.sources.records(chunk_ids).items()
                if record.get("chunk") is not None and grant.can_see(record["chunk"], scope.pipeline_id)}

    def _item(self, item_id: str, scope: Scope, grant: Grant) -> SubconsciousChunk:
        require_token(item_id, "item_id")
        record = self.sources.records([item_id]).get(item_id)
        chunk = None if record is None or record.get("tombstoned") else record.get("chunk")
        if chunk is None or not grant.can_see(chunk, scope.pipeline_id):
            raise NotFound("item not found")
        return chunk


@dataclass(frozen=True, slots=True)
class GuardedChunk:
    chunk: SubconsciousChunk
    revision: str
    # contested | derived_from_held | supersedes_held
    notes: tuple[str, ...] = ()


class GuardedReads:
    """Reads that apply the caller's access and leave held items out.

    They raise :class:`~ncp.consistency.errors.StateError` while the sidecar is a
    restored one that nobody has reviewed. They do not compare it with its witness.
    """

    def __init__(
        self, state: Sidecar, sources: Sources, directory: PrincipalDirectory, clock: Clock
    ) -> None:
        self.state = state
        self.sources = sources
        self.directory = directory
        self.clock = clock

    def _held(self, scope: Scope) -> set[str]:
        """As ``Sources.held``, from a sidecar that may be relied on in that same read."""
        with self.state.read() as connection:
            require_reviewed(connection)
            held = self.state.held_ids(scope, connection)
        return held | set(self.sources.aliases(held).values())

    def search(self, text: str, scope: Scope, *, k: int = 4, **options: Any) -> list[GuardedChunk]:
        """``store.query`` within the scope. ``options`` are the store's own query options."""
        grant = authorize(self.directory, scope)
        if not 1 <= k <= 100:
            raise InvalidInput("k must be between 1 and 100")
        reserved = {"pipeline_id", "access_filter", "as_of"} & set(options)
        if reserved:
            raise InvalidInput(f"{sorted(reserved)} are set by the wrapper")
        held = self._held(scope)
        if grant.access_filter is not None:
            options["access_filter"] = grant.access_filter  # applied before ranking, as in the baseline
        wanted = k + min(len(held), 200)  # room for the held items that will be dropped
        found = self.sources.store.query(text, k=wanted, pipeline_id=scope.pipeline_id, **options)
        visible = [c for c in found if grant.can_see(c, scope.pipeline_id) and not is_held(c, held)]
        return self._annotate(visible[:k], scope, held)

    def read(self, chunk_ids: Sequence[str], scope: Scope) -> list[GuardedChunk]:
        """The current versions of these ids. Missing, hidden and held ones are left out alike."""
        grant = authorize(self.directory, scope)
        states = self.sources.resolve_many(
            chunk_ids, lambda c: grant.can_see(c, scope.pipeline_id), now=self.clock.now()
        )
        held = self._held(scope)
        chunks = {s.chunk.chunk_id: s.chunk for s in states.values() if s.chunk is not None}
        return self._annotate([c for c in chunks.values() if not is_held(c, held)], scope, held)

    def lookup_memo(self, signature: str, scope: Scope) -> dict[str, object] | None:
        """A memo whose every source can be checked, is current, and is not held; else None."""
        grant = authorize(self.directory, scope)
        with self.state.read() as connection:
            require_reviewed(connection)  # a miss, too, is no answer then
        store = self.sources.store
        memo = store.peek_memo(signature)
        if memo is not None and self._memo_usable(memo, scope, grant):
            store.record_memo_hit(signature)
            return memo
        store.record_memo_miss()
        return None

    def _memo_usable(self, memo: dict[str, Any], scope: Scope, grant: Grant) -> bool:
        config = self.sources.config
        if memo_ineligibility(
            memo, min_outcome=config.memoization_min_outcome,
            allow_unverified=config.memoization_allow_unverified,
        ) is not None:
            return False
        source_ids = memo.get("chunk_ids")
        if isinstance(source_ids, str):
            try:
                source_ids = json.loads(source_ids)
            except ValueError:
                return False
        if not isinstance(source_ids, list) or not source_ids or not all(
            isinstance(item, str) and item for item in source_ids
        ):
            return False  # opaque: nothing to check it against
        states = self.sources.resolve_many(
            source_ids, lambda c: grant.can_see(c, scope.pipeline_id), now=self.clock.now()
        )
        held = self._held(scope)
        return all(
            s.chunk is not None and s.chunk.chunk_id == source_id and not is_held(s.chunk, held)
            for source_id, s in states.items()
        )

    def _annotate(
        self, chunks: list[SubconsciousChunk], scope: Scope, held: set[str]
    ) -> list[GuardedChunk]:
        if not chunks:
            return []
        ids = [chunk.chunk_id for chunk in chunks]
        with self.state.read() as connection:
            contested = {row["item_id"] for row in connection.execute(
                "SELECT item_id FROM quarantines WHERE principal_scope=? AND pipeline_id=? AND state='contested'"
                f" AND item_id IN ({','.join('?' * len(ids))})", (*scope.key, *ids),
            )}
        tainted: set[str] = set()
        if held:
            tainted = {
                edge.src_chunk_id
                for edge in self.sources.store.get_chunk_edges(
                    ids, edge_types=["derived_from", "caused_by"], direction="out", limit=None
                )
                if edge.dst_chunk_id in held
            }
        out = []
        for chunk in chunks:
            notes = []
            if chunk.chunk_id in contested:
                notes.append("contested")
            if chunk.chunk_id in tainted:
                notes.append("derived_from_held")
            if held & set(parse_supersedes_ids(chunk.supersedes)):
                notes.append("supersedes_held")
            out.append(GuardedChunk(chunk, revision_token(chunk), tuple(notes)))
        return out
