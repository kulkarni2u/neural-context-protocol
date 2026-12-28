"""Feature 08: knowledge branches.

A branch pins the source revisions it started from and keeps its own entries
in the sidecar, so ordinary NCP reads never see them. Promotion goes
proposal -> review by someone else -> policy-checked NCP writes. The sidecar
and the NCP store cannot commit together: each promotion has a stable chunk
id, and a retry looks for that chunk before writing anything.

While the sidecar is a restored one that nobody has reviewed, nothing is
proposed, approved or published: a hold on a base or on evidence may be missing.
Closing that review withdraws every approval that was not used up, since the
file may also have lost that the branch was abandoned or published.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, Literal
from uuid import uuid4

from ncp import api
from ncp.consistency.access import (
    Grant, PrincipalDirectory, Scope, authorize, in_pipeline, require_text, require_token,
)
from ncp.consistency.clock import Clock
from ncp.consistency.contracts import EVIDENCE_SRC, ContractRegistry
from ncp.consistency.errors import (
    AccessDenied, ChangeConflict, ConsistencyError, EvidenceRejected, EvidenceUnavailable, InvalidInput,
    NotFound, RevisionConflict, TransitionRefused,
)
from ncp.consistency.impact import ImpactEngine
from ncp.consistency.sources import SourceState, Sources, is_held, require_revision, token_head
from ncp.consistency.state import Sidecar, digest, dumps
from ncp.consistency.witness import require_reviewed
from ncp.memory_policy import clamp_chunk_to_sources
from ncp.stores.graph import may_supersede
from ncp.types import ChunkEdge, ChunkLayer, SubconsciousChunk

logger = logging.getLogger(__name__)

MAIN = "main"
MAX_ITEMS = 100
# A branch cannot claim to be an observation or a human statement.
# The ceilings are the baseline's (``ncp.memory``, ``ncp.batch``).
BRANCH_SRC_TRUST: dict[str, float] = {"agent_inferred": 0.60, "synthesis": 0.70}


@dataclass(frozen=True, slots=True)
class BranchEntry:
    """A finding written in a branch. ``base_source_id`` is set when it replaces a pinned source."""

    item_key: str
    content: str
    base_source_id: str | None = None
    evidence_ids: tuple[str, ...] = ()
    conditions: tuple[str, ...] = ()
    layer: ChunkLayer = "semantic"
    src: Literal["agent_inferred", "synthesis"] = "agent_inferred"
    base_trust: float = 0.6
    # Set by the branch, not by the caller.
    status: Literal["hypothesis", "rejected", "promoted"] = "hypothesis"
    rejected_reason: str | None = None
    base_revision: str | None = None


@dataclass(frozen=True, slots=True)
class Branch:
    branch_id: str
    name: str
    owner: str
    revision: int
    status: str
    base_revisions: dict[str, str]
    entries: tuple[BranchEntry, ...] = ()


@dataclass(frozen=True, slots=True)
class Difference:
    """One target compared three ways. ``left``/``right`` are branch item keys, if any."""

    target: str
    # unchanged | main_changed | left_only | right_only | same | conflict
    status: str
    base_revision: str | None
    current_revision: str | None
    left: str | None = None
    right: str | None = None

    def to_dict(self) -> dict[str, str | None]:
        return {name: getattr(self, name) for name in self.__slots__}


@dataclass(frozen=True, slots=True)
class Proposal:
    proposal_id: str
    branch_id: str
    status: str
    digest: str
    item_keys: tuple[str, ...]
    conflicts: tuple[dict[str, str], ...]


@dataclass(frozen=True, slots=True)
class Approval:
    approval_id: str
    proposal_id: str
    digest: str
    approver: str
    expires_at: float


@dataclass(frozen=True, slots=True)
class MergeResult:
    """``applied``: everything is visible. ``partial``: some of it is. ``pending``: nothing is."""

    status: Literal["applied", "partial", "pending", "stale"]
    proposal_id: str
    request_id: str
    # item key -> {"state": published|reconciled|<why not>, "chunk_id": ...}
    items: dict[str, dict[str, str]] = field(default_factory=dict)
    reason: str | None = None
    replayed: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {name: getattr(self, name) for name in self.__slots__}


_DONE = frozenset({"published", "reconciled"})
_WAS_PUBLISHED = _DONE | {"withdrawn", "not_linked"}
# Overlapping attempts keep the higher outcome of an entry; anything else counts 0.
_RANK = {"not_linked": 1, "published": 2, "reconciled": 2, "withdrawn": 3}


def withdraw_approvals(state: Sidecar, connection: sqlite3.Connection, scope: Scope, **detail: Any) -> int:
    """Take back every approval in the file, in the caller's transaction, with the reviewer of ``scope`` as actor.

    For the close of a recovery: what the file lost may be that the branch was
    abandoned or already published. Request ids and results stay, and so do the
    ids of ended merges, which only ever replay. Returns how many were withdrawn.
    """
    rows = connection.execute(
        "SELECT principal_scope, pipeline_id, proposal_id, status, approval_id FROM proposals"
        " WHERE status IN ('approved', 'applying', 'partial') AND approval_id IS NOT NULL").fetchall()
    for row in rows:
        theirs = Scope(row["principal_scope"], row["pipeline_id"], scope.principal)
        status = "pending" if row["status"] == "approved" else "partial"
        connection.execute(
            "UPDATE proposals SET status=?, approver=NULL, approval_id=NULL, approval_expires_at=NULL, updated_at=?"
            " WHERE principal_scope=? AND pipeline_id=? AND proposal_id=?",
            (status, state.clock.now(), *theirs.key, row["proposal_id"]),
        )
        state.audit(connection, theirs, "approval_withdrawn", "proposal", row["proposal_id"],
                    from_state=row["status"], to_state=status, approval=row["approval_id"], **detail)
    return len(rows)


def _withdrawn(proposal_id: str) -> TransitionRefused:
    return TransitionRefused(
        "the approval was withdrawn when the sidecar was recovered; a reviewer has to approve proposal"
        f" {proposal_id} again, and apply has to use the new approval id")


class Branches:
    def __init__(
        self, state: Sidecar, sources: Sources, directory: PrincipalDirectory, clock: Clock,
        contracts: ContractRegistry, impacts: ImpactEngine, *, publishing: bool = True,
        approval_seconds: float = 86400.0,
    ) -> None:
        self.state = state
        self.sources = sources
        self.directory = directory
        self.clock = clock
        self.contracts = contracts
        self.impacts = impacts
        self.publishing = publishing
        self.approval_seconds = approval_seconds

    # -- branch ----------------------------------------------------------

    def fork(self, base_revisions: Mapping[str, str], scope: Scope, *, name: str) -> Branch:
        """Start a branch pinned to revisions that are current now."""
        grant = authorize(self.directory, scope)
        require_text(name, "name", limit=100)
        pins = self._current_pins(base_revisions, scope, grant)
        branch = Branch(f"brn_{uuid4().hex}", name, scope.principal, 1, "open", pins)
        now = self.clock.now()
        with self.state.transaction() as connection:
            connection.execute(
                "INSERT INTO branches VALUES (?,?,?,?,?,1,'open',?,?,?)",
                (*scope.key, branch.branch_id, name, scope.principal, dumps(pins), now, now),
            )
            self.state.audit(connection, scope, "branch_forked", "branch", branch.branch_id, to_state="open")
        return branch

    def _current_pins(self, base: Mapping[str, str], scope: Scope, grant: Grant) -> dict[str, str]:
        if len(base) > MAX_ITEMS:
            raise InvalidInput(f"a branch pins at most {MAX_ITEMS} sources")
        states = self.sources.resolve_many(
            [require_token(s, "source_id") for s in base],
            lambda c: grant.can_see(c, scope.pipeline_id), now=self.clock.now(),
        )
        for source_id, revision in base.items():
            require_revision(revision, "base revision")
            if not states[source_id].available:
                raise EvidenceUnavailable("a base source is not readable")
            if states[source_id].revision != revision:
                raise RevisionConflict(f"base source {source_id!r} is not at the pinned revision")
        return dict(base)

    def get(self, branch_id: str, scope: Scope) -> Branch:
        """The overlay, for its owner or a reviewer who can read what it builds on.
        To anyone else it does not exist."""
        grant = authorize(self.directory, scope)
        with self.state.read() as connection:
            branch = self._load(connection, branch_id, scope, grant)
        if branch.owner != scope.principal and not self._sees_all(branch.base_revisions, branch.entries, scope, grant):
            raise NotFound("branch not found")
        return branch

    def _sees_all(
        self, pins: Mapping[str, str], entries: Sequence[BranchEntry], scope: Scope, grant: Grant
    ) -> bool:
        """Whether nothing the branch builds on is hidden from this principal. Missing is not hidden."""
        ids = {*pins, *(token_head(pin) for pin in pins.values()), *(e for x in entries for e in x.evidence_ids)}
        states = self.sources.resolve_many(pins, self._view(scope), now=self.clock.now())
        chunks = [s.chunk for s in states.values()] + [r.get("chunk") for r in self.sources.records(ids).values()]
        return all(chunk is None or grant.can_see(chunk, scope.pipeline_id) for chunk in chunks)

    def _load(self, connection: sqlite3.Connection, branch_id: str, scope: Scope, grant: Grant) -> Branch:
        row = connection.execute(
            "SELECT * FROM branches WHERE principal_scope=? AND pipeline_id=? AND branch_id=?",
            (*scope.key, branch_id),
        ).fetchone()
        if row is None or (row["principal"] != scope.principal and not grant.is_reviewer):
            raise NotFound("branch not found")
        items = connection.execute(
            "SELECT * FROM branch_items WHERE principal_scope=? AND pipeline_id=? AND branch_id=? ORDER BY item_key",
            (*scope.key, branch_id),
        ).fetchall()
        return Branch(
            branch_id, row["name"], row["principal"], int(row["revision"]), row["status"],
            json.loads(row["base_json"]), tuple(_entry(item) for item in items),
        )

    def _edit(self, connection: sqlite3.Connection, branch_id: str, expected_revision: int, scope: Scope,
              grant: Grant, *, blocked_by: tuple[str, ...] = ("applying", "partial")) -> Branch:
        branch = self._load(connection, branch_id, scope, grant)
        if branch.owner != scope.principal:
            raise AccessDenied("only the branch owner edits it")
        if branch.status != "open":
            raise TransitionRefused(f"branch is {branch.status}")
        if branch.revision != expected_revision:
            raise RevisionConflict(f"branch is at revision {branch.revision}")
        if self._merging(connection, scope, branch_id, blocked_by):
            raise TransitionRefused("a merge of this branch is unfinished; retry it with its request id")
        connection.execute(
            "UPDATE branches SET revision=revision+1, updated_at=? WHERE principal_scope=? AND pipeline_id=?"
            " AND branch_id=?", (self.clock.now(), *scope.key, branch_id),
        )
        return branch

    @staticmethod
    def _merging(
        connection: sqlite3.Connection, scope: Scope, branch_id: str, statuses: Sequence[str], but: str = ""
    ) -> bool:
        """Whether a proposal of this branch, other than ``but``, is in one of ``statuses``."""
        return connection.execute(
            "SELECT 1 FROM proposals WHERE principal_scope=? AND pipeline_id=? AND branch_id=? AND proposal_id<>?"
            " AND status IN (SELECT value FROM json_each(?))", (*scope.key, branch_id, but, dumps(list(statuses))),
        ).fetchone() is not None

    def put(self, branch_id: str, expected_revision: int, entry: BranchEntry, scope: Scope) -> int:
        """Add or replace an entry in the overlay. Returns the new branch revision."""
        grant = authorize(self.directory, scope)
        require_token(entry.item_key, "item_key", limit=100)
        require_text(entry.content, "content", limit=2000)
        for value in (*entry.evidence_ids, *entry.conditions):
            require_token(value, "evidence_ids and conditions")
        if len(entry.evidence_ids) > 20 or len(entry.conditions) > 20:
            raise InvalidInput("an entry takes at most 20 evidence ids and 20 conditions")
        if entry.src not in BRANCH_SRC_TRUST:
            raise InvalidInput(f"a branch entry must be one of {sorted(BRANCH_SRC_TRUST)}")
        if not 0.0 <= entry.base_trust <= BRANCH_SRC_TRUST[entry.src]:
            raise InvalidInput(f"base_trust for {entry.src} is at most {BRANCH_SRC_TRUST[entry.src]}")
        _chunk(entry, "sub_check", scope, "check", grant.agent_id)  # same field rules as a real chunk
        with self.state.transaction() as connection:
            branch = self._edit(connection, branch_id, expected_revision, scope, grant)
            if entry.base_source_id is not None and entry.base_source_id not in branch.base_revisions:
                raise InvalidInput("base_source_id is not pinned by this branch")
            existing = {e.item_key: e for e in branch.entries}
            if entry.item_key not in existing and len(existing) >= MAX_ITEMS:
                raise InvalidInput(f"a branch holds at most {MAX_ITEMS} entries")
            if entry.item_key in existing and existing[entry.item_key].status == "rejected":
                raise TransitionRefused("a rejected entry is kept as it was; use a new item_key")
            connection.execute(
                "INSERT INTO branch_items VALUES (?,?,?,?,?,?,'hypothesis',?,?,?,?,?,?,NULL,?)"
                " ON CONFLICT DO UPDATE SET base_source_id=excluded.base_source_id,"
                " base_revision=excluded.base_revision, layer=excluded.layer, src=excluded.src,"
                " base_trust=excluded.base_trust, content=excluded.content,"
                " conditions_json=excluded.conditions_json, evidence_json=excluded.evidence_json,"
                " updated_at=excluded.updated_at",
                (*scope.key, branch_id, entry.item_key, entry.base_source_id,
                 branch.base_revisions.get(entry.base_source_id or ""), entry.layer, entry.src,
                 entry.base_trust, entry.content, dumps(list(entry.conditions)),
                 dumps(list(entry.evidence_ids)), self.clock.now()),
            )
            self.state.audit(connection, scope, "branch_entry_written", "branch", branch_id, item=entry.item_key)
        return expected_revision + 1

    def reject(
        self, branch_id: str, expected_revision: int, item_key: str, reason: str, scope: Scope,
        *, conditions: Sequence[str] = (),
    ) -> int:
        """Rule a hypothesis out, keeping it with the conditions it was tested under."""
        grant = authorize(self.directory, scope)
        require_text(reason, "reason", limit=300)
        for condition in conditions:
            require_token(condition, "condition")
        with self.state.transaction() as connection:
            branch = self._edit(connection, branch_id, expected_revision, scope, grant)
            entry = next((e for e in branch.entries if e.item_key == item_key), None)
            if entry is None:
                raise NotFound("branch entry not found")
            if entry.status != "hypothesis":
                raise TransitionRefused(f"entry is already {entry.status}")
            connection.execute(
                "UPDATE branch_items SET status='rejected', rejected_reason=?, conditions_json=?, updated_at=?"
                " WHERE principal_scope=? AND pipeline_id=? AND branch_id=? AND item_key=?",
                (reason, dumps(sorted({*entry.conditions, *conditions})), self.clock.now(), *scope.key,
                 branch_id, item_key),
            )
            self.state.audit(connection, scope, "branch_entry_rejected", "branch", branch_id,
                             reason=reason, item=item_key)
        return expected_revision + 1

    def rebase(
        self, branch_id: str, expected_revision: int, base_revisions: Mapping[str, str], scope: Scope
    ) -> int:
        """Pin current revisions. Entries replacing a source that moved must be written again."""
        grant = authorize(self.directory, scope)
        pins = self._current_pins(base_revisions, scope, grant)
        with self.state.transaction() as connection:
            branch = self._edit(connection, branch_id, expected_revision, scope, grant)
            if set(pins) != set(branch.base_revisions):
                raise InvalidInput("rebase must name exactly the sources the branch pins")
            connection.execute(
                "UPDATE branches SET base_json=? WHERE principal_scope=? AND pipeline_id=? AND branch_id=?",
                (dumps(pins), *scope.key, branch_id),
            )
            self.state.audit(connection, scope, "branch_rebased", "branch", branch_id)
        return expected_revision + 1

    def abandon(self, branch_id: str, expected_revision: int, reason: str, scope: Scope) -> None:
        """Close a branch. Its entries are kept, and so is what a partial merge already published."""
        grant = authorize(self.directory, scope)
        require_text(reason, "reason", limit=300)
        with self.state.transaction() as connection:
            self._edit(connection, branch_id, expected_revision, scope, grant, blocked_by=("applying",))
            connection.execute(
                "UPDATE proposals SET status='stale', updated_at=? WHERE principal_scope=? AND pipeline_id=?"
                " AND branch_id=? AND status='partial'", (self.clock.now(), *scope.key, branch_id),
            )
            connection.execute(
                "UPDATE branches SET status='abandoned' WHERE principal_scope=? AND pipeline_id=? AND branch_id=?",
                (*scope.key, branch_id),
            )
            self.state.audit(connection, scope, "branch_abandoned", "branch", branch_id,
                             from_state="open", to_state="abandoned", reason=reason)

    # -- compare ---------------------------------------------------------

    def compare(self, left: str, right: str, scope: Scope) -> list[Difference]:
        """Compare a branch with ``"main"`` or with another branch, against its pinned base."""
        ours = self.get(left, scope)
        theirs = None if right == MAIN else self.get(right, scope)
        pins = {**(theirs.base_revisions if theirs else {}), **ours.base_revisions}
        states = self.sources.resolve_many(pins, self._view(scope), now=self.clock.now())
        grant = authorize(self.directory, scope)
        out = []
        left_items, right_items = _by_target(ours), _by_target(theirs) if theirs else {}
        for target in sorted({*pins, *left_items, *right_items}):
            base = pins.get(target)
            current = states.get(target)
            now_at = current.revision if current is not None else None
            shown = current is not None and current.chunk is not None and grant.can_see(
                current.chunk, scope.pipeline_id)
            mine, other = left_items.get(target, []), right_items.get(target, [])
            moved = target in pins and now_at != base
            pinned_apart = (theirs is not None and target in ours.base_revisions
                            and target in theirs.base_revisions
                            and ours.base_revisions[target] != theirs.base_revisions[target])
            if len(mine) > 1 or len(other) > 1 or pinned_apart or (moved and (mine or other)):
                status = "conflict"
            elif mine and other:
                status = "same" if mine[0].content == other[0].content else "conflict"
            elif mine or other:
                status = "left_only" if mine else "right_only"
            else:
                status = "main_changed" if moved else "unchanged"
            out.append(Difference(
                target, status, base, now_at if shown else None, mine[0].item_key if mine else None,
                other[0].item_key if other else None,
            ))
        return out

    # -- propose and review ----------------------------------------------

    def propose_merge(self, branch_id: str, expected_base: Mapping[str, str], scope: Scope) -> Proposal:
        """Freeze the branch's live hypotheses for review. Conflicts block the proposal."""
        grant = authorize(self.directory, scope)
        branch = self.get(branch_id, scope)
        if branch.owner != scope.principal:
            raise AccessDenied("only the branch owner proposes a merge")
        if branch.status != "open":
            raise TransitionRefused(f"branch is {branch.status}")
        if dict(expected_base) != branch.base_revisions:
            raise RevisionConflict("expected_base is not the branch's pinned base")
        entries = [e for e in branch.entries if e.status == "hypothesis"]
        if not entries:
            raise InvalidInput("the branch has no live hypotheses to merge")
        conflicts = self._conflicts(branch, entries, scope, grant)
        payload = [_payload(e) for e in entries]
        proposal = Proposal(
            f"prp_{uuid4().hex}", branch_id, "blocked" if conflicts else "pending",
            digest(branch_id, branch.revision, branch.base_revisions, payload),
            tuple(e.item_key for e in entries), tuple(conflicts),
        )
        now = self.clock.now()
        with self.state.transaction() as connection:
            require_reviewed(connection)
            if self._load(connection, branch_id, scope, grant).revision != branch.revision:
                raise RevisionConflict("the branch changed while the proposal was being prepared")
            connection.execute(
                "INSERT INTO proposals (principal_scope, pipeline_id, proposal_id, branch_id, branch_revision,"
                " proposer, digest, base_json, items_json, conflicts_json, status, created_at, updated_at)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (*scope.key, proposal.proposal_id, branch_id, branch.revision, scope.principal,
                 proposal.digest, dumps(branch.base_revisions), dumps(payload), dumps(conflicts),
                 proposal.status, now, now),
            )
            self.state.audit(connection, scope, "merge_proposed", "proposal", proposal.proposal_id,
                             to_state=proposal.status, branch=branch_id)
        return proposal

    def _conflicts(
        self, branch: Branch, entries: Sequence[BranchEntry], scope: Scope, grant: Grant
    ) -> list[dict[str, str]]:
        states = self.sources.resolve_many(branch.base_revisions, self._view(scope), now=self.clock.now())
        found = [
            {"target": source_id, "reason": "base_changed"}
            for source_id, pinned in branch.base_revisions.items() if states[source_id].revision != pinned
        ]
        targets: set[str] = set()
        held = self.sources.held(self.state, scope)
        for entry in entries:
            base = entry.base_source_id
            if base is not None:
                if base in targets:
                    found.append({"target": base, "reason": "competing_entries"})
                targets.add(base)
                if entry.base_revision != branch.base_revisions[base]:
                    found.append({"target": base, "reason": "written_against_older_base"})
                chunk = states[base].chunk
                if chunk is not None and not may_supersede(entry.src, chunk.src):
                    found.append({"target": base, "reason": "would_replace_verified_source"})
                if chunk is not None and is_held(chunk, held):
                    found.append({"target": base, "reason": "base_held"})
                if chunk is not None and chunk.pipeline_id != scope.pipeline_id:
                    found.append({"target": base, "reason": "base_in_other_pipeline"})
            if not entry.evidence_ids:
                found.append({"target": entry.item_key, "reason": "no_evidence"})
            else:
                try:
                    self._evidence(entry, scope, grant)
                except ConsistencyError as exc:
                    found.append({"target": entry.item_key, "reason": exc.code})
        return found

    def _evidence(self, entry: BranchEntry, scope: Scope, grant: Grant) -> list[SubconsciousChunk]:
        """The entry's evidence, each piece live, unheld, observed, and in this pipeline."""
        chunks = []
        for evidence_id in entry.evidence_ids:
            chunk = self.contracts.readable_evidence(evidence_id, scope, grant).chunk
            assert chunk is not None
            if chunk.chunk_id != evidence_id or chunk.src not in EVIDENCE_SRC:
                raise EvidenceRejected("evidence must be a current tool_result or user_verified chunk")
            if chunk.pipeline_id != scope.pipeline_id:
                raise EvidenceRejected("evidence must belong to the branch's pipeline")
            chunks.append(chunk)
        return chunks

    def approve(self, proposal_id: str, expected_digest: str, reason: str, scope: Scope) -> Approval:
        """A reviewer other than the proposer accepts exactly this content on this base.

        Approving a partial merge again renews its approval, for the entries that
        are still outstanding. The approval and request ids stay the same, except
        after a recovery: what it withdrew gets a new approval id.
        """
        grant = authorize(self.directory, scope, reviewer=True)
        require_text(reason, "reason", limit=300)
        now = self.clock.now()
        with self.state.read() as connection:
            row = self._proposal(connection, scope, "proposal_id", proposal_id)
        if not self._sees_all(json.loads(row["base_json"]), _entries(row), scope, grant):
            raise NotFound("proposal not found")
        with self.state.transaction() as connection:
            require_reviewed(connection)
            row = self._proposal(connection, scope, "proposal_id", proposal_id)
            if row["proposer"] == scope.principal:
                raise AccessDenied("a proposal needs a reviewer other than its author")
            if row["digest"] != expected_digest:
                raise RevisionConflict("the proposal is not the one that was reviewed")
            if row["status"] not in ("pending", "partial"):
                raise TransitionRefused(f"proposal is {row['status']}")
            status = "partial" if row["status"] == "partial" else "approved"
            approval = Approval(
                row["approval_id"] or f"apr_{uuid4().hex}", proposal_id, row["digest"], scope.principal, now + self.approval_seconds
            )
            connection.execute(
                "UPDATE proposals SET status=?, approver=?, approval_id=?, approval_expires_at=?,"
                " updated_at=? WHERE principal_scope=? AND pipeline_id=? AND proposal_id=?",
                (status, scope.principal, approval.approval_id, approval.expires_at, now, *scope.key, proposal_id),
            )
            self.state.audit(connection, scope, "merge_approved", "proposal", proposal_id,
                             from_state=row["status"], to_state=status, reason=reason)
        return approval

    @staticmethod
    def _proposal(connection: sqlite3.Connection, scope: Scope, column: str, value: str) -> sqlite3.Row:
        row = connection.execute(
            f"SELECT * FROM proposals WHERE principal_scope=? AND pipeline_id=? AND {column}=?",
            (*scope.key, value),
        ).fetchone()
        if row is None:
            raise NotFound("proposal not found")
        return row

    # -- apply -----------------------------------------------------------

    def apply(self, approval_id: str, request_id: str, scope: Scope) -> MergeResult:
        """Publish an approved proposal, or finish one that was interrupted.

        ``request_id`` is bound to the approval on first use. Call again with
        the same one after any interruption; nothing is published twice. A closed
        recovery withdraws the approval, also of a call that is under way.
        """
        grant = authorize(self.directory, scope)
        require_token(request_id, "request_id")
        now = self.clock.now()
        published = self._published_before_recovery(approval_id, scope, grant)
        with self.state.transaction() as connection:
            require_reviewed(connection)
            self.state.require_in_step(connection)  # the store is written before the first audit row
            try:
                row = self._proposal(connection, scope, "approval_id", approval_id)
            except NotFound:
                self._refuse_withdrawn(connection, approval_id, scope, grant)
                raise
            if row["proposer"] != scope.principal and not grant.is_reviewer:
                raise NotFound("proposal not found")
            if row["request_id"] not in (None, request_id):
                raise ChangeConflict("this approval was already used by another request")
            results: dict[str, dict[str, str]] = json.loads(row["results_json"])
            if row["status"] in ("applied", "stale"):
                return MergeResult(row["status"], row["proposal_id"], request_id, results, replayed=True)
            branch = connection.execute(
                "SELECT revision, status FROM branches WHERE principal_scope=? AND pipeline_id=? AND branch_id=?",
                (*scope.key, row["branch_id"]),
            ).fetchone()
            if self._merging(connection, scope, row["branch_id"], ("applying", "partial"), row["proposal_id"]):
                raise TransitionRefused("another merge of this branch is unfinished; finish that one first")
            self._require_first_request(published, row, request_id)
            connection.execute(
                "UPDATE proposals SET request_id=?, status='applying', updated_at=? WHERE principal_scope=?"
                " AND pipeline_id=? AND proposal_id=?", (request_id, now, *scope.key, row["proposal_id"]),
            )
        entries = _entries(row)
        pins: dict[str, str] = json.loads(row["base_json"])
        ids = {e.item_key: self._chunk_id(scope, row["proposal_id"], request_id, e.item_key) for e in entries}

        def finish(status: Literal["partial", "pending", "stale"], reason: str) -> MergeResult:
            return self._finish(row, request_id, status, reason, ids, scope)

        # Reconcile first: what an earlier, interrupted attempt already published.
        records = self.sources.records(ids.values())
        earlier = {key for key, result in results.items() if result["state"] in _WAS_PUBLISHED}
        landed = earlier | {key for key, chunk_id in ids.items() if _is_live(records.get(chunk_id))}
        nothing_out: Literal["partial", "pending"] = "partial" if landed else "pending"
        reason, approver, author = self._participants(row, pins, entries, scope)
        if reason:
            return finish(nothing_out, reason)
        if not landed:
            if branch["status"] != "open":
                return finish("stale", f"branch_{branch['status']}")
            if branch["revision"] != row["branch_revision"]:
                return finish("stale", "branch_changed")
            if reason := self._outdated(row, pins, entries, ids, request_id, scope):
                return finish("stale", reason)
        if not self.publishing:
            return finish(nothing_out, "publication_unavailable")
        # What already landed comes first: completing it needs no valid approval, a new write does.
        for entry in sorted(entries, key=lambda e: e.item_key not in landed):
            key, chunk_id = entry.item_key, ids[entry.item_key]
            record = records.get(chunk_id)
            if key in earlier and record is None:
                # Published before and removed from the store since; do not bring it back.
                self._save_result(row, key, {"state": "withdrawn", "chunk_id": chunk_id}, scope)
                continue
            if results.get(key, {}).get("state") in _DONE and _is_live(record):
                continue
            if record is None:
                # Before every new write, not once per call: any of this may change in between.
                reason, approver, author = self._participants(row, pins, entries, scope)
                reason = (reason or self._outdated(row, pins, entries, ids, request_id, scope)
                          or self._claim(row, scope))
                if reason:
                    break
                record = self.sources.records([chunk_id]).get(chunk_id)
            assert approver is not None
            try:
                state = self._publish(row, entry, chunk_id, pins, scope, approver, author, request_id, record)
            except ConsistencyError as exc:
                self._require_reviewed(row, scope)  # a refusal of the whole merge, not the outcome of this entry
                state = exc.code
            except Exception as exc:  # the store failed: report it and stop, a retry reconciles
                logger.warning("promotion of %s failed", key, exc_info=True)
                state, reason = "uncertain", f"store_error:{type(exc).__name__}"
            self._save_result(row, key, {"state": state, "chunk_id": chunk_id}, scope)
            if state == "uncertain":
                break
        return finish("pending", reason or "some_entries_not_published")

    @staticmethod
    def _refuse_withdrawn(connection: sqlite3.Connection, approval_id: str, scope: Scope, grant: Grant) -> None:
        """Tell the proposer or a reviewer that this id was withdrawn. To anyone else it is just unknown."""
        row = connection.execute(
            "SELECT p.proposal_id, p.proposer FROM audit a JOIN proposals p ON p.principal_scope=a.principal_scope"
            " AND p.pipeline_id=a.pipeline_id AND p.proposal_id=a.entity_id WHERE a.principal_scope=?"
            " AND a.pipeline_id=? AND a.action='approval_withdrawn' AND json_extract(a.detail_json, '$.approval')=?",
            (*scope.key, approval_id),
        ).fetchone()
        if row is not None and (row["proposer"] == scope.principal or grant.is_reviewer):
            raise _withdrawn(row["proposal_id"])

    def _published_before_recovery(self, approval_id: str, scope: Scope, grant: Grant) -> dict[str, set[str]]:
        """The request ids that open proposals of this approval's branch have published under, by proposal.

        A restored file may not know them, or not know that anything was written, and
        chunk ids follow from the request id: every entry would be stored again. The
        chunks do know it. That holds for each proposal of the branch, as a branch is
        promoted once. Only a file that was recovered asks the store, and without the
        write lock: what counts was published before the recovery, and one that is
        closed meanwhile withdraws this approval.
        """
        with self.state.read() as connection:
            if require_reviewed(connection) is None:
                return {}
            row = connection.execute(
                "SELECT branch_id, proposer, status FROM proposals WHERE principal_scope=? AND pipeline_id=?"
                " AND approval_id=?", (*scope.key, approval_id),
            ).fetchone()
            if (row is None or row["status"] in ("applied", "stale")
                    or (row["proposer"] != scope.principal and not grant.is_reviewer)):
                return {}
            unfinished = connection.execute(
                "SELECT proposal_id, items_json FROM proposals WHERE principal_scope=? AND pipeline_id=?"
                " AND branch_id=? AND status NOT IN ('applied', 'stale')", (*scope.key, row["branch_id"]),
            ).fetchall()
        # evidence id -> the entries that cite it first, which is what their chunks name in caused_by.
        cited: dict[str, list[tuple[str, str]]] = {}
        for proposal in unfinished:
            for entry in _entries(proposal):
                if entry.evidence_ids:
                    cited.setdefault(entry.evidence_ids[0], []).append((proposal["proposal_id"], entry.item_key))
        if not cited:
            return {}
        # All of them: ours may be older than any number of other chunks that rest on the same evidence.
        edges = self.sources.store.get_chunk_edges(
            list(cited), edge_types=["caused_by", "derived_from"], direction="in", limit=None)
        records = self.sources.records(edge.src_chunk_id for edge in edges)
        found: dict[str, set[str]] = {}
        for edge in edges:
            chunk = records.get(edge.src_chunk_id, {}).get("chunk")
            if chunk is None or not chunk.source_refs:
                continue
            try:
                first = require_token(chunk.source_refs[0], "request_id")
            except InvalidInput:
                continue  # no apply was ever made with that
            for proposal_id, key in cited[edge.dst_chunk_id]:
                if chunk.chunk_id == self._chunk_id(scope, proposal_id, first, key):
                    found.setdefault(proposal_id, set()).add(first)
        return found

    @staticmethod
    def _require_first_request(published: Mapping[str, set[str]], row: sqlite3.Row, request_id: str) -> None:
        """Refuse what would publish again something this branch has published already."""
        own = published.get(row["proposal_id"], set())
        if not own <= {request_id}:
            if len(own) > 1 or row["request_id"] is not None:  # bound to this id: the other is refused
                raise ChangeConflict("this merge was applied under several request ids; going on would store"
                                     " entries again, so the branch has to be abandoned")
            raise ChangeConflict(f"this merge was started as request {min(own)} before the recovery;"
                                 " apply it with that request id")
        for other in sorted(published.keys() - {row["proposal_id"]}):
            raise TransitionRefused(f"another merge of this branch was started as request {min(published[other])} of"
                                    f" proposal {other} before the recovery; finish that one first, or abandon the branch")

    def _participants(
        self, row: sqlite3.Row, pins: Mapping[str, str], entries: Sequence[BranchEntry], scope: Scope
    ) -> tuple[str | None, Grant | None, str]:
        """Everyone involved needs access now, not only when they acted.

        Returns why publishing must wait, if so, the approver's grant and the author's id."""
        approver, author = None, ""
        for role, name, reviewer in (("approver", row["approver"], True), ("proposer", row["proposer"], False),
                                     ("caller", scope.principal, False)):
            try:
                involved = authorize(self.directory, replace(scope, principal=name), reviewer=reviewer)
            except AccessDenied:
                return f"{role}_not_authorized", None, ""
            if not self._sees_all(pins, entries, scope, involved):
                return f"{role}_not_authorized", None, ""
            if role == "approver":
                approver = involved
            elif role == "proposer":
                author = involved.agent_id
        return None, approver, author

    def _outdated(
        self, row: sqlite3.Row, pins: Mapping[str, str], entries: Sequence[BranchEntry], ids: Mapping[str, str],
        request_id: str, scope: Scope,
    ) -> str | None:
        """Why the approval no longer covers a new write: it expired, or a pinned source moved."""
        now = self.clock.now()
        if now >= row["approval_expires_at"]:
            return "approval_expired"
        states = self.sources.resolve_many(pins, self._view(scope), now=now)
        for source_id, pinned in pins.items():
            # This merge's own replacements of the source, under whichever id it was pinned.
            ours = [e for e in entries if e.base_source_id is not None and pins[e.base_source_id] == pinned]
            if states[source_id].revision != pinned and not any(
                _is_ours(states[source_id].chunk, entry, ids[entry.item_key], request_id) for entry in ours
            ):
                return "base_changed"
        return None

    def _claim(self, row: sqlite3.Row, scope: Scope) -> str | None:
        """Mark the merge as running again, unless another caller ended it meanwhile."""
        with self.state.transaction() as connection:
            require_reviewed(connection)
            current = self._proposal(connection, scope, "proposal_id", row["proposal_id"])
            if current["status"] in ("applied", "stale"):
                return f"merge_{current['status']}"
            self._require_approval(current, row)
            if self._merging(connection, scope, row["branch_id"], ("applying", "partial"), row["proposal_id"]):
                return "another_merge_unfinished"
            connection.execute(
                "UPDATE proposals SET status='applying' WHERE principal_scope=? AND pipeline_id=?"
                " AND proposal_id=?", (*scope.key, row["proposal_id"]),
            )
        return None

    def _publish(
        self, row: sqlite3.Row, entry: BranchEntry, chunk_id: str, pins: Mapping[str, str], scope: Scope,
        approver: Grant, author: str, request_id: str, record: dict[str, Any] | None,
    ) -> str:
        """Write one entry and retire what it replaces. Returns its state."""
        base = entry.base_source_id
        existing = None if record is None else record.get("chunk")
        if record is not None and (existing is None or record.get("tombstoned")):
            return "withdrawn"
        if existing is None:
            evidence = self._evidence(entry, replace(scope, principal=approver.principal.name), approver)
            if base is not None:
                target = self._resolve(base, scope)
                if not self._still_at(target, pins[base], {chunk_id}):
                    return "base_changed"
                if target.chunk is not None and is_held(target.chunk, self.sources.held(self.state, scope)):
                    return "base_held"
            chunk = _chunk(entry, chunk_id, scope, request_id, author, supersedes=None if base is None
                           else token_head(pins[base]))
            # No higher than its weakest evidence (the store itself caps at the strongest).
            lowest = min(evidence, key=lambda c: c.base_trust)
            chunk, _ = clamp_chunk_to_sources(chunk, [lowest])
            self._require_reviewed(row, scope)  # last, so it speaks for the holds that were read above
            if not api.write_memory(chunk, store=self.sources.store, config=self.sources.config,  # type: ignore[arg-type]
                                    allow_duplicate=True):
                return "refused_by_store"
        elif existing.content != entry.content or request_id not in existing.source_refs:
            return "identity_conflict"
        self._require_reviewed(row, scope)  # these are writes too, also for a chunk that was there already
        self.sources.store.add_chunk_edges([
            ChunkEdge(src_chunk_id=chunk_id, dst_chunk_id=evidence_id, edge_type="derived_from",
                      created_by="ncp_consistency") for evidence_id in entry.evidence_ids
        ])
        if base is not None:
            old = token_head(pins[base])
            current = self._resolve(base, scope)
            if not self._still_at(current, pins[base], {chunk_id}):
                return "not_linked"  # someone replaced the base after our write; both are visible
            if current.chunk is None or current.chunk.chunk_id != chunk_id:
                self._require_reviewed(row, scope)
                if not self.sources.store.supersede(old, chunk_id):
                    return "not_linked"
            new_revision = self._resolve(base, scope).revision
            if new_revision is not None:
                self._require_reviewed(row, scope)
                self.impacts.ingest(f"merge:{digest(request_id, entry.item_key)[:40]}", base, pins[base],
                                    new_revision, scope)
        return "published" if existing is None else "reconciled"

    def _save_result(self, row: sqlite3.Row, key: str, result: dict[str, str], scope: Scope) -> None:
        """Record one entry's outcome. Callers may overlap: a lesser one never replaces a better one."""
        with self.state.transaction() as connection:
            current = self._proposal(connection, scope, "proposal_id", row["proposal_id"])
            self._require_approval(current, row)
            results: dict[str, dict[str, str]] = json.loads(current["results_json"])
            known = _RANK.get(results.get(key, {}).get("state", ""), 0)
            if current["status"] == "applied" or known > _RANK.get(result["state"], 0):
                return
            connection.execute(
                "UPDATE proposals SET results_json=?, updated_at=? WHERE principal_scope=? AND pipeline_id=?"
                " AND proposal_id=?",
                (dumps({**results, key: result}), self.clock.now(), *scope.key, row["proposal_id"]),
            )

    def _finish(
        self, row: sqlite3.Row, request_id: str, wanted: Literal["partial", "pending", "stale"], reason: str,
        ids: Mapping[str, str], scope: Scope,
    ) -> MergeResult:
        """End this attempt. The outcome follows from what all attempts recorded, not from this one alone."""
        try:
            visible = any(map(_is_live, self.sources.records(ids.values()).values()))
        except Exception:  # the store is down: do not claim that nothing is visible
            logger.warning("could not check what the merge published", exc_info=True)
            visible = True
        now = self.clock.now()
        with self.state.transaction() as connection:
            current = self._proposal(connection, scope, "proposal_id", row["proposal_id"])
            results: dict[str, dict[str, str]] = json.loads(current["results_json"])
            if current["status"] == "applied":
                return MergeResult("applied", row["proposal_id"], request_id, results, replayed=True)
            self._require_approval(current, row)  # a withdrawn call does not say how the merge ends
            for key, chunk_id in ids.items():
                results.setdefault(key, {"state": "not_attempted", "chunk_id": chunk_id})
            states = {result["state"] for result in results.values()}
            abandoned = current["status"] == "stale" and connection.execute(
                "SELECT 1 FROM branches WHERE principal_scope=? AND pipeline_id=? AND branch_id=?"
                " AND status='open'", (*scope.key, row["branch_id"]),
            ).fetchone() is None
            status: Literal["applied", "partial", "pending", "stale"]
            if states <= _DONE:
                status = "applied"
            elif abandoned:
                status = "stale"
            elif visible or states & (_WAS_PUBLISHED | {"uncertain"}):
                # An "uncertain" write may have landed; it is never reported as "nothing visible".
                status = "partial"
            else:
                status = "stale" if current["status"] == "stale" else wanted
            # "pending" keeps the approval usable: the proposal goes back to approved.
            stored = "approved" if status == "pending" else status
            connection.execute(
                "UPDATE proposals SET status=?, results_json=?, updated_at=? WHERE principal_scope=?"
                " AND pipeline_id=? AND proposal_id=?",
                (stored, dumps(results), now, *scope.key, row["proposal_id"]),
            )
            if status == "applied":
                connection.execute(
                    "UPDATE branches SET status='merged', updated_at=? WHERE principal_scope=? AND pipeline_id=?"
                    " AND branch_id=?", (now, *scope.key, row["branch_id"]),
                )
                connection.executemany(
                    "UPDATE branch_items SET status='promoted', updated_at=? WHERE principal_scope=?"
                    " AND pipeline_id=? AND branch_id=? AND item_key=?",
                    [(now, *scope.key, row["branch_id"], key) for key in results],
                )
            why = None if status == "applied" else reason
            self.state.audit(connection, scope, "merge_applied", "proposal", row["proposal_id"],
                             from_state=current["status"], to_state=stored, reason=why, request=request_id,
                             items={key: value["state"] for key, value in results.items()})
        return MergeResult(status, row["proposal_id"], request_id, results, why)

    def unfinished(self, scope: Scope, *, limit: int = 100) -> list[dict[str, str | None]]:
        """Merges that stopped part way: the caller's own, or all of them for a reviewer.

        Retry each with the same request id. ``approval_id`` is None after a
        recovery, until a reviewer has approved the proposal again."""
        grant = authorize(self.directory, scope)
        with self.state.read() as connection:
            rows = connection.execute(
                "SELECT proposal_id, approval_id, request_id, status FROM proposals WHERE principal_scope=?"
                " AND pipeline_id=? AND status IN ('applying', 'partial') AND (? OR proposer=?)"
                " ORDER BY created_at LIMIT ?",
                (*scope.key, int(grant.is_reviewer), scope.principal, max(1, limit)),
            ).fetchall()
        return [dict(row) for row in rows]

    # -- helpers ---------------------------------------------------------

    def _require_reviewed(self, row: sqlite3.Row, scope: Scope) -> None:
        """Also that the file is the newest one, as far as its witness knows, and still has this call's approval."""
        with self.state.exclusive() as connection:
            require_reviewed(connection)
            self.state.require_in_step(connection)
            self._require_approval(self._proposal(connection, scope, "proposal_id", row["proposal_id"]), row)

    @staticmethod
    def _require_approval(current: sqlite3.Row, started: sqlite3.Row) -> None:
        # A recovery that was closed meanwhile withdrew it, also if a reviewer has approved again since.
        if current["approval_id"] != started["approval_id"]:
            raise _withdrawn(current["proposal_id"])

    @staticmethod
    def _chunk_id(scope: Scope, proposal_id: str, request_id: str, item_key: str) -> str:
        return "sub_" + digest("promotion", *scope.key, proposal_id, request_id, item_key)[:32]

    @staticmethod
    def _still_at(current: SourceState, pinned: str, ours: set[str]) -> bool:
        """At the pinned revision, or already replaced by this very merge."""
        return current.revision == pinned or (current.chunk is not None and current.chunk.chunk_id in ours)

    def _resolve(self, source_id: str, scope: Scope) -> SourceState:
        return self.sources.resolve(source_id, self._view(scope), now=self.clock.now())

    @staticmethod
    def _view(scope: Scope) -> Any:
        return lambda chunk: in_pipeline(chunk, scope.pipeline_id)


def _chunk(
    entry: BranchEntry, chunk_id: str, scope: Scope, request_id: str, author: str, *,
    supersedes: str | None = None,
) -> SubconsciousChunk:
    # caused_by makes the store itself apply its derivation limits on this write.
    return SubconsciousChunk(
        chunk_id=chunk_id, layer=entry.layer, content=entry.content, src=entry.src,
        chunk_type="json" if _is_json(entry.content) else "prose", written_by=author,
        caused_by=entry.evidence_ids[0] if entry.evidence_ids else None, base_trust=entry.base_trust,
        conditions=list(entry.conditions), pipeline_id=scope.pipeline_id, supersedes=supersedes,
        source_refs=[request_id, *entry.evidence_ids],
    )


def _is_live(record: Mapping[str, Any] | None) -> bool:
    return record is not None and record.get("chunk") is not None


def _is_ours(chunk: SubconsciousChunk | None, entry: BranchEntry, chunk_id: str, request_id: str) -> bool:
    """The chunk this merge wrote for ``entry``, as it wrote it."""
    return (chunk is not None and chunk.chunk_id == chunk_id and chunk.content == entry.content
            and request_id in chunk.source_refs)


def _is_json(text: str) -> bool:
    try:
        return isinstance(json.loads(text), (dict, list))
    except ValueError:
        return False


def _by_target(branch: Branch | None) -> dict[str, list[BranchEntry]]:
    out: dict[str, list[BranchEntry]] = {}
    for entry in branch.entries if branch else ():
        if entry.status != "rejected":
            out.setdefault(entry.base_source_id or entry.item_key, []).append(entry)
    return out


_PAYLOAD_FIELDS = (
    "item_key", "content", "base_source_id", "layer", "src", "base_trust", "base_revision",
)


def _payload(entry: BranchEntry) -> dict[str, Any]:
    return {
        **{name: getattr(entry, name) for name in _PAYLOAD_FIELDS},
        "evidence_ids": list(entry.evidence_ids), "conditions": list(entry.conditions),
    }


def _from_payload(raw: dict[str, Any]) -> BranchEntry:
    return BranchEntry(**{**raw, "evidence_ids": tuple(raw["evidence_ids"]),
                          "conditions": tuple(raw["conditions"])})


def _entries(proposal: sqlite3.Row) -> list[BranchEntry]:
    return [_from_payload(p) for p in json.loads(proposal["items_json"])]


def _entry(row: sqlite3.Row) -> BranchEntry:
    return BranchEntry(
        **{name: row[name] for name in _PAYLOAD_FIELDS}, status=row["status"],
        rejected_reason=row["rejected_reason"], evidence_ids=tuple(json.loads(row["evidence_json"])),
        conditions=tuple(json.loads(row["conditions_json"])),
    )
