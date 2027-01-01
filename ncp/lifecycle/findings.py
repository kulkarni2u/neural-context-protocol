"""Findings of one task, for another: whether this reader may see one now, whether it holds, and who has checked it.

A finding stays where it is, in the pipeline of its task. Another task gets
its id and asks. Every answer is made anew, as that reader, from the ledger,
the guard and git, and is kept nowhere. What the reader may not see is absent,
whatever the reason: the finding itself, something it was made from, or a
claim that competes with it.

A finding that was withdrawn, or made from something that was, is gone. One
that is older than its files, replaced, or past its time says so and has no
text. Of two claims that contradict each other neither is chosen, unless a
reviewer decided about it, no earlier than the other took effect. And a claim
is only usable by a run that has checked it itself.
"""

from __future__ import annotations

import json
import re
import sqlite3
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from difflib import SequenceMatcher
from typing import TYPE_CHECKING, Any, Literal

from ncp.consistency.errors import AccessDenied
from ncp.consistency.state import digest, dumps
from ncp.intelligence.records import RecordError, Verification, VerificationRecord, parse_record
from ncp.integration.visibility import VisibleRecord
from ncp.lifecycle import records
from ncp.lifecycle.contract import BeforeModelCall, Finding, ResolveFinding, VerifyFinding
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.ledger import Task
from ncp.lifecycle.matching import Question, match
from ncp.lifecycle.reading import APPLIES, Known, View, refusals, with_view
from ncp.lifecycle.records import Item
from ncp.lifecycle.revisions import Edges, any_touches, unchanged
from ncp.stores.consolidation import claim_value_substitutions, same_claim_shape

if TYPE_CHECKING:
    from ncp.lifecycle.knowledge import GuardedKnowledge

# How far a finding is followed to what it was made from. One that goes further is uncertain.
MAX_STEPS = 8
MAX_ANCESTORS = 64
# What ``finding.v1`` has room for. Nobody can check a finding with more sources; of the claims against it these are named.
MAX_SOURCES = 200
MAX_CONFLICTS = 100
# Ids in one receipt.
MAX_OFFERS = 5
# From here on two statements about the same code are one sentence with something else in it.
_SAME_SENTENCE = 0.8
_ESCAPED = re.compile(r"^\\(?=\s*(?:evidence|applies to)\s*:)", re.IGNORECASE | re.MULTILINE)
_CODES = {"unknown_kind": "unsupported_record", "unsupported_major_version": "unsupported_record"}
_METHODS = {"test": "test", "file": "source_read", "commit": "commit"}

Status = Literal["current", "stale", "superseded", "expired", "uncertain", "unresolved"]


@dataclass(frozen=True, slots=True)
class Detail:
    """What ``items`` has no column for. An older package can still use the ledger, and does not see this."""

    run_id: str | None
    effective_at: float
    subject: str | None = None
    # Facts that a reviewer has called true as well.
    distinct: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class Verdict:
    principal: str
    # A run id is what the caller says. Another task can have the same, and has not checked anything by that.
    task_id: str
    run_id: str
    decision: str
    # source_id -> the commit it was checked at.
    checked: Mapping[str, str]
    # Where the verifier's task was.
    revision: str


@dataclass(frozen=True, slots=True)
class Ground:
    """What the ledger said at one moment."""

    items: Mapping[str, Item]
    # The digest of a text -> everything that says it, in whatever task and revision.
    saying: Mapping[str, tuple[Item, ...]]
    details: Mapping[str, Detail]
    # finding -> every run that has recorded it.
    runs: Mapping[str, frozenset[str]]
    # item id -> what was decided about it, or "queued".
    decided: Mapping[str, frozenset[str]]
    # finding -> the facts that were published after looking at it, each in its latest version.
    published: Mapping[str, frozenset[str]]
    # The same facts as they were published, whatever has replaced them since.
    first_published: Mapping[str, frozenset[str]]
    verdicts: Mapping[str, tuple[Verdict, ...]]
    edges: Edges


@dataclass(slots=True)
class Lineage:
    """An item and everything it was made from, as far as that could be followed."""

    items: list[Item]
    # Something in it cannot be read by this reader, or was withdrawn.
    hidden: bool = False
    # A note that is no longer current.
    stale: bool = False
    # A cycle, or further than it is followed.
    broken: bool = False
    # Made from a note that nobody said the evidence of.
    unknown: bool = False


@dataclass(frozen=True, slots=True)
class State:
    status: Status
    superseded_by: str | None = None
    conflicts: tuple[str, ...] = ()


# -- the tables -----------------------------------------------------------


def read_ground(connection: sqlite3.Connection) -> Ground:
    every = records.everything(connection)
    items, published = records.as_decided(connection, [item for item, _ in every])
    details = {item.item_id: Detail(None, created_at) for item, created_at in every}
    runs: dict[str, set[str]] = {}
    for row in connection.execute("SELECT item_id, run_id FROM finding_runs"):
        runs.setdefault(row["item_id"], set()).add(row["run_id"])
    for row in connection.execute("SELECT * FROM finding_details"):
        details[row["item_id"]] = Detail(
            row["run_id"], row["effective_at"], row["subject"], frozenset(json.loads(row["distinct_json"])))
    decided: dict[str, set[str]] = {}
    first: dict[str, set[str]] = {}
    for row in connection.execute("SELECT item_id, kind, state, result_id FROM candidates"):
        decided.setdefault(row["item_id"], set()).add(row["state"])
        if row["kind"] == "finding" and row["state"] == "published" and row["result_id"] is not None:
            first.setdefault(row["item_id"], set()).add(row["result_id"])
    verdicts: dict[str, list[Verdict]] = {}
    for row in connection.execute("SELECT * FROM verifications ORDER BY rowid"):
        verdicts.setdefault(row["finding_id"], []).append(Verdict(
            row["principal"], row["task_id"], row["run_id"], row["decision"], json.loads(row["checked_json"]),
            row["revision"]))
    saying: dict[str, list[Item]] = {}
    for item in items:
        saying.setdefault(item.text_sha256, []).append(item)
    return Ground(
        items={item.item_id: item for item in items}, saying={k: tuple(v) for k, v in saying.items()}, details=details,
        runs={k: frozenset(v) for k, v in runs.items()}, decided={k: frozenset(v) for k, v in decided.items()},
        published=published, first_published={k: frozenset(v) for k, v in first.items()},
        verdicts={k: tuple(v) for k, v in verdicts.items()}, edges=records.changes(connection))


def add_detail(connection: sqlite3.Connection, item_id: str, *, run_id: str | None, effective_at: str | float | None,
               subject: str | None, distinct: Iterable[str] = ()) -> None:
    if effective_at is None:
        effective_at = time.time()
    elif isinstance(effective_at, str):
        effective_at = datetime.fromisoformat(effective_at).timestamp()
    connection.execute("INSERT OR IGNORE INTO finding_details VALUES (?,?,?,?,?)",
                       (item_id, run_id, effective_at, subject, dumps(sorted(distinct))))
    if run_id is not None:
        connection.execute("INSERT OR IGNORE INTO finding_runs VALUES (?,?)", (item_id, run_id))


def forget_run(connection: sqlite3.Connection, item_id: str) -> None:
    """Somebody recorded it who is not known as a run, so nobody can say any more who is independent of it."""
    if _has_tables(connection):
        connection.execute("UPDATE finding_details SET run_id=NULL WHERE item_id=?", (item_id,))


def _has_tables(connection: sqlite3.Connection) -> bool:
    return connection.execute("SELECT 1 FROM sqlite_master WHERE name='finding_details'").fetchone() is not None


def has_detail(connection: sqlite3.Connection, item_id: str) -> bool:
    return _has_tables(connection) and connection.execute(
        "SELECT 1 FROM finding_details WHERE item_id=?", (item_id,)).fetchone() is not None


def detail_of(connection: sqlite3.Connection, item_id: str) -> Detail:
    """What is known about a fact, for its next version. ``distinct`` also has those that name this one."""
    created_at = connection.execute("SELECT created_at FROM items WHERE item_id=?", (item_id,)).fetchone()[0]
    if not _has_tables(connection):
        return Detail(None, created_at)
    row = connection.execute("SELECT * FROM finding_details WHERE item_id=?", (item_id,)).fetchone()
    others = {other["item_id"] for other in connection.execute("SELECT item_id, distinct_json FROM finding_details")
              if item_id in json.loads(other["distinct_json"])}
    if row is None:
        return Detail(None, created_at, distinct=frozenset(others))
    return Detail(row["run_id"], row["effective_at"], row["subject"], frozenset({*json.loads(row["distinct_json"]), *others}))


def subject_of(connection: sqlite3.Connection, item_id: str) -> str | None:
    row = connection.execute("SELECT subject FROM finding_details WHERE item_id=?", (item_id,)).fetchone()
    return None if row is None else row["subject"]


def verdicts_about(connection: sqlite3.Connection, item_id: str) -> dict[str, int]:
    """How many have said what: a run counts once for each task and principal it was in."""
    return {row[0]: row[1] for row in connection.execute(
        "SELECT decision, COUNT(*) FROM (SELECT DISTINCT decision, principal, task_id, run_id FROM verifications"
        " WHERE finding_id=?) GROUP BY 1", (item_id,))}


# -- one reader, one moment -----------------------------------------------


@dataclass(slots=True)
class Look:
    """What one task may see in one revision. Not kept: the next question looks again."""

    knowledge: GuardedKnowledge
    task: Task
    revision: str
    ground: Ground
    now: float
    _seen: dict[str, VisibleRecord | None] = field(default_factory=dict)
    _lineages: dict[str, Lineage] = field(default_factory=dict)
    _holding: dict[str, str | None] | None = None
    # The contradictions that the store has links for.
    _named: dict[str, set[str]] = field(default_factory=dict)
    _against: dict[tuple[str, str], list[tuple[Item, Status]]] = field(default_factory=dict)

    # -- what may be read --------------------------------------------------

    def load(self, items: Iterable[Item]) -> None:
        """Ask the guard about all of these at once."""
        by_pipeline: dict[str, list[str]] = {}
        for item in items:
            if item.item_id not in self._seen:
                # A fact is global, and read from where the task is. A finding is read in its own pipeline.
                where = self.task.pipeline_id if item.kind == "fact" else item.pipeline_id
                by_pipeline.setdefault(where, []).append(item.item_id)
        for pipeline_id, item_ids in by_pipeline.items():
            try:
                found = self.knowledge._guard(self.task.principal, pipeline_id).resolve(item_ids).records
            except AccessDenied:
                found = {}
            self._seen.update({item_id: found.get(item_id) for item_id in item_ids})

    def text(self, item: Item) -> str | None:
        """The statement, if this reader may have it and it is still what was recorded."""
        self.load([item])
        record = self._seen[item.item_id]
        if record is None or item.state == "revoked":
            return None
        text = _ESCAPED.sub("", record.chunk.content.partition(APPLIES)[0].partition("\nevidence: ")[0])
        return text if records.text_digest(text) == item.text_sha256 else None

    def offered(self, item: Item) -> bool:
        """Whether its author put it forward and no reviewer has turned it down."""
        if item.kind == "fact":
            return item.state != "revoked"
        decided = self.ground.decided.get(item.item_id, frozenset())
        return self.ground.details[item.item_id].run_id is not None and item.state != "revoked" and (
            bool(decided & {"queued", "published"}) or (item.state == "replaced" and "withdrawn" in decided)) and (
            not self._turned_down(item) or bool(self._confirmed(item)))

    # -- what a reviewer has said about a statement -------------------------
    # A decision is about what is said, not about one record of it: saying it again, in another task or at another
    # commit, does not undo it. What undoes it is a fact in force with the same words.

    def _statement(self, item: Item) -> list[Item]:
        """The item and every other one that says the same about the same."""
        published = self.ground.published.get(item.item_id, ())
        return [item, *(other for other in self.ground.saying[item.text_sha256] if other.item_id != item.item_id and (
            other.item_id in published or self._same_matter(item, other)))]

    def _turned_down(self, item: Item) -> bool:
        """Whether it was withdrawn, or rejected, and there is nothing to read instead."""
        said = self._statement(item)
        if any(other.state == "revoked" for other in said):
            return True
        if corrections := self._corrections(item):  # withdrawing those is no word for what they had replaced
            return all(self.ground.items[fact].state in ("revoked", "replaced") for fact in corrections)
        return any("rejected" in self.ground.decided.get(other.item_id, ()) for other in said)

    def _corrections(self, item: Item) -> set[str]:
        """The facts in other words that a reviewer made of it, or put in its place, each in its latest version.

        Also if the reviewer went back to these words since: that is no fact in force, or this would be empty.
        """
        if item.kind == "fact" or self._confirmed(item):
            return set()
        found = set()
        for said in self._statement(item):
            for fact_id in (said.item_id,) if said.kind == "fact" else self.ground.first_published.get(said.item_id, ()):
                fact = self.ground.items[fact_id]
                seen, other = {fact_id}, None if fact.text_sha256 == item.text_sha256 else fact_id
                while fact.state == "replaced" and (
                        after := self.ground.items.get(fact.replaced_by or "")) is not None and after.item_id not in seen:
                    fact = after
                    seen.add(fact.item_id)
                    other = other if fact.text_sha256 == item.text_sha256 else fact.item_id
                if other is not None:
                    found.add(other)
        return found

    def _confirmed(self, item: Item) -> list[Item]:
        """The facts in force that say the same about the same. No run overrules a reviewer for the others."""
        return [fact for fact in self._statement(item) if fact.kind == "fact" and fact.state == "live"
                and self.available(fact.item_id) is not None and self.standing(fact) == "current"]

    def _same_matter(self, item: Item, other: Item) -> bool:
        return self._same_subject(item, other) or any_touches(item.paths, other.paths) or bool(
            set(item.symbols) & set(other.symbols))

    def _same_subject(self, item: Item, other: Item) -> bool:
        subject = self.ground.details[item.item_id].subject
        return subject is not None and self.ground.details[other.item_id].subject == subject

    def available(self, item_id: str) -> Item | None:
        """The item, unless it is absent for this reader. Why is not said, here or to anybody."""
        item = self.ground.items.get(item_id)
        if item is None or not self.offered(item) or self.text(item) is None or self.lineage(item).hidden:
            return None
        return item

    # -- what it was made from ---------------------------------------------

    def lineage(self, item: Item) -> Lineage:
        known = self._lineages.get(item.item_id)
        if known is None:
            known = self._lineages[item.item_id] = Lineage([item])
            self._follow(item, known, (item.item_id,))
        return known

    def _follow(self, item: Item, found: Lineage, path: tuple[str, ...]) -> None:
        for source_id in item.derived_from:
            source = self.ground.items.get(source_id) or self._note(item, source_id, found)
            if source is None:
                continue
            if source.item_id in path or len(path) > MAX_STEPS or len(found.items) >= MAX_ANCESTORS:
                found.broken = True
                continue
            if any(source.item_id == other.item_id for other in found.items):
                continue
            found.items.append(source)
            if self.text(source) is None:
                found.hidden = True
            self._follow(source, found, (*path, source.item_id))

    def _note(self, item: Item, source_id: str, found: Lineage) -> Item | None:
        """Something that is not in the ledger: another name of an item, or a note of the same task."""
        if self._holding is None:
            self._holding = self._known.reasons(self.revision, self.knowledge.git)
        holding = frozenset(item_id for item_id, reason in self._holding.items() if reason is None)
        guard = with_view(self.knowledge._guard(self.task.principal, item.pipeline_id),
                          View(failing=frozenset(self._holding) - holding, holding=holding, shown_facts=holding))
        try:
            record = guard.resolve([source_id]).records.get(source_id)
        except AccessDenied:
            record = None
        if record is None:
            found.hidden = True
            return None
        same = self.ground.items.get(record.chunk.chunk_id)
        if same is None:
            found.unknown = True
            found.stale |= record.stale
        return same

    # -- whether it holds --------------------------------------------------

    @property
    def _known(self) -> Known:
        items = self.ground.items.values()
        return Known(tuple(i for i in items if i.kind == "fact"), tuple(i for i in items if i.kind == "finding"), {},
                     self.ground.edges)

    def _own(self, item: Item) -> str | None:
        return Known((), (), {}, self.ground.edges).why_not(item, self.revision, self.knowledge.git)

    def standing(self, item: Item) -> Status:
        """Its status without looking at other claims."""
        lineage = self.lineage(item)
        own, others = self._own(item), {self._own(source) for source in lineage.items[1:]}
        record = self._seen.get(item.item_id)
        if own == "replaced":
            return "superseded"
        if own == "expired" or "expired" in others:
            return "expired"
        if own == "stale" or others & {"stale", "replaced"} or lineage.stale or (record is not None and record.stale):
            return "stale"
        unproven = own is not None or bool(others - {None}) or lineage.broken or len(self.sources(item)) > MAX_SOURCES
        return "uncertain" if unproven or self.ground.details[item.item_id].effective_at > self.now else "current"

    def state(self, item: Item) -> State:
        status = self.standing(item)
        if status != "current":
            by = item.replaced_by if status == "superseded" else None
            return State(status, by if by is not None and self.available(by) is not None else None)
        # What it was made from has to be undisputed as well.
        ground = {self._disputed(source).status for source in self.lineage(item).items[1:]}
        if ground - {"current"}:
            return State("stale" if "superseded" in ground else "uncertain")
        return self._disputed(item)

    def _disputed(self, item: Item) -> State:
        """Whether something speaks against an item that holds otherwise."""
        if stronger := self._stronger(item):
            return State("superseded", stronger[0])
        rivals = self._rivals(item, "finding")
        self._load_named(rivals)
        competing = {rival.item_id for rival in rivals + self._rivals(item, "fact")
                     if not self._settles(item, rival) and not self._stronger(rival)}
        waiting = self._waiting(item)
        rejected = not self._confirmed(item) and (self._turned_down(item) or any(
            verdict.decision == "rejected" and self.stands(verdict, item)
            for verdict in self.ground.verdicts.get(item.item_id, ())))
        return State("uncertain" if waiting else "unresolved" if competing or rejected else "current",
                     conflicts=tuple(sorted(competing | waiting)))

    def _stronger(self, item: Item) -> list[str]:
        """The facts that have settled it. A fact that another fact contradicts decides nothing."""
        if item.kind == "fact":
            return []
        return sorted(fact.item_id for fact in self._rivals(item, "fact")
                      if self._settles(fact, item) and not self._rivals(fact, "fact"))

    def _waiting(self, item: Item) -> set[str]:
        """The facts that had settled it and that nobody can rely on now.

        That is not a decision for the claim: it does not return by itself.
        """
        details = self.ground.details
        return {fact.item_id for fact, status in self._contradicting(item, "fact")
                if status in ("stale", "expired") and self._settles(fact, item) and not any(
                    details[other.item_id].effective_at >= details[fact.item_id].effective_at
                    for other in self._confirmed(item))}

    def settled(self, item: Item) -> bool:
        """Whether a reviewer has decided against it, even if the decision cannot be relied on now."""
        return bool(self._stronger(item) or self._waiting(item))

    def _rivals(self, item: Item, kind: str) -> list[Item]:
        """The claims this reader may see that say something else about the same, and are not known to be over.

        One that cannot be checked in this revision counts: nobody has shown that it is wrong.
        """
        return [other for other, status in self._contradicting(item, kind) if status in ("current", "uncertain")]

    def _contradicting(self, item: Item, kind: str) -> list[tuple[Item, Status]]:
        """The same with those that do not hold any more, except what a reviewer or its author has ended."""
        if (known := self._against.get((item.item_id, kind))) is not None:
            return known
        text, details = self.text(item), self.ground.details
        assert text is not None
        # What a reviewer called true beside a fact is true beside a finding with the same words.
        names = {item.item_id, *(fact.item_id for fact in self._confirmed(item))}
        distinct = {other for name in names for other in details[name].distinct}
        reworded = self._corrections(item)
        about = []
        for other in self.ground.items.values():
            in_force = other.state == "live" or (kind == "fact" and other.state == "stale")
            if other.kind == kind and other.item_id != item.item_id and in_force and self.offered(other) and (
                    other.item_id in reworded or self._same_matter(item, other)) and not (
                    other.item_id in distinct or names & details[other.item_id].distinct):
                about.append(other)
        found: list[tuple[Item, Status]] = []
        if about:
            self._load_named([item])
            named = self._named[item.item_id]
            self.load(about)
            for other in about:
                theirs = self.text(other)
                if theirs is not None and (
                        other.item_id in named or other.item_id in reworded
                        or contradicts(text, theirs, same_subject=self._same_subject(item, other))) and (
                        self.available(other.item_id) is not None
                        and details[other.item_id].effective_at <= self.now):
                    found.append((other, self.standing(other)))
        self._against[item.item_id, kind] = found
        return found

    def _load_named(self, items: Iterable[Item]) -> None:
        """Ask the store about all of these at once."""
        item_ids = [item.item_id for item in items if item.item_id not in self._named]
        if not item_ids:
            return
        self._named.update({item_id: set() for item_id in item_ids})
        guard = self.knowledge._guard(self.task.principal, self.task.pipeline_id)
        for edge in guard.own_store.get_chunk_edges(item_ids, edge_types=["contradicts"], direction="both", limit=None):
            for one, other in ((edge.src_chunk_id, edge.dst_chunk_id), (edge.dst_chunk_id, edge.src_chunk_id)):
                if one in self._named:
                    self._named[one].add(other)

    def _settles(self, strong: Item, weak: Item) -> bool:
        """Whether ``strong`` decides about ``weak``. Being newer, or said more often, does not."""
        if strong.kind != "fact" or weak.kind != "finding":
            return False
        details = self.ground.details
        return strong.item_id in self._corrections(weak) or (
            details[strong.item_id].effective_at >= details[weak.item_id].effective_at)

    # -- who has checked it ------------------------------------------------

    def stands(self, verdict: Verdict, item: Item) -> bool:
        """Whether a verdict is about the files as they are in this revision."""
        if verdict.decision != "accepted":  # without a proof that something is different, it stands
            return self._same(verdict.revision, self.revision, item.paths) is not False
        sources = self.sources(item)
        return set(verdict.checked) == set(sources) and all(
            self._same(checked, self.revision, _paths(sources[source_id])) is True
            for source_id, checked in verdict.checked.items())

    def said(self, item: Item) -> str | None:
        """What this run has said, in this task, about the item as it is now."""
        reader = (self.task.principal, self.task.task_id, self.task.run_id)
        mine = [verdict for verdict in self.ground.verdicts.get(item.item_id, ())
                if (verdict.principal, verdict.task_id, verdict.run_id) == reader]
        return next((verdict.decision for verdict in reversed(mine) if self.stands(verdict, item)), None)

    def usable(self, item_id: str) -> bool:
        item = self.available(item_id)
        return item is not None and self.state(item).status == "current" and self.said(item) == "accepted"

    def runs(self, item: Item) -> set[str]:
        """Every run that found it or something it was made from. None of them is a second pair of eyes.

        For a fact these are the runs of the findings a reviewer looked at.
        """
        return {run for item_id in self._behind(item) for run in self.ground.runs.get(item_id, ())}

    def _behind(self, item: Item) -> set[str]:
        """The item, what it was made from, and for a fact the findings a reviewer looked at."""
        seen: set[str] = set()
        frontier = {origin.item_id for origin in self.lineage(item).items}
        while frontier:
            seen |= frontier
            looked_at = {finding for finding, facts in self.ground.published.items() if facts & frontier}
            made_from = {source for item_id in frontier for source in self.ground.items[item_id].derived_from}
            frontier = ((looked_at | made_from) & set(self.ground.items)) - seen
        return seen

    def _same(self, old: str, new: str, paths: Sequence[str]) -> bool | None:
        return unchanged(old, new, paths, git=self.knowledge.git, edges=self.ground.edges) if paths else True

    # -- where it comes from -----------------------------------------------

    def sources(self, item: Item) -> dict[str, Mapping[str, str]]:
        """The evidence at the root, by its scoped name. The same file at another revision is the same source."""
        workspace, project = self.knowledge.scope
        found: dict[str, Mapping[str, str]] = {}
        for origin in self.lineage(item).items:
            for entry in origin.evidence:
                name = f"src_{digest('finding-source', workspace, project, entry['kind'], entry['ref'])[:20]}"
                found.setdefault(name, entry)
        return found

    def origins(self, item: Item) -> dict[str, Any]:
        """How many origins say the same. Reports that share a run, a file or a commit have one."""
        reports = [item, *(
            other for other in self.ground.items.values()
            if other.item_id != item.item_id and other.text_sha256 == item.text_sha256 and other.state == "live"
            and self.available(other.item_id) is not None and self.standing(other) == "current")]
        groups: list[set[tuple[str, str]]] = []
        unknown = False
        for report in reports:
            lineage = self.lineage(report)
            roots = {("run", run) for run in self.runs(report)}
            evidence = [e for origin in lineage.items for e in origin.evidence]
            unknown |= lineage.unknown or lineage.broken or not evidence or any(
                self.ground.items[i].kind == "finding" and self.ground.details[i].run_id is None
                for i in self._behind(report))
            roots |= {("file", _paths(e)[0]) if _paths(e) else ("commit", e["ref"]) for e in evidence}
            roots |= {("item", origin.item_id) for origin in lineage.items}
            touching = [group for group in groups if group & roots]
            groups = [group for group in groups if not group & roots] + [roots.union(*touching)]
        return {"count": len(groups), "independence": (
            "unknown" if unknown else "single" if len(reports) == 1 else "shared" if len(groups) == 1 else "independent")}


def contradicts(one: str, other: str, *, same_subject: bool) -> bool:
    """Whether two statements cannot both be so: another number, the opposite, or one word exchanged.

    Without a common subject they have to be the same sentence otherwise. No
    model is asked, so this finds the plain cases. What it misses, a reviewer or
    the receiver can still reject.
    """
    if not same_subject:
        alike = SequenceMatcher(None, one.casefold(), other.casefold())
        # The first two are never less than the third, and much faster.
        if any(ratio() < _SAME_SENTENCE for ratio in (alike.real_quick_ratio, alike.quick_ratio, alike.ratio)):
            return False
    return not same_claim_shape(one, other) or 1 <= claim_value_substitutions(one, other) <= 2


def _paths(evidence: Mapping[str, str]) -> list[str]:
    if evidence["kind"] == "commit":
        return []
    return [evidence["ref"].partition("::" if evidence["kind"] == "test" else "#")[0]]


# -- the questions --------------------------------------------------------


class Findings:
    """The two events, and what a receipt offers. Only made if ``[lifecycle] verified_findings`` is on."""

    def __init__(self, knowledge: GuardedKnowledge) -> None:
        self._knowledge = knowledge

    @property
    def capability(self) -> dict[str, Any]:
        workspace, project = self._knowledge.scope
        return {"finding": 1, "verification": 1, "workspace_id": workspace, "project_id": project}

    def look(self, task: Task, revision: str | None = None) -> Look:
        if task.run_id is None:
            raise LifecycleError("capability_unavailable", "the task was started before this was switched on")
        self._knowledge.authorize(task.principal, task.pipeline_id)
        with self._knowledge.ledger.reading() as connection:
            ground = read_ground(connection)
        return Look(self._knowledge, task, revision or task.revision, ground, time.time())

    def resolve(self, task: Task, asked: ResolveFinding) -> dict[str, Any]:
        with refusals():
            return self._resolve(self.look(task, asked.revision), asked)

    def _resolve(self, look: Look, asked: ResolveFinding) -> dict[str, Any]:
        task, (workspace, project) = look.task, self._knowledge.scope
        item = look.available(asked.finding_id) if (
            asked.workspace_id, asked.project_id) == (workspace, project) else None
        if item is None:
            raise LifecycleError("finding_unavailable")
        state, detail, said = look.state(item), look.ground.details[item.item_id], look.said(item)
        return {
            "finding": {
                "schema_version": 1, "record_id": item.item_id, "workspace_id": workspace, "project_id": project,
                "pipeline_id": task.pipeline_id, "task_id": task.task_id, "run_id": task.run_id,
                "occurred_at": _iso(look.now), "kind": "finding",
                "payload": {
                    "status": state.status,
                    "claim": look.text(item) if state.status in ("current", "unresolved") else None,
                    "subject": detail.subject,
                    "sources": [{"source_id": name, **{k: entry[k] for k in ("kind", "ref", "revision")}}
                                for name, entry in list(look.sources(item).items())[:MAX_SOURCES]],
                    # Of a fact it is only said that it was reviewed: whose finding it was is private.
                    "origin_run_id": detail.run_id or f"review_{digest('review-of', item.item_id)[:16]}",
                    "verification_method": "review" if item.kind == "fact" else next(
                        (_METHODS[kind] for kind in _METHODS if any(e["kind"] == kind for e in item.evidence)), "none"),
                    "effective_at": _iso(detail.effective_at),
                    "valid_until": None if item.valid_until is None else _iso(item.valid_until),
                    "superseded_by": state.superseded_by, "conflicts_with": list(state.conflicts[:MAX_CONFLICTS]),
                    "origins": look.origins(item),
                },
            },
            "usable": state.status == "current" and said == "accepted",
            "verified": said,
        }

    def verify(self, task: Task, given: VerifyFinding) -> Callable[[], Callable[[sqlite3.Connection], dict[str, Any]]]:
        """Check who may say this about what. The rest is for :meth:`LifecycleService._once`.

        The first part runs for a repeated request as well, so that one gets no
        answer about something that is gone.
        """
        with refusals():
            return self._verify(task, _verification(given.record), given.revision)

    def _verify(self, task: Task, record: VerificationRecord, revision: str | None) -> Callable[
            [], Callable[[sqlite3.Connection], dict[str, Any]]]:
        workspace, project = self._knowledge.scope
        if (record.workspace_id, record.project_id, record.pipeline_id, record.task_id, record.run_id) != (
                workspace, project, task.pipeline_id, task.task_id, task.run_id):
            raise LifecycleError("scope_conflict")
        look, told = self.look(task, revision), record.payload
        item = look.available(told.finding_id)
        if item is None:
            raise LifecycleError("finding_unavailable")
        if task.run_id in look.runs(item):
            raise LifecycleError("not_independent")
        checked = {entry.source_id: entry.revision for entry in told.checked_revisions}
        basis = digest("verification-basis", task.task_id, item.item_id, sorted(checked.items()))
        # Before the task was a part of it. Such a row still counts, for the task that it names.
        earlier_basis = digest("verification-basis", item.item_id, sorted(checked.items()))

        def work() -> Callable[[sqlite3.Connection], dict[str, Any]]:
            with refusals():
                fits = _fits(look, item, told, checked)

            def apply(connection: sqlite3.Connection) -> dict[str, Any]:
                # A reviewer may have decided since. Nobody else can while this transaction is open.
                look.ground = read_ground(connection)
                before = look.lineage(item).items
                after = [look.ground.items[origin.item_id] for origin in before]
                if not look.offered(after[0]) or any(origin.state == "revoked" for origin in after):
                    raise LifecycleError("finding_unavailable")
                answer = {"finding_id": item.item_id, "record_id": record.record_id}
                earlier = connection.execute(
                    "SELECT digest FROM verifications WHERE principal=? AND record_id=?",
                    (task.principal, record.record_id)).fetchone()
                if earlier is not None:
                    if earlier["digest"] != record.digest():
                        raise LifecycleError("verification_conflict")
                    return {**answer, "status": "duplicate"}
                same = connection.execute(
                    "SELECT decision FROM verifications"
                    " WHERE principal=? AND task_id=? AND run_id=? AND finding_id=? AND basis IN (?,?)",
                    (task.principal, task.task_id, task.run_id, item.item_id, basis, earlier_basis)).fetchone()
                if same is not None:
                    if same["decision"] != told.decision:
                        raise LifecycleError("verification_conflict")
                    return {**answer, "status": "duplicate"}
                if not fits or [o.state for o in after] != [o.state for o in before]:
                    raise LifecycleError("verification_outdated")
                connection.execute("INSERT INTO verifications VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                    task.principal, record.record_id, record.digest(), item.item_id, task.run_id, task.task_id,
                    look.revision, told.decision, told.reason, dumps(checked), basis, dumps(list(told.evidence_refs)),
                    record.occurred_at, time.time()))
                return {**answer, "status": "accepted"}

            return apply

        return work

    def offers(self, task: Task, asked: BeforeModelCall) -> list[str]:
        """Ids of what other tasks found about the files and symbols of this turn, for the run to resolve and check."""
        if task.run_id is None:
            return []
        with refusals():
            return self._offers(self.look(task, asked.revision), asked)

    def _offers(self, look: Look, asked: BeforeModelCall) -> list[str]:
        task = look.task
        question = Question.of(asked.text, asked.paths, asked.symbols)
        ranked = []
        for item in look.ground.items.values():
            if item.kind != "finding" or item.state != "live" or item.pipeline_id == task.pipeline_id or (
                    not look.offered(item)):
                continue
            if any(look.ground.items[fact].state == "live" for fact in look.ground.published.get(item.item_id, ())):
                continue  # that one is in the context itself
            found = match(question, paths=item.paths, symbols=item.symbols, words=frozenset())
            if found is not None:
                ranked.append((-found.score, -look.ground.details[item.item_id].effective_at, item.item_id))
        ids: list[str] = []
        for _, _, item_id in sorted(ranked):
            if len(ids) == MAX_OFFERS:
                break
            item = look.ground.items[item_id]
            if self._worth_a_look(look, item_id) and task.run_id not in look.runs(item) and look.said(item) is None:
                ids.append(item_id)
        return ids

    def still_offered(self, task: Task, revision: str, item_ids: Sequence[str]) -> list[str]:
        """For a receipt that is shown again: without what is gone since."""
        if not item_ids:
            return []
        with refusals():
            look = self.look(task, revision)
            return [item_id for item_id in item_ids if self._worth_a_look(look, item_id)]

    def usable(self, task: Task, item_ids: Iterable[str]) -> set[str]:
        """Those that this run has accepted and that are current: something may be made from them."""
        if task.run_id is None:
            return set()
        with refusals():
            look = self.look(task)
            return {item_id for item_id in item_ids if look.usable(item_id)}

    @staticmethod
    def _worth_a_look(look: Look, item_id: str) -> bool:
        item = look.available(item_id)
        return item is not None and look.standing(item) == "current" and not look.settled(item)


def _fits(look: Look, item: Item, told: Verification, checked: Mapping[str, str]) -> bool:
    """Whether what was checked is the finding as it is now."""
    sources = look.sources(item)
    if not set(checked) <= set(sources):
        return False
    if told.decision != "accepted":
        return True
    return set(checked) == set(sources) and look.state(item).status == "current" and all(
        look._same(sources[name]["revision"], revision, _paths(sources[name])) is True
        and look._same(revision, look.revision, _paths(sources[name])) is True for name, revision in checked.items())


def _verification(given: Mapping[str, Any]) -> VerificationRecord:
    try:
        record = parse_record(given)
    except RecordError as exc:
        # The message names fields and never repeats a value.
        raise LifecycleError(_CODES.get(exc.code, "invalid_request"), f"record: {exc}"[:300]) from None
    if not isinstance(record, VerificationRecord):
        raise LifecycleError("unsupported_record")
    return record


def require_details(findings: Sequence[Finding]) -> None:
    """For a server that does not keep them: refuse them, instead of dropping an expiry in silence."""
    if any(value is not None for f in findings for value in (f.subject, f.effective_at, f.valid_until)):
        raise LifecycleError("capability_unavailable", "subject, effective_at and valid_until need verified_findings")


def _iso(at: float) -> str:
    return datetime.fromtimestamp(at, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
