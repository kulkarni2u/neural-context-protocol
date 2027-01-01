"""What the ledger knows about findings and facts: where each applies, what proves it, and whether it still holds.

The text is not here. It is a chunk in the NCP store, under the same id. The
ledger keeps the significant words of a published statement, to find it, and
drops them when it is revoked.
"""

from __future__ import annotations

import json
import sqlite3
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any, Literal

from ncp.consistency.state import digest, dumps

State = Literal["live", "stale", "revoked", "replaced"]

SCHEMA = (
    # A finding belongs to the pipeline of its task, a fact to the repository. State: see above.
    """CREATE TABLE items (
        item_id TEXT PRIMARY KEY, kind TEXT NOT NULL, state TEXT NOT NULL, pipeline_id TEXT NOT NULL,
        finding_key TEXT, text_sha256 TEXT NOT NULL, terms_json TEXT NOT NULL, paths_json TEXT NOT NULL,
        symbols_json TEXT NOT NULL, evidence_json TEXT NOT NULL, derived_json TEXT NOT NULL, revision TEXT NOT NULL, mandatory INTEGER NOT NULL,
        created_by TEXT NOT NULL, created_at REAL NOT NULL, valid_until REAL, replaced_by TEXT)""",
    "CREATE INDEX items_of ON items (kind, pipeline_id, state)",
    """CREATE TABLE candidates (
        candidate_id TEXT PRIMARY KEY, item_id TEXT NOT NULL REFERENCES items (item_id), kind TEXT NOT NULL,
        state TEXT NOT NULL, created_at REAL NOT NULL, decided_at REAL, decided_by TEXT, result_id TEXT)""",
    "CREATE INDEX candidates_queued ON candidates (item_id) WHERE state = 'queued'",
    # paths_json is NULL if it is not known what differs.
    """CREATE TABLE changes (
        old_revision TEXT NOT NULL, new_revision TEXT NOT NULL, paths_json TEXT, kind TEXT NOT NULL,
        reported_by TEXT NOT NULL, reported_at REAL NOT NULL, PRIMARY KEY (old_revision, new_revision))""",
)

# For ``[lifecycle] verified_findings``. Tables of their own and no migration: the version of the file stays what it
# is, so a package that does not know them goes on using the ledger, and switching this off is all there is to a
# rollback. They are made when they are first needed, and kept.
FINDING_SCHEMA = (
    """CREATE TABLE IF NOT EXISTS task_runs (
        handle TEXT PRIMARY KEY REFERENCES tasks (handle) ON DELETE CASCADE, run_id TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS finding_details (
        item_id TEXT PRIMARY KEY REFERENCES items (item_id), run_id TEXT, effective_at REAL NOT NULL, subject TEXT,
        distinct_json TEXT NOT NULL)""",
    # Everybody who recorded it. The same words in the same task are one finding, whichever run they are from.
    """CREATE TABLE IF NOT EXISTS finding_runs (
        item_id TEXT NOT NULL REFERENCES items (item_id), run_id TEXT NOT NULL, PRIMARY KEY (item_id, run_id))""",
    # What a run said stays when its task is trimmed. Neither a finding nor its trust is changed by it. It counts for the
    # task it was said in: ``basis`` is a digest of that task, the finding and what was checked, so the UNIQUE below is
    # one decision for each task and run, also in a ledger that had this table before.
    """CREATE TABLE IF NOT EXISTS verifications (
        principal TEXT NOT NULL, record_id TEXT NOT NULL, digest TEXT NOT NULL, finding_id TEXT NOT NULL,
        run_id TEXT NOT NULL, task_id TEXT NOT NULL, revision TEXT NOT NULL, decision TEXT NOT NULL, reason TEXT NOT NULL,
        checked_json TEXT NOT NULL, basis TEXT NOT NULL, evidence_json TEXT NOT NULL, occurred_at TEXT NOT NULL,
        received_at REAL NOT NULL, PRIMARY KEY (principal, record_id), UNIQUE (principal, run_id, finding_id, basis))""",
)

# What reviewers said about facts, one row for each time. A table of its own and no migration, for the reasons above.
# ``settled`` is 0 until the store has been told that ``replaces`` is over: that comes after the decision is durable.
REVIEW_SCHEMA = (
    """CREATE TABLE IF NOT EXISTS review_events (
        event_id TEXT PRIMARY KEY, reviewer TEXT NOT NULL, request_id TEXT, digest TEXT, decision TEXT NOT NULL,
        item_id TEXT NOT NULL REFERENCES items (item_id), replaces TEXT, candidate_id TEXT, revision TEXT NOT NULL,
        answer_json TEXT NOT NULL, occurred_at REAL NOT NULL, settled INTEGER NOT NULL)""",
    "CREATE UNIQUE INDEX IF NOT EXISTS review_requests ON review_events (reviewer, request_id)"
    " WHERE request_id IS NOT NULL",
)


@dataclass(frozen=True, slots=True)
class Item:
    item_id: str
    kind: Literal["finding", "fact"]
    state: State
    pipeline_id: str
    finding_key: str | None
    text_sha256: str
    terms: frozenset[str]
    # Including those of the evidence: a test that changed proves nothing any more.
    paths: tuple[str, ...]
    symbols: tuple[str, ...]
    # evidence_id, kind, ref, revision, and checked_by for a fact.
    evidence: tuple[Mapping[str, str], ...]
    revision: str
    created_by: str
    mandatory: bool = False
    valid_until: float | None = None
    # Items a finding was made from, facts of the repository among them. The stores have no links across pipelines.
    derived_from: tuple[str, ...] = ()
    replaced_by: str | None = None

    def evidence_given(self) -> list[dict[str, str]]:
        """The evidence without what the ledger added to it."""
        return [{key: entry[key] for key in ("kind", "ref", "revision")} for entry in self.evidence]


@dataclass(frozen=True, slots=True)
class Candidate:
    candidate_id: str
    kind: Literal["finding", "revalidation"]
    item: Item
    created_at: float


def spread(start: Iterable[str], links: Iterable[tuple[str, Iterable[str]]]) -> set[str]:
    """Everything that was made, directly or not, from one of ``start``. ``links``: an item and what it was made from."""
    links, seen, found = [(item_id, set(sources)) for item_id, sources in links], set(start), set()
    while more := {item_id for item_id, sources in links if item_id not in seen and sources & seen}:
        seen |= more
        found |= more
    return found


def text_digest(text: str) -> str:
    return digest("lifecycle-text", " ".join(text.split()).casefold())


def evidence_id(repository_id: str, kind: str, ref: str, revision: str) -> str:
    return f"ev_{digest(repository_id, kind, ref, revision)[:16]}"


def add_item(connection: sqlite3.Connection, item: Item) -> None:
    """Add an item. Adding it again changes nothing, its state included."""
    connection.execute(
        "INSERT OR IGNORE INTO items VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL)",
        (item.item_id, item.kind, item.state, item.pipeline_id, item.finding_key, item.text_sha256,
         dumps(sorted(item.terms)), dumps(list(item.paths)), dumps(list(item.symbols)),
         dumps([dict(e) for e in item.evidence]), dumps(list(item.derived_from)), item.revision,
         int(item.mandatory), item.created_by, time.time(), item.valid_until))


def set_state(connection: sqlite3.Connection, item_ids: Iterable[str], state: State, *,
              replaced_by: str | None = None) -> None:
    for item_id in item_ids:
        connection.execute("UPDATE items SET state=?, replaced_by=COALESCE(?, replaced_by) WHERE item_id=?",
                           (state, replaced_by, item_id))
        if state == "revoked":
            connection.execute("UPDATE items SET terms_json='[]' WHERE item_id=?", (item_id,))


def _item(row: sqlite3.Row) -> Item:
    # Verifying a fact again at the same revision once made it replace itself. Nobody has withdrawn or replaced it, and
    # nobody can rely on it: it waits for a reviewer, and what it had settled does not return meanwhile.
    itself = row["kind"] == "fact" and row["state"] == "replaced" and row["replaced_by"] == row["item_id"]
    return Item(
        row["item_id"], row["kind"], "stale" if itself else row["state"], row["pipeline_id"], row["finding_key"], row["text_sha256"],
        frozenset(json.loads(row["terms_json"])), tuple(json.loads(row["paths_json"])),
        tuple(json.loads(row["symbols_json"])), tuple(json.loads(row["evidence_json"])), row["revision"],
        row["created_by"], bool(row["mandatory"]), row["valid_until"], tuple(json.loads(row["derived_json"])),
        None if itself else row["replaced_by"])


def facts(connection: sqlite3.Connection) -> list[Item]:
    """Every fact that was ever published, whatever became of it."""
    return [_item(row) for row in connection.execute("SELECT * FROM items WHERE kind='fact' ORDER BY item_id")]


def findings(connection: sqlite3.Connection, pipeline_id: str) -> list[Item]:
    return [_item(row) for row in connection.execute(
        "SELECT * FROM items WHERE kind='finding' AND pipeline_id=? ORDER BY item_id", (pipeline_id,))]


def everything(connection: sqlite3.Connection) -> list[tuple[Item, float]]:
    """Every item, with the time it was recorded."""
    return [(_item(row), row["created_at"]) for row in connection.execute("SELECT * FROM items ORDER BY item_id")]


def foreign_sources(connection: sqlite3.Connection, own: Iterable[Item]) -> list[Item]:
    """The findings of other tasks that ``own`` was made from, directly or not."""
    seen, found = {item.item_id for item in own}, []
    frontier = {source for item in own for source in item.derived_from} - seen
    while frontier:
        seen |= frontier
        sources = [about for item_id in sorted(frontier) for about in [item(connection, item_id)]
                   if about is not None and about.kind == "finding"]
        found += sources
        frontier = {source for about in sources for source in about.derived_from} - seen
    return as_decided(connection, found)[0]


def as_decided(connection: sqlite3.Connection, items: Sequence[Item],
               ) -> tuple[list[Item], dict[str, frozenset[str]]]:
    """``items`` with what a reviewer has done since to the facts that were published from them, and those facts.

    Whoever withdraws the fact withdraws the finding with it, and whoever replaces it by something else replaces
    the finding. The same statement, verified again, is still the same fact. A finding that was recorded again can
    have been published more than once: one withdrawal is enough, and it is only replaced if none is left.
    """
    published: dict[str, list[str]] = {}
    for row in connection.execute(
            "SELECT item_id, result_id FROM candidates"
            " WHERE kind='finding' AND state='published' AND result_id IS NOT NULL ORDER BY rowid"):
        published.setdefault(row[0], []).append(row[1])
    every = {fact.item_id: fact for fact in facts(connection)} if published else {}
    out: list[Item] = []
    became: dict[str, frozenset[str]] = {}
    for about in items:
        latest = [_latest(every[fact], every, about.text_sha256)
                  for fact in published.get(about.item_id, ()) if fact in every]
        if latest:
            became[about.item_id] = frozenset(fact.item_id for fact in latest)
            states = {fact.state for fact in latest}
            if about.state != "revoked" and ("revoked" in states or states == {"replaced"}):
                about = replace(about, state="revoked" if "revoked" in states else "replaced",
                                replaced_by=latest[-1].replaced_by)
        out.append(about)
    return out, became


def _latest(fact: Item, every: Mapping[str, Item], text_sha256: str) -> Item:
    """What became of a fact: the last version with the words of the finding, or else of its own statement."""
    found, seen = None, set[str]()
    version: Item | None = fact
    while version is not None and version.item_id not in seen:
        seen.add(version.item_id)
        found = version if version.text_sha256 == text_sha256 else found
        version = every.get(version.replaced_by or "") if version.state == "replaced" else None
    return found or _verified_again(fact, every)


def _verified_again(fact: Item, every: Mapping[str, Item]) -> Item:
    """The latest version of the same statement."""
    seen = {fact.item_id}
    while fact.state == "replaced" and (after := every.get(fact.replaced_by or "")) is not None and (
            after.text_sha256 == fact.text_sha256 and after.item_id not in seen):
        fact = after
        seen.add(fact.item_id)
    return fact


def facts_resting_on(connection: sqlite3.Connection, item_id: str) -> list[str]:
    """The facts that a reviewer published after looking at something made from ``item_id``, directly or not.

    Those in force, and those that wait to be verified again: whoever does that has to know.
    """
    every = [about for about, _ in everything(connection)]
    _, published = as_decided(connection, every)
    links = [(about.item_id, about.derived_from) for about in every if about.derived_from]
    links += [(fact, (finding,)) for finding, became in published.items() for fact in became]
    by_id = {about.item_id: about for about in every if about.kind == "fact"}
    for fact in by_id.values():  # the versions of one statement
        latest = _verified_again(fact, by_id).item_id
        if latest != fact.item_id:
            links += [(latest, (fact.item_id,)), (fact.item_id, (latest,))]
    start = {item_id, *(finding for finding, became in published.items() if item_id in became)}
    resting = spread(start, links)
    return [about.item_id for about in every
            if about.kind == "fact" and about.state in ("live", "stale") and about.item_id in resting - {item_id}]


def withdrawn_source(connection: sqlite3.Connection, about: Item, *, facts_too: bool) -> bool:
    """Whether something ``about`` was made from was withdrawn. Without ``facts_too``, only a finding itself counts."""
    every = [other for other, _ in everything(connection)]
    if facts_too:
        every, _ = as_decided(connection, every)
    by_id = {other.item_id: other for other in every}
    frontier, seen = set(about.derived_from), set()
    while frontier:
        seen |= frontier
        sources = [by_id[source] for source in frontier if source in by_id]
        if any(source.state == "revoked" and (facts_too or source.kind == "finding") for source in sources):
            return True
        frontier = {name for source in sources for name in source.derived_from} - seen
    return False


def findings_from(connection: sqlite3.Connection, item_ids: Iterable[str]) -> set[str]:
    """The live findings of any pipeline that were made from one of ``item_ids``, directly or not."""
    links = [(row[0], set(json.loads(row[1]))) for row in connection.execute(
        "SELECT item_id, derived_json FROM items WHERE kind='finding' AND state='live' AND derived_json != '[]'")]
    return spread(item_ids, links)


def item(connection: sqlite3.Connection, item_id: str) -> Item | None:
    row = connection.execute("SELECT * FROM items WHERE item_id=?", (item_id,)).fetchone()
    return None if row is None else _item(row)


def published_from(connection: sqlite3.Connection, pipeline_id: str) -> dict[str, str]:
    """``{finding: the fact a reviewer published after looking at it}``. The fact is not derived from it."""
    return {row[0]: row[1] for row in connection.execute(
        "SELECT c.item_id, c.result_id FROM candidates c JOIN items i USING (item_id)"
        " WHERE c.state='published' AND i.pipeline_id=? AND c.result_id IS NOT NULL", (pipeline_id,))}


def queue(connection: sqlite3.Connection, item_id: str, kind: str) -> str:
    """Wait for a reviewer. Queueing it again, while it waits, is the same entry."""
    row = connection.execute(
        "SELECT candidate_id FROM candidates WHERE item_id=? AND kind=? AND state='queued'", (item_id, kind)).fetchone()
    if row is not None:
        return str(row[0])
    count = connection.execute("SELECT COUNT(*) FROM candidates WHERE item_id=?", (item_id,)).fetchone()[0]
    candidate_id = f"cand_{digest(item_id, kind, count)[:20]}"
    connection.execute("INSERT INTO candidates VALUES (?,?,?,'queued',?,NULL,NULL,NULL)",
                       (candidate_id, item_id, kind, time.time()))
    return candidate_id


def candidates(connection: sqlite3.Connection, candidate_id: str | None = None) -> list[Candidate]:
    """Those that wait, oldest first."""
    rows = connection.execute(
        "SELECT * FROM candidates WHERE state='queued' AND (? IS NULL OR candidate_id=?) ORDER BY created_at, rowid",
        (candidate_id, candidate_id)).fetchall()
    found = []
    for row in rows:
        about = item(connection, row["item_id"])
        assert about is not None
        found.append(Candidate(row["candidate_id"], row["kind"], about, row["created_at"]))
    return found


def decide(connection: sqlite3.Connection, item_id: str, state: str, *, by: str, result_id: str | None = None,
           candidate_id: str | None = None) -> int:
    """Close what waits about this item. How many entries that were."""
    return connection.execute(
        "UPDATE candidates SET state=?, decided_at=?, decided_by=?, result_id=?"
        " WHERE state='queued' AND item_id=? AND (? IS NULL OR candidate_id=?)",
        (state, time.time(), by, result_id, item_id, candidate_id, candidate_id)).rowcount


def _has_reviews(connection: sqlite3.Connection) -> bool:
    return connection.execute("SELECT 1 FROM sqlite_master WHERE name='review_events'").fetchone() is not None


def add_review(connection: sqlite3.Connection, *, event_id: str, by: str, request_id: str | None, asked: str | None,
               candidate_id: str | None, answer: Mapping[str, Any]) -> None:
    """Remember one decision of a reviewer, with what was answered, in the transaction that makes it."""
    for statement in REVIEW_SCHEMA:
        connection.execute(statement)
    connection.execute(
        "INSERT INTO review_events VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (event_id, by, request_id, asked, answer["decision"], answer["item_id"], answer["supersedes"], candidate_id,
         answer["revision"], dumps(dict(answer)), time.time(), int(answer["supersedes"] is None)))


def reviewed(connection: sqlite3.Connection, by: str, request_id: str) -> tuple[str, dict[str, Any]] | None:
    """What a request asked for, as a digest, and what it was answered. None if it is new."""
    row = connection.execute("SELECT digest, answer_json FROM review_events WHERE reviewer=? AND request_id=?",
                             (by, request_id)).fetchone() if _has_reviews(connection) else None
    return None if row is None else (row["digest"], json.loads(row["answer_json"]))


def reviews(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    """Every decision, oldest first."""
    return [{"valid_until": json.loads(row["answer_json"]).get("valid_until"),
             **{key: row[key] for key in row.keys() if key != "answer_json"}} for row in connection.execute(
        "SELECT event_id, reviewer, request_id, decision, item_id, replaces, candidate_id, revision, occurred_at, settled,"
        " answer_json FROM review_events ORDER BY rowid")] if _has_reviews(connection) else []


def settle(connection: sqlite3.Connection, event_ids: Iterable[str]) -> None:
    connection.executemany("UPDATE review_events SET settled=1 WHERE event_id=?", [(i,) for i in event_ids])


def without_successor(connection: sqlite3.Connection) -> dict[str, str]:
    """``{fact: why}`` for facts that are over although nothing took their place. Nothing is changed."""
    rows = {row["item_id"]: row for row in connection.execute(
        "SELECT item_id, state, replaced_by FROM items WHERE kind='fact'")}
    found = {}
    for item_id, row in rows.items():
        if row["state"] == "replaced" and row["replaced_by"] == item_id:
            found[item_id] = "replaces_itself"
        elif row["state"] == "replaced" and row["replaced_by"] not in rows:
            found[item_id] = "no_successor"
    return found


def add_change(connection: sqlite3.Connection, old: str, new: str, paths: Sequence[str] | None, *, kind: str,
               by: str) -> None:
    """Remember what differs. Of two reports about the same step, everything either of them names differs."""
    row = connection.execute(
        "SELECT paths_json FROM changes WHERE old_revision=? AND new_revision=?", (old, new)).fetchone()
    if row is not None and row["paths_json"] is not None:
        paths = sorted({*json.loads(row["paths_json"]), *(paths or ())})
    connection.execute("INSERT OR REPLACE INTO changes VALUES (?,?,?,?,?,?)",
                       (old, new, None if paths is None else dumps(sorted(set(paths))), kind, by, time.time()))


def changes(connection: sqlite3.Connection) -> dict[tuple[str, str], frozenset[str] | None]:
    return {
        (row["old_revision"], row["new_revision"]):
            None if row["paths_json"] is None else frozenset(json.loads(row["paths_json"]))
        for row in connection.execute("SELECT * FROM changes")}


def item_counts(connection: sqlite3.Connection) -> dict[str, Any]:
    return {
        "items": {f"{row[0]}_{row[1]}": row[2] for row in connection.execute(
            "SELECT kind, state, COUNT(*) FROM items GROUP BY kind, state")},
        "waiting_for_review": connection.execute("SELECT COUNT(*) FROM candidates WHERE state='queued'").fetchone()[0],
        "changes": connection.execute("SELECT COUNT(*) FROM changes").fetchone()[0],
    }
