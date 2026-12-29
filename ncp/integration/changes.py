"""The change feed of a project (experimental, opt-in): reading it, what is behind an event, and the switch.

The records and the cursor are in :mod:`ncp.consistency.changes`. An event says
that a task needs another look and nothing else. What it is about is found out
here, on the same host, with the caller's own access to every id that is named.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, Literal

from ncp.config import NCPConfig
from ncp.consistency.access import PrincipalDirectory, Scope, authorize
from ncp.consistency.changes import DEFAULT_PAGE, Retention, active_feed, changes_page, require_limit
from ncp.consistency.clock import Clock
from ncp.consistency.contracts import _incomplete
from ncp.consistency.errors import AccessDenied, CursorRejected, FeedOff, NotFound, TransitionRefused
from ncp.consistency.risks import RiskPolicy
from ncp.consistency.state import dumps
from ncp.consistency.witness import Witness
from ncp.drift import compute_drift
from ncp.integration.recovery import _Work
from ncp.integration.visibility import ReadGuard, Visibility, VisibilityUnavailable

# Turns of a pipeline that drift is measured on, newest first.
_MAX_TURNS = 64
# Ids and decisions one explanation looks at. If there are more, it says that it is not complete.
MAX_LINKED = 200


# -- reading --------------------------------------------------------------


def poll(guard: ReadGuard, cursor: str | None = None, limit: int = DEFAULT_PAGE) -> dict[str, Any]:
    """The next page of changes to the caller's own tasks. Writes nothing.

    Sidecar, witness, access and unfinished impact walks are all looked at in
    the read that the page is from. While a walk is unfinished, the tasks it
    has yet to reach are not known, so the page asks for a check of all of them.
    """
    require_limit(limit)
    visibility, scope = guard.visibility, guard.scope
    with visibility.reading(scope) as connection:
        # Last, so that whoever lost access while the witness was asked gets nothing.
        authorize(visibility.directory, scope)
        return changes_page(connection, scope, visibility._binding["project"], cursor, limit,
                            complete=not _incomplete(connection, scope))


def answer(page: Callable[[], dict[str, Any]]) -> dict[str, Any]:
    """The page itself, or ``{"available": false, "error": code}``, which says nothing about what is protected."""
    try:
        return page()
    except (AccessDenied, CursorRejected, FeedOff, NotFound, VisibilityUnavailable) as exc:
        return {"available": False, "error": exc.code}


# -- what is behind an event ----------------------------------------------


def explain(guard: ReadGuard, event_id: str) -> dict[str, Any]:
    """The stored links from what changed to the caller's contracts, and to other work that rests on it.

    Every link is a row of the store or the sidecar, and both ends may be read
    by the caller; what may not is left out without a word. ``complete`` is
    False if the walk behind the event was cut short, or this search was.
    """
    visibility, scope = guard.visibility, guard.scope
    authorize(visibility.directory, scope)
    with visibility.reading(scope) as connection:
        if active_feed(connection) is None:
            raise FeedOff("changes are not recorded for this sidecar")
        event = connection.execute(
            "SELECT * FROM change_events WHERE principal_scope=? AND pipeline_id=? AND principal=? AND event_id=?",
            (*scope.key, scope.principal, event_id)).fetchone()
        if event is None:
            raise NotFound("event not found")
        contracts = {row[0] for row in connection.execute(
            "SELECT contract_id FROM contracts WHERE principal_scope=? AND pipeline_id=? AND principal=? AND task=?",
            (*scope.key, scope.principal, event["task"]))}
        reached, complete = _reached(connection, scope, event, contracts)
        complete = complete and len(reached) <= MAX_LINKED
        ids = reached[:MAX_LINKED]
        recorded = connection.execute(
            "SELECT source_id, dependent_kind, dependent_id, relation FROM dependencies WHERE principal_scope=?"
            " AND pipeline_id=? AND source_id IN (SELECT value FROM json_each(?))", (*scope.key, dumps(ids)),
        ).fetchall()

    store = guard.own_store
    readable = guard.resolve(ids)
    links = {
        (f"chunk:{row['source_id']}", f"{'contract' if row['dependent_kind'] == 'contract' else 'chunk'}:"
                                      f"{row['dependent_id']}", row["relation"])
        for row in recorded if row["source_id"] in readable and (
            row["dependent_id"] in contracts if row["dependent_kind"] == "contract" else row["dependent_id"] in readable)
    }
    edges = store.get_chunk_edges(ids, edge_types=["derived_from"], direction="out", limit=MAX_LINKED + 1) if ids else []
    complete = complete and len(edges) <= MAX_LINKED
    links |= {(f"chunk:{edge.dst_chunk_id}", f"chunk:{edge.src_chunk_id}", edge.edge_type) for edge in edges
              if edge.src_chunk_id in readable and edge.dst_chunk_id in readable}
    decisions = store.query_decisions(pipeline_id=scope.pipeline_id, k=MAX_LINKED + 1) if ids else []
    complete = complete and len(decisions) <= MAX_LINKED
    resting = {d.decision_id: set(d.chunk_ids) for d in decisions[:MAX_LINKED] if set(d.chunk_ids) & set(ids)}
    known = guard.resolve({i for chunk_ids in resting.values() for i in chunk_ids})
    for decision_id, chunk_ids in resting.items():
        if all(i in known for i in chunk_ids):
            links |= {(f"chunk:{i}", f"decision:{decision_id}", "considered") for i in chunk_ids & set(ids)}
    return {
        "event_id": event["event_id"], "task_id": event["task"], "kind": event["kind"], "complete": complete,
        "links": [{"from": a, "to": b, "relation": relation} for a, b, relation in sorted(links)],
    }


def _reached(
    connection: sqlite3.Connection, scope: Scope, event: sqlite3.Row, contracts: set[str],
) -> tuple[list[str], bool]:
    """The chunk ids behind an event, what changed first, and whether that is all of them."""
    origin, _, rest = event["change"].partition(":")
    subject = rest.rpartition(":")[0]
    if origin == "impact":
        row = connection.execute(
            "SELECT status, cursor_json FROM impacts WHERE principal_scope=? AND pipeline_id=? AND change_id=?",
            (*scope.key, subject)).fetchone()
        walk = json.loads(row["cursor_json"])
        return list(dict.fromkeys([*walk["lineage"], *sorted(walk["visited"])])), row["status"] == "complete"
    if origin == "item":
        row = connection.execute(
            "SELECT covered_json FROM quarantines WHERE principal_scope=? AND pipeline_id=? AND item_id=?",
            (*scope.key, subject)).fetchone()
        return json.loads(row["covered_json"]), True
    # The contract itself: what it assumes.
    return [row[0] for row in connection.execute(
        "SELECT DISTINCT source_id FROM assumptions WHERE principal_scope=? AND pipeline_id=? AND contract_id IN"
        " (SELECT value FROM json_each(?)) ORDER BY source_id", (*scope.key, dumps(sorted(contracts))))], True


# -- warnings -----------------------------------------------------------------


class MeasuredDrift:
    """Whether the turns done for a task keep drifting away from it, by ``compute_drift`` alone.

    Each reading is the one ``ncp_get_context`` would have made before that turn:
    the task and slot of the turn against the turns before it, as far as the
    owner of the task may read them. A score that an agent reported is not looked at.
    """

    def __init__(self, visibility: Visibility, *, threshold: float, readings: int, window_turns: int,
                 use_embeddings: bool = False, embedding_adapter: Any = None) -> None:
        self.visibility = visibility
        self.threshold = threshold
        self.readings = readings
        self.window = window_turns
        self.embeddings = {"use_embeddings": use_embeddings, "embedding_adapter": embedding_adapter}

    def __call__(self, owner: Scope, tasks: Sequence[str]) -> set[str]:
        turns = self.visibility.guard(owner).store().recent_turns(pipeline_id=owner.pipeline_id, limit=_MAX_TURNS)
        texts = [f"{turn.task} {turn.slot} {turn.result}" for turn in turns]
        high: set[str] = set()
        for task in tasks:
            # Only with a full window: a reading made of less says little, and one made of nothing says 0.
            at = [i for i, turn in enumerate(turns) if turn.task == task and i >= self.window][-self.readings:]
            if len(at) == self.readings and all(
                    compute_drift(texts[i - self.window:i], f"{task} {turns[i].slot}", window_turns=self.window,
                                  **self.embeddings).score >= self.threshold for i in at):
                high.add(task)
        return high


def risk_policy(
    config: NCPConfig, store: Any, sidecar: str | Path, *, directory: PrincipalDirectory, witness: Witness | None = None,
    clock: Clock | None = None,
) -> RiskPolicy:
    """What the maintenance worker of this project warns about."""
    settings = config.knowledge.changes
    drift = None
    if config.knowledge.enabled and config.drift_computed_enabled:
        drift = MeasuredDrift(
            Visibility(sidecar, store=store, project=config.project_root, directory=directory, clock=clock,
                       config=config, witness=witness),
            threshold=settings.drift_threshold, readings=settings.drift_readings,
            window_turns=config.drift_window_turns, use_embeddings=config.drift_use_embeddings)
    return RiskPolicy(settings.expiry_horizon_seconds, drift)


# -- the switch ---------------------------------------------------------------


def switch(
    config: NCPConfig, store: Any, to: Literal["on", "off", "remove"], *, pipeline_id: str, principal: str,
    directory: PrincipalDirectory | None = None, clock: Clock | None = None,
) -> dict[str, Any]:
    """Record changes for the sidecar of this project, stop that, or make the file ready for an older package.

    A reviewer's decision, for every pipeline of the sidecar. It can be turned on
    only while the sidecar is enrolled with a witness and in step with it:
    without one, nobody would notice an older copy, whose cursors look valid.
    """
    work = _Work(config, store, pipeline_id, principal, directory, clock)
    feed = work.guarded(work.scope)
    if to == "on":
        with work.looking() as (_, case):
            if case.enrolment is None:
                raise TransitionRefused("the sidecar has no witness yet; run `ncp knowledge witness --create` first")
            if case.pending is not None or not case.standing.ok:
                raise TransitionRefused("protected reads are paused; close that with `ncp knowledge reopen` first")
        settings = config.knowledge.changes
        feed.enable_changes(Retention(settings.max_events, settings.max_age_seconds))
        changed = True
    else:
        changed = feed.disable_changes() if to == "off" else feed.remove_changes()
    return {"recording": to == "on", "changed": changed, "schema_version": work.state.schema_version()}
