"""Feature 04: reversible quarantine."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from ncp.consistency import Assumption, ContractStatus, Sidecar
from ncp.consistency.errors import (
    AccessDenied, EvidenceRejected, EvidenceUnavailable, InvalidInput, NotFound, RevisionConflict,
    StateError, TransitionRefused,
)
from ncp.consistency.witness import RECOVERY, sidecar_scope
from ncp.context_policy import AccessFilter

TEAM = "team"
WEEK = 7 * 86400.0
TEXT = "gateway retry budget is nine"
STATES = ("observed", "contested", "quarantined", "restored", "retired")


def _item(world: Any, item_id: str = "h", content: str = TEXT, **fields: Any) -> str:
    return world.write(item_id, content, **{"written_by": "author", **fields})


def _move(world: Any, item_id: str, to: str, actor: str = "rita", evidence: str | None = None) -> Any:
    api = world.as_(actor)
    revision = api.item_status(item_id).revision
    return api.transition(item_id, revision, f"move to {to}", evidence, to=to)


def _sync_clock(world: Any) -> None:
    """Bring the manual clock level with the wall clock that stamps chunks."""
    time.sleep(0.05)
    world.clock.advance(time.time() - world.clock.now())
    time.sleep(0.05)


def _read(world: Any, *ids: str) -> list[str]:
    return [g.chunk.chunk_id for g in world.as_("alice").read(list(ids))]


def _search(world: Any, text: str = TEXT, k: int = 20) -> list[str]:
    return [g.chunk.chunk_id for g in world.as_("alice").search(text, k=k)]


def _stored(world: Any, item_id: str) -> dict[str, Any]:
    record = world.store.get_chunk_records_by_ids([item_id])[item_id]
    return record["chunk"].model_dump(exclude={"age_seconds", "relevance", "retrieval_count",
                                               "last_retrieved_at"})


# -- recommendations ------------------------------------------------------


def test_one_identity_never_gets_past_contest(world: Any) -> None:
    _item(world)
    api = world.as_("alice")
    for number in range(6):
        world.write(f"e{number}", f"supposed evidence {number}")
    for kind in ("contradiction", "rejected_derivation", "trust_jump"):
        for number in range(6):
            api.record_signal("h", kind, evidence_id=f"e{number}")
    for number in range(5):
        world.write(f"rival{number}", f"contrary claim {number}", written_by="alice")
        world.edge(f"rival{number}", "h", "contradicts")
    advice = api.assess("h")
    assert advice.signals_received == 3 + 5  # repeats of a recorded kind are one signal
    assert (advice.action, advice.distinct_origins, advice.applied) == ("contest", 1, False)

    world.as_("bob").record_signal("h", "contradiction")
    advice = api.assess("h")
    assert (advice.action, advice.applied) == ("review_for_quarantine", False)


def test_assessing_changes_nothing(world: Any) -> None:
    _item(world)
    world.as_("alice").record_signal("h", "contradiction")
    world.as_("bob").record_signal("h", "rejected_derivation")
    before = (world.rows("quarantines"), world.rows("audit"), world.rows("signals"), _stored(world, "h"))
    for _ in range(3):
        assert world.as_("rita").assess("h").action == "review_for_quarantine"
    after = (world.rows("quarantines"), world.rows("audit"), world.rows("signals"), _stored(world, "h"))
    assert after == before
    status = world.as_("rita").item_status("h")
    assert (status.state, status.revision) == ("observed", 0)
    assert _read(world, "h") == ["h"]
    assert _move(world, "h", "quarantined").state == "quarantined"


# -- authority ------------------------------------------------------------


@pytest.mark.parametrize("to", ["quarantined", "retired"])
def test_non_reviewer_cannot_hold(world: Any, to: str) -> None:
    _item(world)
    with pytest.raises(AccessDenied):
        _move(world, "h", to, actor="alice")
    assert world.as_("rita").item_status("h").state == "observed"


@pytest.mark.parametrize("to", ["restored", "retired"])
@pytest.mark.parametrize("actor", ["alice", "demoted", "revoked"])
def test_release_and_retire_need_a_current_reviewer(world: Any, to: str, actor: str) -> None:
    _item(world)
    _move(world, "h", "quarantined")
    proof = world.evidence("proof", world.revision("h"))
    name = actor
    if actor != "alice":
        name = "rita"
        if actor == "demoted":
            world.grant("rita")
        else:
            world.directory.revoke(TEAM, "rita")
    with pytest.raises(AccessDenied):
        world.as_(name).transition("h", 1, "let it go", proof, to=to)
    assert world.as_("alice").item_status("h").state == "quarantined"


# -- release evidence -----------------------------------------------------


def _quarantined_with(world: Any, make: Callable[[Any, str], str | None]) -> str | None:
    """Quarantine ``h`` and return the evidence made after the quarantine."""
    _item(world)
    token = world.revision("h")
    _sync_clock(world)
    _move(world, "h", "quarantined")
    _sync_clock(world)
    return make(world, token)


def _none(world: Any, token: str) -> None:
    return None


def _wrong_revision(world: Any, token: str) -> str:
    return world.evidence("proof", f"h@{'0' * 16}")


def _no_citation(world: Any, token: str) -> str:
    return world.evidence("proof")


def _by_author(world: Any, token: str) -> str:
    return world.evidence("proof", token, written_by="author")


def _inferred(world: Any, token: str) -> str:
    return world.evidence("proof", token, src="agent_inferred")


def _held_evidence(world: Any, token: str) -> str:
    proof = world.evidence("proof", token)
    _move(world, proof, "quarantined")
    return proof


def _filtered_out(world: Any, token: str) -> str:
    world.grant("rita", reviewer=True, access_filter=AccessFilter(min_trust=0.5))
    return world.evidence("proof", token, base_trust=0.2)


def _elsewhere(world: Any, token: str) -> str:
    return world.evidence("proof", token, pipeline_id="other")


def _missing(world: Any, token: str) -> str:
    return "no-such-chunk"


@pytest.mark.parametrize(
    ("make", "error"),
    [
        (_none, EvidenceRejected),
        (_wrong_revision, EvidenceRejected),
        (_no_citation, EvidenceRejected),
        (_by_author, EvidenceRejected),
        (_inferred, EvidenceRejected),
        (_held_evidence, EvidenceUnavailable),
        (_filtered_out, EvidenceUnavailable),
        (_elsewhere, EvidenceUnavailable),
        (_missing, EvidenceUnavailable),
    ],
)
def test_release_refuses_bad_evidence(
    world: Any, make: Callable[[Any, str], str | None], error: type[Exception]
) -> None:
    proof = _quarantined_with(world, make)
    with pytest.raises(error):
        world.as_("rita").transition("h", 1, "release", proof, to="restored")
    status = world.as_("rita").item_status("h")
    assert (status.state, status.revision) == ("quarantined", 1)
    assert _read(world, "h") == []


def test_release_refuses_evidence_for_an_earlier_content(world: Any) -> None:
    _item(world)
    stale_token = world.revision("h")
    world.write("h", "rewritten claim", written_by="author")
    _sync_clock(world)
    _move(world, "h", "quarantined")
    _sync_clock(world)
    proof = world.evidence("proof", stale_token)
    with pytest.raises(EvidenceRejected):
        world.as_("rita").transition("h", 1, "release", proof, to="restored")


def test_release_refuses_evidence_older_than_the_quarantine(world: Any) -> None:
    _item(world)
    old_proof = world.evidence("proof", world.revision("h"))
    _sync_clock(world)
    _move(world, "h", "quarantined")
    with pytest.raises(EvidenceRejected):
        world.as_("rita").transition("h", 1, "release", old_proof, to="restored")
    assert world.as_("rita").item_status("h").state == "quarantined"


@pytest.mark.parametrize("src", ["tool_result", "user_verified"])
def test_release_accepts_fresh_evidence_from_someone_else(world: Any, src: str) -> None:
    proof = _quarantined_with(world, lambda w, token: w.evidence("proof", token, src=src))
    released = world.as_("rita").transition("h", 1, "checked", proof, to="restored")
    assert (released.state, released.revision) == ("restored", 2)
    assert _read(world, "h") == ["h"]
    assert "h" in _search(world)


# -- concurrency ----------------------------------------------------------


def test_release_of_an_older_hold_conflicts(world: Any) -> None:
    world.grant("sam", reviewer=True)
    proof = _quarantined_with(world, lambda w, token: w.evidence("proof", token))
    seen = world.as_("rita").item_status("h").revision
    world.as_("sam").transition("h", seen, "released", proof, to="restored")
    newer = _move(world, "h", "quarantined", actor="sam")
    with pytest.raises(RevisionConflict):
        world.as_("rita").transition("h", seen, "release what I saw", proof, to="restored")
    status = world.as_("rita").item_status("h")
    assert (status.state, status.revision) == ("quarantined", newer.revision)


@pytest.mark.parametrize("round_number", range(3))
def test_concurrent_transitions_on_one_revision_have_one_winner(world: Any, round_number: int) -> None:
    _item(world)
    workers = 8
    targets = [("quarantined", "retired", "contested")[i % 3] for i in range(workers)]
    barrier = threading.Barrier(workers)

    def run(to: str) -> str | None:
        api = world.as_("rita")
        barrier.wait()
        try:
            api.transition("h", 0, f"to {to}", to=to)
        except RevisionConflict:
            return None
        return to

    with ThreadPoolExecutor(workers) as pool:
        results = [f.result(timeout=60) for f in [pool.submit(run, to) for to in targets]]
    winners = [r for r in results if r is not None]
    assert len(winners) == 1
    status = world.as_("rita").item_status("h")
    assert (status.state, status.revision) == (winners[0], 1)
    assert len(world.rows("audit", "action='state_changed'")) == 1


# -- exclusion ------------------------------------------------------------


def test_held_item_is_left_out_but_the_store_keeps_it(world: Any) -> None:
    _item(world, verified=True)
    assert _read(world, "h") == ["h"]
    assert "h" in _search(world)
    before = _stored(world, "h")
    _move(world, "h", "quarantined")
    assert _read(world, "h") == []
    assert "h" not in _search(world)
    assert _stored(world, "h") == before
    assert "h" in [c.chunk_id for c in world.store.query(TEXT, k=20, pipeline_id="pipe")]
    _move(world, "h", "retired")
    assert _read(world, "h") == []
    assert _stored(world, "h") == before


def test_held_items_do_not_crowd_out_other_results(world: Any) -> None:
    for number in range(4):
        _item(world, f"bad{number}", f"{TEXT} variant {number}")
        _move(world, f"bad{number}", "quarantined")
    _item(world, "good", f"{TEXT} confirmed")
    assert _search(world, k=1) == ["good"]


def test_reading_through_a_superseded_id_is_excluded(world: Any) -> None:
    _item(world, "old")
    world.replace("old", "h", "newer retry budget", written_by="author")
    assert _read(world, "old") == ["h"]
    _move(world, "h", "quarantined")
    assert _read(world, "old") == []
    assert _read(world, "h") == []


@pytest.mark.parametrize("held_first", [True, False])
def test_reading_through_a_merged_alias_is_excluded(world: Any, held_first: bool) -> None:
    for chunk_id in ("twin-a", "twin-b"):
        _item(world, chunk_id, TEXT, conditions=["topic:retry"])
    if held_first:
        _move(world, "twin-a", "quarantined")
        _move(world, "twin-b", "quarantined")
    report = world.store.consolidate(pipeline_id="pipe")
    [merge] = report.merge_log
    keeper, [loser] = merge["kept"], merge["merged"]
    if not held_first:
        _move(world, keeper, "quarantined")
    assert _read(world, loser) == []
    assert _read(world, keeper) == []
    assert keeper not in _search(world)


def test_item_held_before_a_merge_stays_held_after_it(world: Any) -> None:
    """Only the merged-away id is quarantined; the survivor carries its material."""
    for chunk_id in ("twin-a", "twin-b"):
        _item(world, chunk_id, TEXT, conditions=["topic:retry"])
    probe = world.store.consolidate(pipeline_id="pipe", dry_run=True).merge_log
    loser = probe[0]["merged"][0]
    _move(world, loser, "quarantined")
    [merge] = world.store.consolidate(pipeline_id="pipe").merge_log
    assert merge["merged"] == [loser]
    assert _read(world, loser) == []
    assert _read(world, merge["kept"]) == []


@pytest.mark.parametrize("held", ["original", "copy"])
def test_filtered_copy_and_original_are_excluded_together(world: Any, held: str) -> None:
    _item(world, "raw")
    _item(world, "copy", f"{TEXT} redacted", raw_ref="raw")
    _move(world, "raw" if held == "original" else "copy", "quarantined")
    assert _read(world, "raw", "copy") == []
    assert not {"raw", "copy"} & set(_search(world))


@pytest.mark.parametrize("through", ["direct", "filtered_copy"])
def test_held_material_cannot_back_contracts(world: Any, through: str) -> None:
    _item(world)
    _item(world, "copy", "redacted copy", raw_ref="h")
    source = "h" if through == "direct" else "copy"
    api = world.as_("alice")
    expiry = world.clock.now() + WEEK
    contract = api.register("task", [Assumption("budget", source)], expiry)
    assert api.validate(contract.contract_id, contract.revision).status is ContractStatus.VALID
    _move(world, "h", "quarantined")
    result = api.validate(contract.contract_id, contract.revision)
    assert result.status is ContractStatus.UNKNOWN
    assert [r.code for r in result.reasons] == ["evidence_held"]
    with pytest.raises(EvidenceUnavailable):
        api.register("task", [Assumption("budget", source)], expiry)


@pytest.mark.parametrize("through", ["direct", "filtered_copy"])
def test_held_material_cannot_serve_as_evidence(world: Any, through: str) -> None:
    world.write("s", "a source")
    api = world.as_("alice")
    contract = api.register("task", [Assumption("k", "s")], world.clock.now() + WEEK)
    old = world.revision("s")
    world.write("s", "changed")
    api.ingest("c1", "s", old, world.revision("s"))
    proof = world.evidence("proof", world.revision("s"))
    cited = proof
    if through == "filtered_copy":
        cited = world.evidence("proof-copy", world.revision("s"), raw_ref=proof)
    _move(world, proof, "quarantined")
    held_revision = api.contracts.get(contract.contract_id, api.scope).revision
    with pytest.raises(EvidenceUnavailable):
        api.revalidate(contract.contract_id, held_revision, [cited])
    _item(world)
    with pytest.raises(EvidenceUnavailable):
        world.as_("rita").transition("h", 0, "cites held evidence", cited, to="quarantined")
    assert len(world.rows("holds", "status='open'")) == 1


# -- memos ----------------------------------------------------------------


def _memo(world: Any, chunk_ids: Any, signature: str = "sig") -> None:
    assert world.store.record_memo(signature, "task", chunk_ids, "the answer")
    assert world.store.update_memo_outcome(signature, 1.0, verified=True)


def _lookup(world: Any, signature: str = "sig") -> Any:
    return world.as_("alice").lookup_memo(signature)


def test_memo_with_current_unheld_sources_is_returned(world: Any) -> None:
    _item(world, "a")
    _item(world, "b", "second source")
    _memo(world, ["a", "b"])
    memo = _lookup(world)
    assert memo is not None and memo["result_summary"] == "the answer"


@pytest.mark.parametrize("ask", [
    lambda alice: alice.read(["a"]), lambda alice: alice.read(["none"]), lambda alice: alice.search("alpha"),
    lambda alice: alice.lookup_memo("sig"), lambda alice: alice.lookup_memo("none"),
], ids=["read", "read_nothing", "search", "memo", "memo_miss"])
def test_filtered_reads_are_refused_while_a_recovery_is_pending(world: Any, tmp_path: Path, ask: Any) -> None:
    """The hold came after the backup, so the restored sidecar does not know it."""
    world.write("a", "alpha")
    _memo(world, ["a"])
    backup = world.state.backup(tmp_path / "backup.db")
    world.as_("rita").transition("a", 0, "measured wrong", to="quarantined")
    assert not ask(world.as_("alice"))
    world.state = Sidecar.restore(backup, tmp_path / "restored.db", clock=world.clock)
    with pytest.raises(StateError, match="not been reviewed"):
        ask(world.as_("alice"))
    with world.state.transaction() as connection:
        world.state.audit(connection, sidecar_scope("rita"), "recovery_closed", *RECOVERY, to_state="closed")
    ask(world.as_("alice"))


def test_a_hold_can_be_placed_but_not_released_while_a_recovery_is_pending(world: Any, tmp_path: Path) -> None:
    world.write("a", "alpha")
    world.write("b", "beta")
    world.as_("rita").transition("a", 0, "measured wrong", to="quarantined")
    world.write("proof", "measured again", written_by="rita", source_refs=[world.revision("a")])
    world.state = Sidecar.restore(world.state.backup(tmp_path / "backup.db"), tmp_path / "restored.db",
                                  clock=world.clock)
    rita = world.as_("rita")
    with pytest.raises(StateError, match="not been reviewed"):
        rita.transition("a", 1, "measured again", "proof", to="restored")
    assert rita.item_status("a").held
    rita.transition("b", 0, "also wrong", to="quarantined")
    world.clock.advance(time.time() - world.clock.now())  # the store stamps evidence with the real time
    with world.state.transaction() as connection:
        world.state.audit(connection, sidecar_scope("rita"), "recovery_closed", *RECOVERY, to_state="closed")
    with pytest.raises(EvidenceRejected, match="older"):
        rita.transition("a", 1, "measured again", "proof", to="restored")
    world.write("newer", "measured after the review", written_by="rita", source_refs=[world.revision("a")])
    assert not rita.transition("a", 1, "measured again", "newer", to="restored").held


def test_a_release_rests_on_nothing_from_before_a_review(world: Any, monkeypatch: Any) -> None:
    world.write("a", "alpha")
    rita = world.as_("rita")
    rita.transition("a", 0, "measured wrong", to="quarantined")
    world.clock.advance(1)
    world.write("proof", "measured again", written_by="rita", source_refs=[world.revision("a")])
    real, asked = rita.contracts.evidence, []

    def recover(*actions: str) -> None:
        with world.state.transaction() as connection:
            for action in actions:
                world.state.audit(connection, sidecar_scope("rita"), action, *RECOVERY)

    def evidence(*args: Any, **kwargs: Any) -> Any:
        asked.append(1)
        cited = real(*args, **kwargs)
        recover("recovery_pending", "recovery_closed")  # restored and reviewed while it was being read
        return cited

    monkeypatch.setattr(rita.contracts, "evidence", evidence)
    with pytest.raises(RevisionConflict, match="restored and reviewed"):
        rita.transition("a", 1, "measured again", "proof", to="restored")
    recover("recovery_pending")
    with pytest.raises(StateError, match="not been reviewed"):
        rita.transition("a", 1, "measured again", "proof", to="restored")
    assert asked == [1], "nothing is read while a recovery is pending"
    assert rita.item_status("a").held


def _memo_held(world: Any) -> None:
    _move(world, "b", "quarantined")


def _memo_retired(world: Any) -> None:
    _move(world, "b", "retired")


def _memo_superseded(world: Any) -> None:
    world.replace("b", "b2", "newer source", written_by="author")


def _memo_hidden(world: Any) -> None:
    world.grant("alice", access_filter=AccessFilter(min_trust=0.5))
    world.write("b", "second source", base_trust=0.2, written_by="author")


def _memo_missing(world: Any) -> None:
    world.store.tombstone("b")


def _memo_expired(world: Any) -> None:
    world.write("b", "second source", expiry=time.time() - 1, written_by="author")


@pytest.mark.parametrize(
    "spoil",
    [_memo_held, _memo_retired, _memo_superseded, _memo_hidden, _memo_missing, _memo_expired],
)
def test_memo_is_withheld_when_a_source_is_not_usable(
    world: Any, spoil: Callable[[Any], None]
) -> None:
    _item(world, "a")
    _item(world, "b", "second source")
    _memo(world, ["a", "b"])
    assert _lookup(world) is not None
    spoil(world)
    assert _lookup(world) is None


def test_memo_over_another_pipelines_source_is_withheld(world: Any) -> None:
    _item(world, "a")
    _item(world, "elsewhere", "second source", pipeline_id="other")
    _memo(world, ["a", "elsewhere"])
    assert _lookup(world) is None


@pytest.mark.parametrize(
    "raw",
    ["[]", "", "not json", "{\"a\": 1}", "[1]", "[\"\"]", "\"a\"", "null", json.dumps(["a", None])],
)
def test_opaque_memo_is_withheld(world: Any, tmp_path: Path, raw: str) -> None:
    _item(world, "a")
    _memo(world, ["a"])
    assert _lookup(world) is not None
    with sqlite3.connect(tmp_path / "ncp.db") as connection:
        connection.execute("UPDATE memo_entries SET chunk_ids=?", (raw,))
    assert _lookup(world) is None


# -- states ---------------------------------------------------------------


def _reach(world: Any, state: str) -> None:
    if state == "restored":
        _sync_clock(world)
        _move(world, "h", "quarantined")
        _sync_clock(world)
        _move(world, "h", "restored", evidence=world.evidence("release-proof", world.revision("h")))
    elif state != "observed":
        _move(world, "h", state)


DEFINED = {
    ("observed", "contested"), ("restored", "contested"), ("contested", "observed"),
    ("observed", "quarantined"), ("contested", "quarantined"), ("restored", "quarantined"),
    ("quarantined", "restored"), ("observed", "retired"), ("contested", "retired"),
    ("restored", "retired"), ("quarantined", "retired"),
}


@pytest.mark.parametrize(
    ("start", "to"), [(a, b) for a in STATES for b in STATES if (a, b) not in DEFINED]
)
def test_undefined_transitions_are_refused(world: Any, start: str, to: str) -> None:
    """Includes every move out of ``retired``."""
    _item(world)
    _reach(world, start)
    before = world.as_("rita").item_status("h")
    assert before.state == start
    proof = world.evidence("late-proof", world.revision("h"))
    with pytest.raises(TransitionRefused):
        world.as_("rita").transition("h", before.revision, "try", proof, to=to)
    assert world.as_("rita").item_status("h") == before


def test_contested_items_are_returned_with_a_note(world: Any) -> None:
    _item(world)
    _move(world, "h", "contested", actor="alice")
    [read] = world.as_("alice").read(["h"])
    assert read.notes == ("contested",)
    [found] = [g for g in world.as_("alice").search(TEXT, k=20) if g.chunk.chunk_id == "h"]
    assert found.notes == ("contested",)
    with pytest.raises(AccessDenied):
        _move(world, "h", "observed", actor="alice")
    _move(world, "h", "observed")
    assert world.as_("alice").read(["h"])[0].notes == ()


def test_items_derived_from_a_held_one_are_marked(world: Any) -> None:
    _item(world)
    _item(world, "child", "conclusion drawn from the budget")
    world.edge("child", "h")
    assert world.as_("alice").read(["child"])[0].notes == ()
    _sync_clock(world)
    _move(world, "h", "quarantined")
    assert world.as_("alice").read(["child"])[0].notes == ("derived_from_held",)
    _sync_clock(world)
    _move(world, "h", "restored", evidence=world.evidence("proof", world.revision("h")))
    assert world.as_("alice").read(["child"])[0].notes == ()


# -- history and isolation --------------------------------------------------


def test_history_gives_the_whole_timeline(world: Any) -> None:
    _item(world)
    _sync_clock(world)
    world.as_("rita").transition("h", 0, "two reports", to="quarantined")
    _sync_clock(world)
    proof = world.evidence("proof", world.revision("h"))
    world.as_("rita").transition("h", 1, "test passed", proof, to="restored")
    changes = [e for e in world.as_("alice").item_history("h") if e["action"] == "state_changed"]
    assert [(e["from"], e["to"], e["actor"], e["reason"], e["evidence_id"]) for e in changes] == [
        ("observed", "quarantined", "rita", "two reports", None),
        ("quarantined", "restored", "rita", "test passed", "proof"),
    ]
    assert changes[0]["at"] <= changes[1]["at"]


@pytest.mark.parametrize("where", ["other_pipeline", "filtered", "missing"])
def test_unreadable_items_are_not_found(world: Any, where: str) -> None:
    if where == "other_pipeline":
        _item(world, pipeline_id="other")
    elif where == "filtered":
        _item(world, base_trust=0.2)
        for name, reviewer in (("alice", False), ("rita", True)):
            world.grant(name, reviewer=reviewer, access_filter=AccessFilter(min_trust=0.5))
    with pytest.raises(NotFound):
        world.as_("alice").item_history("h")
    with pytest.raises(NotFound):
        world.as_("alice").assess("h")
    with pytest.raises(NotFound):
        world.as_("alice").record_signal("h", "contradiction")
    with pytest.raises(NotFound):
        world.as_("rita").transition("h", 0, "hold it", to="quarantined")
    assert world.rows("quarantines") == []
    assert world.rows("signals") == []


def test_state_of_a_hidden_item_looks_missing(world: Any) -> None:
    world.write("item", "a claim")
    world.as_("rita").transition("item", 0, "bad", to="quarantined")
    world.grant("bob", access_filter=AccessFilter(min_trust=0.99))
    for call in (
        lambda: world.as_("bob").item_status("item"),
        lambda: world.as_("bob").transition("item", 0, "probe", to="contested"),
        lambda: world.as_("bob").item_status("never-existed"),
    ):
        with pytest.raises(NotFound):
            call()


def test_a_flood_of_signals_cannot_hide_other_objectors(world: Any) -> None:
    _item(world)
    flooder = world.as_("alice")
    for number in range(20):
        world.write(f"e{number}", f"supposed evidence {number}")
        flooder.record_signal("h", "contradiction", evidence_id=f"e{number}")
    world.write("one-more", "supposed evidence")
    with pytest.raises(InvalidInput):
        flooder.record_signal("h", "contradiction", evidence_id="one-more")
    world.as_("bob").record_signal("h", "contradiction")
    advice = world.as_("rita").assess("h")
    assert (advice.action, advice.distinct_origins) == ("review_for_quarantine", 2)


def test_a_signal_cannot_cite_evidence_its_author_cannot_read(world: Any) -> None:
    _item(world)
    world.write("restricted", "secret", base_trust=0.3)
    world.grant("alice", access_filter=AccessFilter(min_trust=0.5))
    for evidence in ("restricted", "made-up"):
        with pytest.raises(EvidenceUnavailable):
            world.as_("alice").record_signal("h", "contradiction", evidence_id=evidence)


def test_history_and_signals_name_evidence_only_to_those_who_can_read_it(world: Any) -> None:
    _item(world)
    world.write("restricted", "secret", base_trust=0.3)
    world.as_("rita").record_signal("h", "contradiction", evidence_id="restricted")
    world.grant("alice", access_filter=AccessFilter(min_trust=0.5))
    assert "restricted" not in repr(world.as_("alice").item_history("h"))
    assert world.as_("alice").item_history("h")[0]["had_evidence"] is True
    alice = world.as_("alice")
    assert [s.evidence_id for s in alice.quarantine.signals("h", alice.scope)] == [""]
    assert world.as_("rita").item_history("h")[0]["evidence_id"] == "restricted"
