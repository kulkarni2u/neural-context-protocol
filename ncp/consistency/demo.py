"""A self-checking walk through all six features on synthetic data.

A Kafka topic goes from 250 to 500 partitions while a task that sized its
consumers for 250 is still running.
"""

from __future__ import annotations

import json
import tempfile
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

from ncp.consistency.access import Scope, StaticDirectory
from ncp.consistency.branches import BranchEntry
from ncp.consistency.contracts import Assumption, Comparison
from ncp.consistency.errors import ConsistencyError
from ncp.consistency.state import Sidecar
from ncp.consistency.wrapper import Consistency
from ncp.principals import CAP_VERIFY, Principal
from ncp.stores.sqlite import SQLiteStore
from ncp.types import SubconsciousChunk

PIPELINE = "orders"


def run_demo(state_path: str | Path) -> dict[str, Any]:
    """Run against a throwaway NCP store. The sidecar at ``state_path`` is kept.

    Each run has its own principal scope, so running it again adds to the file
    and does not disturb what is there.
    """
    with tempfile.TemporaryDirectory(prefix="ncp-consistency-demo-") as folder:
        return _Demo(SQLiteStore(Path(folder) / "ncp.db"), Sidecar(state_path)).run()


class _Demo:
    def __init__(self, store: SQLiteStore, state: Sidecar) -> None:
        self.store = store
        self.state = state
        self.team = f"demo-{uuid4().hex[:8]}"
        self.directory = StaticDirectory()
        for name in ("alice", "bob", "dana"):
            self._grant(name)
        self._grant("rita", CAP_VERIFY)
        self.checks: dict[str, bool] = {}

    def _grant(self, name: str, *capabilities: str) -> None:
        self.directory.grant(
            self.team, Principal(name, name, frozenset({PIPELINE}), frozenset(capabilities))
        )

    def _as(self, name: str) -> Consistency:
        return Consistency(self.state, store=self.store, directory=self.directory,
                           scope=Scope(self.team, PIPELINE, name))

    def _write(self, chunk_id: str, content: object, *, by: str = "ci", **fields: Any) -> str:
        chunk = SubconsciousChunk(
            chunk_id=chunk_id, layer="semantic", src="tool_result", written_by=by, pipeline_id=PIPELINE,
            content=content if isinstance(content, str) else json.dumps(content), base_trust=0.8, **fields,
        )
        self.store.write(chunk, allow_duplicate=True)
        return chunk_id

    def _refused(self, code: str, action: Any) -> bool:
        try:
            action()
        except ConsistencyError as exc:
            return exc.code == code
        return False

    def run(self) -> dict[str, Any]:
        alice, bob, dana, rita = (self._as(n) for n in ("alice", "bob", "dana", "rita"))
        hour = time.time() + 3600
        report: dict[str, Any] = {"scenario": "Kafka topic grows from 250 to 500 partitions during a task",
                                  "principal_scope": self.team, "pipeline": PIPELINE}

        # 03: two tasks state what they assume.
        self._write("topic_v1", {"partitions": 250})
        self._write("retention", {"days": 7})
        sizing = alice.register(
            "size-consumers", [Assumption("partitions", "topic_v1", Comparison.equals("partitions", 250))], hour)
        cleanup = bob.register(
            "plan-cleanup", [Assumption("retention", "retention", Comparison.minimum("days", 7))], hour)
        dana.subscribe(role="deployment_owner", expires_at=hour, source_id="topic_v1")
        self.checks["both_valid_before_change"] = (
            alice.validate(sizing.contract_id, 1).valid and bob.validate(cleanup.contract_id, 1).valid)

        # 01: the topic changes; the event arrives twice.
        before = alice.source("topic_v1").revision
        self._write("topic_v2", {"partitions": 500}, supersedes="topic_v1")
        self.store.supersede("topic_v1", "topic_v2")
        after = alice.source("topic_v1").revision
        assert before is not None and after is not None
        impact = rita.ingest("kafka-resize", "topic_v1", before, after)
        replay = rita.ingest("kafka-resize", "topic_v1", before, after)
        report["impact"] = impact.to_dict()
        stale = alice.validate(sizing.contract_id, 1)
        unaffected = bob.validate(cleanup.contract_id, 1)
        report["validation"] = {"affected": stale.to_dict(), "unaffected": unaffected.to_dict()}
        self.checks["one_contract_affected"] = impact.impacted_contracts == (sizing.contract_id,)
        self.checks["replay_changes_nothing"] = replay.replayed
        self.checks["affected_task_is_stale"] = stale.status.value == "STALE"
        self.checks["other_task_still_valid"] = unaffected.valid

        # 07: only the task owner and the deployment owner hear of it, once.
        delivery = rita.deliver_due()
        again = rita.deliver_due()
        whisper = self.store.peek_whispers(agent_id="alice", pipeline_id=PIPELINE)[0]
        first, second = alice.receive(whisper), alice.receive(whisper)
        decisions = rita.decision_log("kafka-resize")
        report["warnings"] = {
            "decisions": decisions, "sent": len(delivery.sent),
            "message": {"target": whisper.target, "type": whisper.whisper_type, "ref": whisper.ref,
                        "payload": json.loads(whisper.payload)},
        }
        self.checks["two_recipients"] = (
            {d["recipient"] for d in decisions if d["notify"]} == {"alice", "dana"} and len(delivery.sent) == 2)
        self.checks["warning_deduplicated"] = not again.sent and first and not second

        # Recovery: evidence for the new revision, then a new contract for the new size.
        failed = alice.revalidate(
            sizing.contract_id, stale.contract_revision or 0, [self._write("probe", "500 partitions seen",
                                                                          source_refs=[after])])
        alice.retire(sizing.contract_id, stale.contract_revision or 0, "resized for 500 partitions")
        resized = alice.register(
            "size-consumers", [Assumption("partitions", "topic_v2", Comparison.minimum("partitions", 250))], hour)
        self._write("topic_v3", {"partitions": 600}, supersedes="topic_v2")
        self.store.supersede("topic_v2", "topic_v3")
        found, _ = rita.poll()  # nobody announced this one
        drifted = alice.validate(resized.contract_id, 1)
        holds = len(alice.open_holds(resized.contract_id))
        latest = alice.source("topic_v2").revision
        assert latest is not None
        no_evidence = self._refused("evidence_rejected", lambda: alice.revalidate(
            resized.contract_id, drifted.contract_revision or 0, ["probe"]))
        self._write("probe2", "600 partitions seen, consumers fit", source_refs=[latest])
        recovered = alice.revalidate(resized.contract_id, drifted.contract_revision or 0, ["probe2"])
        report["recovery"] = {
            "old_contract": failed.to_dict(), "found_by_polling": len(found), "before": drifted.to_dict(),
            "after": alice.validate(resized.contract_id, recovered.contract_revision or 0).to_dict(),
        }
        self.checks["evidence_does_not_save_a_false_assumption"] = failed.status.value == "STALE"
        # Both earlier ids of the topic are watched, so both lead to the new version, with one hold.
        self.checks["unannounced_change_found_by_polling"] = (
            {i.current_revision for i in found} == {latest} and holds == 1)
        self.checks["old_evidence_refused"] = no_evidence
        self.checks["recovered_with_fresh_evidence"] = report["recovery"]["after"]["status"] == "VALID"

        # 04: hold an item back and release it.
        self._write("claim", "consumer lag never exceeds ten seconds", by="intern")
        for _ in range(5):
            bob.record_signal("claim", "contradiction")
        one_voice = bob.assess("claim")
        dana.record_signal("claim", "contradiction")
        two_voices = rita.assess("claim")
        held = rita.transition("claim", 0, "contradicted by two people", to="quarantined")
        hidden = not alice.search("consumer lag seconds") and not alice.read(["claim"])
        refused = self._refused("access_denied", lambda: bob.transition(
            "claim", held.revision, "looks fine", to="restored"))
        claim_revision = self._claim_revision()
        self._write("measure", "measured lag: 8 seconds at peak", source_refs=[claim_revision])
        released = rita.transition("claim", held.revision, "measured", "measure", to="restored")
        report["quarantine"] = {"one_identity": one_voice.to_dict(), "two_identities": two_voices.to_dict(),
                                "timeline": rita.item_history("claim")}
        self.checks["one_identity_cannot_escalate"] = one_voice.action == "contest"
        self.checks["held_item_left_out_of_reads"] = hidden
        self.checks["restricted_principal_cannot_release"] = refused
        self.checks["released_with_fresh_evidence"] = (
            released.state == "restored" and len(alice.read(["claim"])) == 1)

        # 08: two explanations, tested apart from main; one is promoted.
        self._write("lag_report", "lag grew after the resize")
        base = {"lag_report": alice.source("lag_report").revision or ""}
        database, skew = alice.fork(base, name="slow-database"), alice.fork(base, name="partition-skew")
        alice.put_entry(database.branch_id, 1, BranchEntry("cause", "Slow database writes cause the lag"))
        alice.reject_entry(database.branch_id, 2, "cause", "write latency unchanged", conditions=["500-partitions"])
        alice.put_entry(skew.branch_id, 1, BranchEntry(
            "cause", "Skewed keys overload a few partitions", evidence_ids=("measure",)))
        invisible = not any("Skewed" in g.chunk.content or "Slow database" in g.chunk.content
                            for g in alice.search("lag database skewed keys partitions", k=20))
        proposal = alice.propose_merge(skew.branch_id, base)
        own_approval = self._refused("access_denied", lambda: alice.approve(proposal.proposal_id, proposal.digest,
                                                                           "mine"))
        approval = rita.approve(proposal.proposal_id, proposal.digest, "evidence checked")
        merged, repeated = alice.apply(approval.approval_id, "demo-merge"), alice.apply(
            approval.approval_id, "demo-merge")
        visible = sum("Skewed" in g.chunk.content for g in alice.search("skewed keys partitions", k=20))
        report["branches"] = {"merge": merged.to_dict(), "repeated": repeated.to_dict(),
                              "rejected": alice.branch(database.branch_id).entries[0].rejected_reason}
        self.checks["hypotheses_invisible_to_main"] = invisible
        self.checks["own_proposal_not_approvable"] = own_approval
        self.checks["promoted_once"] = merged.status == "applied" and repeated.replayed and visible == 1

        # 12: a dry run changes nothing; one contract is left waiting for `maintain --dry-run` to show.
        waiting = bob.register("watch-topic", [Assumption("topic", "topic_v3")], hour)
        self._write("topic_v4", {"partitions": 700}, supersedes="topic_v3")
        self.store.supersede("topic_v3", "topic_v4")
        bob.validate(waiting.contract_id, 1)
        content = self.state.path.read_bytes()
        planned = rita.run_once()
        report["maintenance"] = planned.to_dict()
        self.checks["dry_run_changes_nothing"] = self.state.path.read_bytes() == content
        report["checks"] = self.checks
        report["ok"] = all(self.checks.values())
        return report

    def _claim_revision(self) -> str:
        revision = self._as("rita").source("claim").revision
        assert revision is not None
        return revision
