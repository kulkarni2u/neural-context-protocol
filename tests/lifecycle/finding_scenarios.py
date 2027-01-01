"""What the fixtures of ``finding.v1`` and ``verification.v1`` say, asked of the real service.

``python tests/lifecycle/finding_scenarios.py`` writes them, with the schemas and
the manifest. The tests run the same steps and compare.
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

from lifecycle_helpers import REV_1, REV_2, Repository, before, start  # noqa: E402

FIXTURES = Path(__file__).parents[1] / "fixtures" / "intelligence_v1"
SHARING = ('verified_findings = true\n[intelligence]\nenabled = true\nworkspace_id = "w1"\nproject_id = "demo"\n')
# May only work on one pipeline, which is not that of any finding.
LIMITED = {"limited": 'pipelines = ["payments:PAY-900"]'}
SUBJECT, TOPICS, CAPACITY = "events.partitions", "config/topics.toml", "docs/capacity.md"
CLAIM_250, CLAIM_500 = "The events topic has 250 partitions.", "The events topic has 500 partitions."
_ID = re.compile(r"\b(tsk|rcp|cand|fact|find|review|src)_[0-9a-f]{8,}\b")
_NOW = re.compile(r'("occurred_at": ")[^"]*(")')
VERIFIED_AT = "2026-12-30T10:00:05Z"


def claim(text: str = CLAIM_250, *, path: str = TOPICS, effective_at: str = "2026-06-01T00:00:00Z",
          **more: Any) -> dict[str, Any]:
    return {"key": "partitions", "text": text, "paths": [path], "subject": SUBJECT, "effective_at": effective_at,
            "evidence": [{"kind": "file", "ref": path, "revision": REV_1}], **more}


class Story:
    """Steps that are sent, or done by a reviewer, and what came back."""

    def __init__(self, repository: Repository) -> None:
        self.repository = repository
        self.steps: list[dict[str, Any]] = []
        self.handles: dict[tuple[str, str], str] = {}

    # -- what happens without a word in the fixture ------------------------

    def found(self, task_id: str, run_id: str, *findings: dict[str, Any], principal: str = "harness-a") -> str:
        handle = self.repository.ok("on_task_start", start(task_id, run_id=run_id), principal=principal)["task_handle"]
        saved = self.repository.ok("on_task_complete", {
            "task_handle": handle, "outcome": "success", "findings": list(findings)}, principal=principal)
        return saved["findings"][0]["item_id"]

    def begin(self, task_id: str, run_id: str, principal: str = "harness-b") -> None:
        told = self.repository.ok("on_task_start", start(task_id, run_id=run_id), principal=principal)
        self.handles[task_id, run_id] = told["task_handle"]

    # -- the steps ---------------------------------------------------------

    def tell(self, about: str) -> None:
        self.steps.append({"about": about})

    def send(self, name: str, about: str, event: str, payload: dict[str, Any], *, principal: str = "harness-b",
             request_id: str | None = None, then: str | None = None) -> dict[str, Any]:
        request = {"version": "1.0", "event": event, "request_id": request_id or name, "payload": payload}
        response = self.repository.service.handle(request, principal=principal)
        self.steps.append({"name": name, "about": about, "principal": principal, "request": request,
                           "response": response, **({} if then is None else {"then": then})})
        return response

    def resolve(self, name: str, about: str, finding_id: str, then: str, *, task: tuple[str, str] = ("PAY-204", "r9"),
                workspace_id: str = "w1", revision: str | None = None, **kwargs: Any) -> dict[str, Any]:
        return self.send(name, about, "resolve_finding", {
            "task_handle": self.handles[task], "finding_id": finding_id, "workspace_id": workspace_id,
            "project_id": "demo", **({} if revision is None else {"revision": revision})}, then=then, **kwargs)

    def record(self, finding: dict[str, Any], record_id: str, decision: str = "accepted", *,
               task: tuple[str, str] = ("PAY-204", "r9"), **payload: Any) -> dict[str, Any]:
        """A verification of ``finding``, the record that ``resolve_finding`` answered with."""
        checked = [{"source_id": s["source_id"], "revision": REV_1} for s in finding["payload"]["sources"]]
        return {
            "kind": "verification", "schema_version": 1, "record_id": record_id, "workspace_id": "w1",
            "project_id": "demo", "pipeline_id": f"payments:{task[0]}", "task_id": task[0], "run_id": task[1],
            "occurred_at": VERIFIED_AT,
            "payload": {"finding_id": finding["record_id"], "decision": decision, "checked_revisions": checked,
                        "verifier_run_id": task[1], "evidence_refs": ["check-1"], "reason": "source_read", **payload}}

    def verify(self, name: str, about: str, record: dict[str, Any], *, task: tuple[str, str] = ("PAY-204", "r9"),
               **kwargs: Any) -> dict[str, Any]:
        return self.send(name, about, "verify_finding", {"task_handle": self.handles[task], "record": record}, **kwargs)

    def told(self) -> list[dict[str, Any]]:
        """The steps with made-up ids: what is random or depends on the clock is replaced, in the order it appears."""
        names: dict[str, str] = {}
        counts: dict[str, int] = {}

        def rename(found: re.Match[str]) -> str:
            if found[0] not in names:
                counts[found[1]] = counts.get(found[1], 0) + 1
                names[found[0]] = f"{found[1]}_{counts[found[1]]}"
            return names[found[0]]

        text = _NOW.sub(r"\g<1>2026-12-30T10:00:00.000000Z\2", json.dumps(self.steps, ensure_ascii=False))
        steps: list[dict[str, Any]] = json.loads(_ID.sub(rename, text))
        for step in steps:  # what the client sent has its own time
            record = step.get("request", {}).get("payload", {}).get("record")
            if record is not None:
                record["occurred_at"] = VERIFIED_AT
        return steps


def result(response: dict[str, Any]) -> dict[str, Any]:
    assert response["status"] == "ok", response
    return response["result"]


def examples(repository: Repository) -> dict[str, Any]:
    """Single answers: authorized, denied, expired, unresolved, and what a verification is refused for."""
    story = Story(repository)
    current = story.found("PAY-101", "r1", claim(symbols=["events"]))
    result(story.send("start", "The run is named. capabilities.findings says that findings are resolved here, in which "
                      "versions, and what the scope is called.", "on_task_start", start("PAY-204", run_id="r9")))
    story.handles["PAY-204", "r9"] = story.steps[-1]["response"]["result"]["task_handle"]
    story.send("receipt", "finding_ids names findings of other tasks that may matter. Their text is not in the context.",
               "before_model_call", before(story.handles["PAY-204", "r9"], text="Add a consumer", paths=[TOPICS]))
    answer = result(story.resolve("authorized", "Current, and this run has not checked it yet.", current, "verify"))
    record = story.record(answer["finding"], "v1")
    story.verify("wrong_scope", "The record names another workspace.", {**record, "workspace_id": "w2"})
    story.verify("reserved_kind", "Not a verification.", {**record, "kind": "not_a_kind"})
    story.verify("wrong_revision", "Checked at a commit of which nobody knows how it relates to this one.", {
        **record, "payload": {**record["payload"], "checked_revisions": [
            {**checked, "revision": REV_2} for checked in record["payload"]["checked_revisions"]]}})
    story.verify("unchecked", "accepted without having checked every source.", {
        **record, "payload": {**record["payload"], "checked_revisions": []}})
    story.verify("accepted", "This run looked at every source itself.", record)
    story.resolve("verified", "The same question again: now this run may use it.", current, "use")
    story.begin("PAY-105", "r1", "harness-a")
    story.verify("not_independent", "The run that found it.", story.record(answer["finding"], "v2", task=("PAY-105", "r1")),
                 task=("PAY-105", "r1"), principal="harness-a")

    story.begin("PAY-900", "r8", "limited")
    story.resolve("denied", "There is one, but this principal may not read its pipeline.", current, "stop",
                  task=("PAY-900", "r8"), principal="limited")
    story.resolve("unknown", "There is none. The answer is that of denied.", "find_none", "stop",
                  task=("PAY-900", "r8"), principal="limited")

    expired = story.found("PAY-102", "r2", claim("The old broker is still up.", path="ops/broker.md", subject="broker",
                                                 valid_until="2026-06-02T00:00:00Z"))
    story.resolve("expired", "Past its valid_until. There is no claim.", expired, "stop")
    one = story.found("PAY-103", "r3", claim("Retries stop after 3 attempts.", path="ops/retry.toml", subject="retries"))
    story.found("PAY-104", "r4", claim("Retries stop after 5 attempts.", path="docs/retry.md", subject="retries"))
    disputed = result(story.resolve("unresolved", "Another finding says something else, and nobody has decided. Both keep "
                                    "their claim.", one, "stop"))
    story.verify("accept_unresolved", "One side cannot be accepted. A reviewer decides.",
                 story.record(disputed["finding"], "v3"))
    repository.change(REV_1, REV_2, [TOPICS])
    story.resolve("stale", "In this revision the source is another one.", current, "stop", revision=REV_2)
    return {
        "about": "One request of a client and the answer of NCP at a time, in the order they were sent. "
                 "principal is who the connection has authenticated; no record or request names one.",
        "steps": story.told()}


def f04(repository: Repository) -> dict[str, Any]:
    story = Story(repository)
    first = story.found("PAY-101", "r1", claim())
    story.found("PAY-102", "r2", claim())
    story.begin("PAY-204", "r9")
    story.tell("Runs r1 and r2 have both read config/topics.toml and report 250.")
    answer = result(story.resolve("two_reports", "Two reports, one source: one origin.", first, "verify"))
    record = story.record(answer["finding"], "v1")
    story.verify("verify", "Run r9 checks the source itself.", record)
    story.verify("verify_again", "The answer was lost and the record is sent again. Nothing is counted or charged twice.",
                 record)
    story.verify("same_id_other_content", "A record_id cannot say something else later.", {
        **record, "payload": {**record["payload"], "decision": "rejected"}})
    story.resolve("verified", "Usable. The verification is no further origin.", first, "use")
    second = story.found("PAY-103", "r3", claim(CLAIM_500, path=CAPACITY, effective_at="2026-06-05T00:00:00Z"))
    story.tell("Run r3 has read docs/capacity.md and reports 500, and that it has been so for four days less.")
    story.resolve("conflict_250", "Being newer proves nothing: both stand. The verification of r9 does not help.",
                  first, "stop")
    story.resolve("conflict_500", "The other side.", second, "stop")
    repository.publish(CLAIM_500, evidence=[{"kind": "file", "ref": CAPACITY}], paths=[TOPICS, CAPACITY], symbols=[],
                       subject=SUBJECT, effective_at="2026-06-10T00:00:00Z")
    story.tell("A reviewer publishes 500 for this repository, in effect since 2026-06-10: authority, scope and time.")
    settled = result(story.resolve("superseded", "250 is over, and has no claim any more.", first, "stop"))
    story.resolve("replacement", "What superseded_by names has to be resolved and verified like everything else.",
                  settled["finding"]["payload"]["superseded_by"], "verify")
    return {
        "scenario": "F04",
        "about": "250 or 500: two reports of one source count once, a contradiction is kept until somebody with the "
                 "authority decides, and a decision settles only what took effect before it.",
        "steps": story.told()}


def f05(repository: Repository) -> dict[str, Any]:
    story = Story(repository)
    found = story.found("PAY-101", "r1", claim())
    story.begin("PAY-204", "r9")
    answer = result(story.resolve("resolve", "", found, "verify", request_id="q1"))
    record = story.record(answer["finding"], "v1")
    story.verify("verify", "", record, request_id="q2")
    story.resolve("usable", "The client may have this answer in a cache from here on.", found, "use", request_id="q3")
    story.resolve("other_workspace", "The same id in another workspace is unknown, for the same principal.", found, "stop",
                  workspace_id="w2")
    repository.review().revoke(found)
    story.tell("A reviewer withdraws the finding.")
    story.resolve("same_request", "The request that was answered before. No answer is kept, so it is refused now.",
                  found, "stop", request_id="q3")
    story.verify("same_verification", "The replay of a verification says nothing about what is gone either.", record,
                 request_id="q2")
    repository.restart()
    story.resolve("after_restart", "NCP was started again.", found, "stop")
    story.resolve("never_existed", "Withdrawn, denied and unknown look the same.", "find_none", "stop")
    return {
        "scenario": "F05",
        "about": "A finding is withdrawn after a client has seen, verified and cached it. The client has to ask again right "
                 "before it uses a claim, and drops what it has when the answer is finding_unavailable.",
        "steps": story.told()}


SCENARIOS: dict[str, Callable[[Repository], dict[str, Any]]] = {
    "findings.json": examples, "f04_conflict.json": f04, "f05_revocation.json": f05}


def _dump(value: object) -> str:
    return json.dumps(value, indent=2, ensure_ascii=False) + "\n"


def write_manifest(kinds: tuple[str, ...], scenarios: dict[str, str]) -> None:
    """The schemas of ``kinds``, and the manifest with these scenarios and what the files are now."""
    from ncp.intelligence import KINDS, RESERVED_KINDS

    manifest = json.loads((FIXTURES / "manifest.json").read_text())
    for kind in kinds:
        schema = {"$schema": "https://json-schema.org/draft/2020-12/schema", **KINDS[kind].model_json_schema()}
        (FIXTURES / f"{kind}.v1.schema.json").write_text(_dump(schema))
        manifest["kinds"][kind] = {"schema_version": 1, "schema": f"{kind}.v1.schema.json"}
    manifest["fixture_version"] = 3
    manifest["reserved_kinds"] = list(RESERVED_KINDS)
    manifest["scenarios"] |= scenarios
    manifest["reserved_scenarios"] = {}
    manifest["sha256"] = {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(FIXTURES.glob("*.json")) if path.name != "manifest.json"}
    (FIXTURES / "manifest.json").write_text(_dump(manifest))


def write() -> None:
    for name, tell in SCENARIOS.items():
        with tempfile.TemporaryDirectory() as folder:
            told = tell(Repository(Path(folder) / "payments", extra=SHARING, principals=LIMITED))
        (FIXTURES / name).write_text(_dump(told))
    write_manifest(("finding", "verification"), {"F04": "f04_conflict.json", "F05": "f05_revocation.json"})


if __name__ == "__main__":
    write()
