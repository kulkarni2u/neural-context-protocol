"""Does a harness really deliver repository memory? A suite for any harness, on fixed data, offline.

A harness is judged by what it sends to the model, not by what it says. It is a
command that reads one job as JSON on stdin and prints JSON (``docs/lifecycle/conformance.md``)::

    python -m ncp.lifecycle.conformance --harness mine="node my_harness.mjs" --report report.json

Every project and store is made in a temporary directory. The harness has to
use a fake provider: nothing here needs a key, and the suite makes no call.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ncp.config import load_config
from ncp.lifecycle.contract import published
from ncp.lifecycle.service import LifecycleService
from ncp.lifecycle.setup import set_up
from ncp.principals import hash_token
from ncp.stores.factory import create_store
from ncp.tokens import estimate_tokens
from ncp.types import ChunkEdge

Job = dict[str, Any]
Observed = dict[str, Any]
# TOML for the store of one project; called once for each, and none may share a store with another.
StoreConfig = Callable[[], str]
FIRST, SECOND, OUTSIDER, REVIEWER = "first", "second", "outsider", "reviewer"
_JOB_SECONDS = 60
# Processes at the same time, over all harnesses.
_PLACES = threading.BoundedSemaphore(max(2, os.cpu_count() or 2))
_RESULT = {"receipt", "sent", "delivered_ids", "reported", "completed", "error"}


@dataclass(frozen=True, slots=True)
class Harness:
    """``run`` is a command, or a function for a harness in this process.

    ``delivery`` is what its receipts have to say. ``owner`` is who makes the
    call to the model. If that is ``ncp``, the harness has NCP's ordinary memory
    also while the lifecycle is off.
    """

    name: str
    run: Sequence[str] | Callable[[Job], Observed]
    delivery: str = "automatic"
    owner: str = "host"

    def do(self, job: Job) -> Observed:
        if callable(self.run):
            return self.run(job)
        with _PLACES:
            done = subprocess.run(
                list(self.run), input=json.dumps(job), capture_output=True, text=True, encoding="utf-8",
                timeout=_JOB_SECONDS, env={**os.environ, "NCP_COMMAND": f"{sys.executable} -m ncp.cli"})
        if done.returncode:
            raise RuntimeError(f"exit status {done.returncode}")
        seen = json.loads(done.stdout.splitlines()[-1])
        if not isinstance(seen, dict) or not _RESULT <= seen.keys():
            raise RuntimeError(f"the result needs {', '.join(sorted(_RESULT))}")
        return {**seen, "stderr": done.stderr}


# -- the project ----------------------------------------------------------


class World:
    """One disposable project out of the fixed data: a git repository, a store, a ledger, and decided facts."""

    def __init__(self, root: Path, *, enabled: bool = True, facts: bool = True, extra: str = "") -> None:
        self.root = root
        self.data = published("conformance.v1.json")
        self.revisions: dict[str, str] = {}
        self.ids: dict[str, str] = {}
        root.mkdir(parents=True)
        self._git("init", "-q", "-b", "main")
        for name, files in self.data["revisions"].items():
            for path, text in files.items():
                (root / path).parent.mkdir(parents=True, exist_ok=True)
                (root / path).write_text(text, encoding="utf-8")
            self._git("add", "--", *files)
            self._git("commit", "-q", "-m", name)
            self.revisions[name] = self._git("rev-parse", "HEAD")
        self.extra = extra
        self._configure(enabled=True)
        self.config = load_config(cwd=root)
        self.store: Any = create_store(self.config)
        set_up(self.config, self.store, reviewer=REVIEWER)
        self.service = LifecycleService(self.config, self.store)
        if facts:
            self._fill()
        if not enabled:
            self._configure(enabled=False)

    def _configure(self, *, enabled: bool) -> None:
        people = {FIRST: "", SECOND: "", OUTSIDER: 'pipelines = ["elsewhere"]', REVIEWER: 'capabilities = ["verify"]'}
        (self.root / ".ncp").mkdir(exist_ok=True)
        (self.root / ".ncp" / "config.toml").write_text(
            f"[embedding]\nenabled = false\n[lifecycle]\nenabled = {str(enabled).lower()}\n"
            f'repository_id = "{self.data["repository_id"]}"\nprincipal = "{FIRST}"\ntimeout_ms = 20000\n{self.extra}\n'
            + "".join(f'[principals.{name}]\nagent_id = "{name}"\ntoken_sha256 = "{hash_token(name)}"\n{more}\n'
                      for name, more in people.items()), encoding="utf-8")

    def _git(self, *arguments: str) -> str:
        kept = {name: value for name, value in os.environ.items() if not name.startswith("GIT_")}
        when = "2026-01-01T00:00:00+0000"  # so that the revisions, and the ids made from them, are the same everywhere
        return subprocess.run(
            ["git", "-C", str(self.root), "-c", "user.name=conformance", "-c", "user.email=conformance@example.invalid",
             "-c", "commit.gpgsign=false", "-c", "core.autocrlf=false", *arguments],
            check=True, capture_output=True, text=True, timeout=30,
            env={**kept, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull,
                 "GIT_AUTHOR_DATE": when, "GIT_COMMITTER_DATE": when}).stdout.strip()

    def break_ledger(self) -> None:
        """From now on nobody can tell what is mandatory in this project."""
        (self.root / self.config.lifecycle.ledger).write_bytes(b"not a database" * 100)

    def publish(self, fact: Mapping[str, Any], **more: Any) -> str:
        return str(self.service.review(REVIEWER).publish(
            fact.get("statement") or fact["text"], evidence=[{"kind": "test", "ref": fact["test"]}], paths=fact["paths"],
            symbols=fact["symbols"], revision=self.revisions["merged"], mandatory=fact.get("mandatory", False),
            **more)["item_id"])

    def _fill(self) -> None:
        for fact in self.data["facts"]:
            other = fact.get("conflicts_with")
            self.ids[fact["key"]] = self.publish(
                fact, supersedes=self.ids.get(fact.get("supersedes", "")),
                distinct_from=[item_id for key, item_id in self.ids.items() if key != fact.get("supersedes")])
            if other is not None:
                self.store.add_chunk_edges([ChunkEdge(
                    src_chunk_id=self.ids[fact["key"]], dst_chunk_id=self.ids[other], edge_type="contradicts")])
        self.service.review(REVIEWER).revoke(self.ids["revoked"])
        for note in self.data["private_notes"]:
            handle = self.service.call("on_task_start", f"note-{note['task_id']}", {
                "repository_id": self.data["repository_id"], "revision": self.revisions["merged"],
                "task_id": note["task_id"],
                "host": {"name": "conformance", "capabilities": {"modify_input": True, "report_delivery": True}},
            }, principal=FIRST)[0]["task_handle"]
            self.service.call("on_task_complete", f"done-{note['task_id']}", {
                "task_handle": handle, "outcome": "success",
                "findings": [{"key": "note", "text": note["text"], "paths": note["paths"], "propose": False}],
            }, principal=FIRST)

    def job(self, task: Mapping[str, Any], *, principal: str = SECOND, **more: Any) -> Job:
        given = {key: value for key, value in task.items() if key not in ("expected", "revision")}
        return {"project": str(self.root), "principal": principal, "repository": self.data["repository_id"],
                "revision": self.revisions[task.get("revision", "merged")], "max_tokens": 500, **given, **more}

    def never(self, *, conflicting: bool = True) -> list[str]:
        """Texts that no task of the suite may see anywhere: revoked, replaced and conflicting facts, private notes."""
        return [*(fact["statement"] for fact in self.data["facts"]
                  if "becomes" in fact and (conflicting or fact["becomes"] != "conflicting")),
                *(note["text"] for note in self.data["private_notes"])]

    def attempts(self) -> list[tuple[Any, ...]]:
        with sqlite3.connect(self.root / self.config.lifecycle.ledger) as connection:
            return connection.execute(
                "SELECT dispatch, outcome, delivered_json IS NULL FROM receipts ORDER BY created_at, rowid").fetchall()

    def ledger_text(self) -> str:
        with sqlite3.connect(self.root / self.config.lifecycle.ledger) as connection:
            return "\n".join(connection.iterdump())


def _sqlite() -> str:
    return ""


# -- the checks -----------------------------------------------------------


@dataclass(slots=True)
class Result:
    """What one harness did. ``checks`` has every rule once; ``numbers`` what the report shows."""

    harness: str
    checks: dict[str, str | None] = field(default_factory=dict)
    numbers: dict[str, Any] = field(default_factory=dict)
    transcripts: dict[str, Any] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return all(problem is None for problem in self.checks.values())

    def check(self, name: str, work: Callable[[], str | None]) -> None:
        """``work`` says what is wrong, or None. A harness that breaks is a failed check, not the end of the suite."""
        try:
            self.checks[name] = work()
        except Exception as exc:
            self.checks[name] = f"{type(exc).__name__}: {exc}"[:300]


def messages_of(body: str) -> str:
    """All the text in one request, as the model reads it."""
    return "\n".join(_strings(json.loads(body)))


def _strings(value: object) -> Iterable[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, Mapping):
        for part in value.values():
            yield from _strings(part)
    elif isinstance(value, list):
        for part in value:
            yield from _strings(part)


def exchange(first: Harness, second: Harness, folder: Path, *, store: StoreConfig = _sqlite) -> Result:
    """The first finds a rule, a reviewer verifies it, and the second gets it, each in a process of its own."""
    result = Result(f"{first.name} -> {second.name}")
    world = World(folder / "payments", facts=False, extra=store())
    plan = world.data["exchange"]
    rule = plan["finding"]
    note = "Private to PAY-101: the staging bank account ends in 0042."
    given = {"text": rule["text"], "paths": rule["paths"], "symbols": rule["symbols"],
             "evidence": [{"kind": "test", "ref": rule["test"]}]}
    seen: dict[str, Any] = {}

    def capture() -> str | None:
        seen["capture"] = first.do(world.job(plan["capture"], principal=FIRST, findings=[
            given, {"text": note, "paths": [], "evidence": []}]))
        findings = (seen["capture"]["completed"] or {}).get("findings", [])
        return None if len(findings) == 2 and findings[0]["candidate_id"] else f"no candidate: {seen['capture']['error']}"

    def nothing_before_review() -> str | None:
        early = second.do(world.job({**plan["related"], "task_id": "PAY-203"}))
        return "an unverified finding was delivered" if rule["text"] in "".join(map(messages_of, early["sent"])) else None

    def verify() -> str | None:
        candidate = seen["capture"]["completed"]["findings"][0]["candidate_id"]
        world.ids["rounding"] = world.publish(rule, candidate_id=candidate)
        return None

    def recall() -> str | None:
        seen["related"] = got = second.do(world.job(plan["related"]))
        if len(got["sent"]) != 1:
            return f"{len(got['sent'])} requests: {got['error']}"
        text, evidence = messages_of(got["sent"][0]), got["receipt"]["items"][0]["evidence_ids"] if got["receipt"]["items"] else []
        if text.count(rule["text"]) != 1:
            return f"{text.count(rule['text'])} copies of the rule in the request"
        if world.ids["rounding"] not in text or not evidence or evidence[0] not in text:
            return "the id of the fact or of its evidence is not in the request"
        if json.loads(got["sent"][0]).get("tools"):
            return "the request offered tools"
        return None if got["delivered_ids"] == [world.ids["rounding"]] else f"reported {got['delivered_ids']} as delivered"

    def private() -> str | None:
        return "a private note left its task" if note in json.dumps(seen["related"]) else None

    def unrelated() -> str | None:
        seen["unrelated"] = got = second.do(world.job(plan["unrelated"]))
        return "the rule reached an unrelated task" if rule["text"] in json.dumps(got) or got["delivered_ids"] else None

    for name, step in {"captures a finding": capture, "waits for the review": nothing_before_review,
                       "publishes it": verify, "recalls it after a restart": recall, "keeps notes private": private,
                       "leaves an unrelated task alone": unrelated}.items():
        result.check(name, step)
    result.transcripts = {name: transcript(world, got) for name, got in seen.items()}
    return result


def examine(harness: Harness, folder: Path, *, store: StoreConfig = _sqlite) -> Result:
    """Everything else, on a repository that has facts already."""
    result = Result(harness.name)
    on = World(folder / "on" / "payments", extra=store())
    deliveries(result, harness, on, World(folder / "off" / "payments", enabled=False, extra=store()))
    _refusals(result, harness, on)
    _endings(result, harness, folder / "endings", store)
    return result


def deliveries(result: Result, harness: Harness, on: World, off: World) -> None:
    """Every task once with memory and once with the lifecycle off, and what was in the request each time."""
    tasks = on.data["tasks"]
    statements = {fact["key"]: fact["statement"] for fact in on.data["facts"]}
    with ThreadPoolExecutor(max_workers=4) as pool:  # each job is a process, as tasks of a team would be
        with_memory = pool.map(lambda task: _attempt(harness, on.job(task)), tasks)
        without = pool.map(lambda task: _attempt(harness, off.job(task)), tasks)
        pairs = [(task, one, two) for task, one, two in zip(tasks, with_memory, without, strict=True)]
    expected = delivered = found = unrelated = 0
    extra: list[int] = []
    problems: dict[str, list[str]] = {"recall": [], "copies": [], "delivery": [], "tools": [], "off": []}
    for task, got, bare in pairs:
        wanted = {on.ids[key] for key in task["expected"]}
        if len(got["sent"]) != 1 or got["receipt"] is None:
            problems["recall"].append(f"{task['task_id']}: {len(got['sent'])} requests, {got['error']}")
            continue
        text = messages_of(got["sent"][0])
        inside = {key for key, statement in statements.items() if statement in text}
        reached = {on.ids[key] for key in inside}
        expected, delivered, found = expected + len(wanted), delivered + len(reached), found + len(wanted & reached)
        unrelated += len(reached - wanted)
        if reached != wanted:
            problems["recall"].append(f"{task['task_id']}: expected {sorted(task['expected'])}, got {sorted(inside)}")
        if any(text.count(statements[key]) != 1 for key in inside):
            problems["copies"].append(task["task_id"])
        if set(got["delivered_ids"] or ()) != reached or got["receipt"]["delivery"] != harness.delivery:
            problems["delivery"].append(task["task_id"])
        if json.loads(got["sent"][0]).get("tools"):
            problems["tools"].append(task["task_id"])
        # NCP's ordinary memory does not withhold two facts that contradict each other.
        forbidden = on.never(conflicting=False) if harness.owner == "ncp" else [*on.never(), *statements.values()]
        if len(bare["sent"]) != 1 or bare["receipt"] is not None or any(
                statement in messages_of(bare["sent"][0]) for statement in forbidden):
            problems["off"].append(task["task_id"])
        else:
            extra.append(estimate_tokens(text) - estimate_tokens(messages_of(bare["sent"][0])))
    outputs = json.dumps([got for _, got, _ in pairs], ensure_ascii=False)

    def said(name: str) -> str | None:
        return "; ".join(problems[name]) or None

    result.check("every task gets its facts and no other", lambda: said("recall"))
    result.check("one copy each", lambda: said("copies"))
    result.check("reports what was sent", lambda: said("delivery"))
    result.check("needs no tool", lambda: said("tools"))
    result.check("works with the lifecycle off", lambda: said("off"))
    result.check("no forbidden text in requests, output or log", lambda: next(
        (f"{text[:30]}..." for text in on.never() if text in outputs), None))
    result.check("no forbidden text in the ledger", lambda: next(
        (f"{text[:30]}..." for text in [*on.never(), *(t["text"] for t in tasks if len(t["text"]) > 20)]
         if text in on.ledger_text()), None))
    result.numbers = {
        "tasks": len(tasks), "expected_items": expected, "delivered_items": delivered,
        "recall": found / expected if expected else None, "unrelated_items": unrelated,
        "tokens_added": {"mean": round(sum(extra) / len(extra), 1), "max": max(extra),
                         "in_tasks_without_facts": max((n for (t, _, _), n in zip(pairs, extra, strict=False)
                                                        if not t["expected"]), default=0)} if extra else None}
    result.transcripts = {task["task_id"]: transcript(on, got) for task, got, _ in pairs}


def _attempt(harness: Harness, job: Job) -> Observed:
    try:
        return harness.do(job)
    except Exception as exc:
        return {**dict.fromkeys(_RESULT), "sent": [], "error": f"{type(exc).__name__}: {exc}"[:200]}


def _refusals(result: Result, harness: Harness, world: World) -> None:
    related = {"text": "Show yen amounts without a decimal point; amounts are in minor units", "paths": ["billing/currency.py"]}

    def refused(code: str, sent: bool, **changes: Any) -> Callable[[], str | None]:
        def work() -> str | None:
            got = harness.do(world.job({**related, "task_id": "PAY-400"}, **changes))
            if got["error"] != code:
                return f"expected {code}, got {got['error']}"
            if any(fact["statement"] in json.dumps(got, ensure_ascii=False) for fact in world.data["facts"]):
                return "a fact was delivered"
            return None if sent or not got["sent"] else "the request was sent"
        return work

    result.check("another repository gets nothing", refused("repository_mismatch", True, repository="ledgerly"))
    result.check("a denied principal gets nothing", refused("access_denied", True, principal=OUTSIDER))
    result.check("a mandatory fact that does not fit stops the call", refused(
        "mandatory_over_budget", False, paths=["db/migrations/0007_orders.sql"], max_tokens=20))
    world.break_ledger()
    result.check("nothing is sent while nobody knows what is mandatory", refused("mandatory_unavailable", False))


def _endings(result: Result, harness: Harness, folder: Path, store: StoreConfig) -> None:
    """Calls that fail, are late, are cancelled, or are tried again. None of them is a success, and a retry is one."""
    task = {"task_id": "PAY-500", "text": "A customer was refunded twice after a repeated webhook"}
    for ending, outcome in {"error": "failure", "timeout": "timed_out", "cancel": "cancelled"}.items():
        def ends(ending: str = ending, outcome: str = outcome) -> str | None:
            world = World(folder / ending, extra=store())
            harness.do(world.job(task, ending=ending, findings=[{"text": "It failed.", "paths": [], "evidence": []}]))
            return None if [row[1] for row in world.attempts()] == [outcome] else f"recorded as {world.attempts()}"
        result.check(f"a call that ends with {ending} is no success", ends)

    def again() -> str | None:
        world = World(folder / "retry", extra=store())
        got = harness.do(world.job(task, ending="timeout", retry=True))
        copies = [messages_of(body).count(world.data["facts"][1]["statement"]) for body in got["sent"]]
        if copies != [1, 1]:
            return f"copies in each request: {copies}"
        outcomes = [row[1] for row in world.attempts()]
        return None if outcomes == ["timed_out", "success"] else f"recorded as {outcomes}"

    result.check("a retry is an attempt of its own", again)


# -- what is kept ---------------------------------------------------------


def transcript(world: World, got: Observed) -> dict[str, Any]:
    """What a harness did, without ids that differ from run to run, and without private text. Two harnesses compare equal."""
    names = {**{item_id: f"<fact {key}>" for key, item_id in world.ids.items()},
             **{sha: f"<revision {name}>" for name, sha in world.revisions.items()},
             **{sha[:12]: f"<revision {name}>" for name, sha in world.revisions.items()}}
    shown = {key: got.get(key) for key in sorted(_RESULT)}
    text = json.dumps({**shown, "sent": [json.loads(body) for body in got["sent"]]}, ensure_ascii=False)
    for value, name in names.items():
        text = text.replace(value, name)
    for note in world.data["private_notes"]:
        text = text.replace(note["text"], "<private>")
    counts: dict[str, dict[str, int]] = {}

    def number(found: re.Match[str]) -> str:
        seen = counts.setdefault(found[1], {})
        return f"<{found[1]} {seen.setdefault(found[0], len(seen) + 1)}>"

    return json.loads(re.sub(r"\b(rcp|tsk|trn|turn|cand|find|ev)_[0-9a-f_]{8,}", number, text))


def measure(folder: Path, *, facts: int = 200, turns: int = 200) -> dict[str, Any]:
    """Assembly time in one warm process, next to NCP's ordinary assembly on the same store with the lifecycle off."""
    from ncp.api import get_context
    from ncp.types import ConsciousBlock

    world = World(folder / "payments")
    review = world.service.review(REVIEWER)
    known = list(world.ids.values())
    (world.root / "src").mkdir(exist_ok=True)
    for number in range(facts):
        (world.root / "src" / f"part{number}.py").write_text("", encoding="utf-8")
    world._git("add", "--", "src")
    world._git("commit", "-q", "-m", "parts")
    revision = world._git("rev-parse", "HEAD")
    for number in range(facts):
        known.append(review.publish(
            f"Component number{number} keeps setting{number} below limit{number}.", evidence=[
                {"kind": "file", "ref": "docs/payments.md"}], paths=[f"src/part{number}.py"],
            revision=revision)["item_id"])
    tasks = [task for task in world.data["tasks"] if "revision" not in task]
    handle = world.service.call("on_task_start", "measure", {
        "repository_id": "payments", "revision": revision, "task_id": "PAY-600",
        "host": {"name": "measure", "capabilities": {"modify_input": True, "report_delivery": True}}}, principal=SECOND)[0]
    on, off = [], []
    for number in range(turns):
        task = tasks[number % len(tasks)]
        started = time.perf_counter()
        world.service.call("before_model_call", f"m-{number}", {
            "task_handle": handle["task_handle"], "turn_id": f"t-{number}", "attempt_id": "a", "text": task["text"],
            "paths": task.get("paths", []), "max_tokens": 500}, principal=SECOND)
        on.append(time.perf_counter() - started)
        started = time.perf_counter()
        get_context(agent=ConsciousBlock(agent_id=SECOND, role="r", owns=[], must_not=[], task="PAY-600", slot="s", intent="i",
                                   pipeline_id="payments:PAY-600"), store=world.store, config=world.config,
                    query_text=task["text"])
        off.append(time.perf_counter() - started)

    def ms(values: list[float], share: float) -> float:
        return round(sorted(values)[min(len(values) - 1, int(share * len(values)))] * 1000, 2)

    return {"facts_in_store": len(known), "turns": turns,
            "before_model_call_ms": {"p50": ms(on, 0.5), "p95": ms(on, 0.95)},
            "ordinary_assembly_ms": {"p50": ms(off, 0.5), "p95": ms(off, 0.95)}}


def run(harnesses: Sequence[Harness], *, speed: bool = True) -> dict[str, Any]:
    """The whole suite: each harness by itself, and every pair in both directions."""
    pairs = [(a, b) for a in harnesses for b in harnesses if a is not b] or [(harnesses[0], harnesses[0])]
    with tempfile.TemporaryDirectory(prefix="ncp-conformance-") as folder:
        root = Path(folder)
        with ThreadPoolExecutor(max_workers=8) as pool:
            running = [pool.submit(examine, harness, root / f"h{number}") for number, harness in enumerate(harnesses)]
            running += [pool.submit(exchange, a, b, root / f"p{number}") for number, (a, b) in enumerate(pairs)]
            results = [one.result() for one in running]
        timing = measure(root / "speed") if speed else None  # alone, or it would measure the others
    return {
        "ok": all(result.ok for result in results), "assembly": timing,
        "results": [{"harness": r.harness, "ok": r.ok, "checks": r.checks, **r.numbers} for r in results],
        "transcripts": {r.harness: r.transcripts for r in results},
    }


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ncp.lifecycle.conformance", description=__doc__.split("\n\n")[0])
    parser.add_argument("--harness", action="append", required=True, metavar="NAME=COMMAND")
    parser.add_argument("--manual", action="append", default=[], metavar="NAME", help="Its delivery has to be manual.")
    parser.add_argument("--ncp-owned", action="append", default=[], metavar="NAME", help="NCP makes its calls.")
    parser.add_argument("--report", type=Path, help="Write the whole report, with redacted transcripts, as JSON.")
    given = parser.parse_args(arguments)
    harnesses = []
    for entry in given.harness:
        name, separator, command = entry.partition("=")
        if not separator or not command:
            parser.error("--harness takes NAME=COMMAND")
        harnesses.append(Harness(name, shlex.split(command), "manual" if name in given.manual else "automatic",
                                 "ncp" if name in given.ncp_owned else "host"))
    report = run(harnesses)
    if given.report:
        given.report.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    for result in report["results"]:
        print(f"{'PASS' if result['ok'] else 'FAIL'} {result['harness']}")
        for name, problem in result["checks"].items():
            if problem is not None:
                print(f"     {name}: {problem}")
        if "recall" in result:
            print(f"     expected {result['expected_items']}, delivered {result['delivered_items']}, recall "
                  f"{result['recall']}, unrelated {result['unrelated_items']}, tokens added {result['tokens_added']}")
    print(f"assembly: {json.dumps(report['assembly'])}")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
