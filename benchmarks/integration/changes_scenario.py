#!/usr/bin/env python3
"""The Kafka scenario of Phase 6A, end to end, on throwaway stores.

    python -m benchmarks.integration.changes_scenario --output trace-sqlite.json
    python -m benchmarks.integration.changes_scenario --backend pgvector --output trace-pgvector.json

``ncp serve`` runs as a process of its own and is spoken to over authenticated
MCP; the maintenance worker is its real command. The model provider, the Kafka
cluster and Slack are local fakes: the target counts writes, the recorder keeps
what it was sent, and a model call is a counter. No money is claimed for one.

Task ``size`` in ``demo-kafka`` rests on 250 partitions, ``retention`` in the
same pipeline and ``invoice`` in another do not. The source changes to 500.

The output has the checks with their counts and the trace: requests and answers
in order, without tokens, with ids and cursors replaced by numbered names. The
exit status is 1 if a check failed.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx

from ncp.config import load_config
from ncp.consistency import Assumption, Comparison, Consistency, Scope, Sidecar
from ncp.consistency.changes import parse_page
from ncp.consistency.contracts import active_contracts
from ncp.consistency.errors import PageRejected
from ncp.consistency.witness import configured_witness
from ncp.integration import enrol, reopen, service
from ncp.integration.changes import switch
from ncp.integration.service import knowledge_directory
from ncp.principals import hash_token
from ncp.stores.factory import create_store
from ncp.types import SubconsciousChunk

PIPE, OTHER, TEAM = "demo-kafka", "demo-billing", "team"
PRINCIPALS = {"planner": [PIPE], "watcher": [PIPE], "billing": [OTHER], "reviewer": [PIPE, OTHER]}
NOT_IN_MESSAGES = ("partition", "kafka-topic", "SECRET", "ctr_", "reviewer", "tok-")


@contextmanager
def throwaway(backend: str) -> Iterator[Path]:
    """A project folder with a configuration, and for pgvector a schema of its own that is dropped afterwards."""
    folder = Path(tempfile.mkdtemp(prefix="ncp-6a-"))
    schema = f"ncp_6a_{uuid4().hex[:8]}"
    dsn = os.environ.get("NCP_PGVECTOR_DSN", "")
    if backend == "pgvector":
        store = (f'[store]\ntype = "pgvector"\n[pgvector]\ndsn = "{dsn}"\nschema = "{schema}"\ntable_prefix = "t_"\n'
                 f'[redis]\nurl = "{os.environ["NCP_REDIS_URL"]}"\nstream = "ncp:6a:{schema}"\n')
    else:
        store = f'[store]\ntype = "sqlite"\npath = "{folder / "ncp.db"}"\n'
    write_config(folder, store, PRINCIPALS)
    (folder / "store.toml").write_text(store)
    try:
        yield folder
    finally:
        shutil.rmtree(folder, ignore_errors=True)
        if backend == "pgvector":
            import psycopg
            import redis

            with psycopg.connect(dsn, autocommit=True) as connection:
                connection.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            client = redis.Redis.from_url(os.environ["NCP_REDIS_URL"])
            for key in client.scan_iter(f"ncp:6a:{schema}*"):
                client.delete(key)


def write_config(folder: Path, store: str, principals: dict[str, list[str]]) -> None:
    people = "".join(
        f'[principals.{name}]\ntoken_sha256 = "{hash_token("tok-" + name)}"\nagent_id = "{name}"\n'
        f"pipelines = {json.dumps(pipelines)}\n" + ('capabilities = ["verify"]\n' if name == "reviewer" else "")
        for name, pipelines in principals.items())
    (folder / ".ncp").mkdir(exist_ok=True)
    (folder / ".ncp" / "config.toml").write_text(
        f'{store}[tools]\nprofile = "standard"\n[embedding]\nenabled = false\n'
        f'[knowledge]\nenabled = true\nsidecar = "state.db"\nprincipal_scope = "{TEAM}"\nprincipal = "planner"\n'
        f'access_policy = "none"\n[knowledge.changes]\nenabled = true\n{people}')


class Project:
    """What the operator and the trusted host do. Agents only have the MCP session."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.config = load_config(cwd=folder)
        self.store = create_store(self.config)
        self.directory = knowledge_directory(self.config)
        self.state_path = folder / "state.db"
        self.port = 0
        self.process: subprocess.Popen[bytes] | None = None
        as_reviewer = {"pipeline_id": PIPE, "principal": "reviewer"}
        service.bind(self.config, self.store, create=True, **as_reviewer)
        enrol(self.config, self.store, **as_reviewer)
        switch(self.config, self.store, "on", **as_reviewer)

    def guarded(self, who: str, pipeline: str = PIPE) -> Consistency:
        return Consistency(Sidecar(self.state_path), store=self.store, directory=self.directory,
                           scope=Scope(TEAM, pipeline, who), witness=configured_witness(self.config, self.store))

    def write(self, chunk_id: str, partitions: int, pipeline: str = PIPE, **fields: Any) -> None:
        self.store.write(SubconsciousChunk(**{
            "chunk_id": chunk_id, "layer": "semantic", "content": json.dumps({"partition_count": partitions}),
            "src": "tool_result", "written_by": "seed", "pipeline_id": pipeline, "base_trust": 0.8, "verified": True,
            **fields}), allow_duplicate=True)

    def register(self, who: str, task: str, source: str, partitions: int = 250, pipeline: str = PIPE,
                 lasts: float = 3600.0) -> Any:
        """A new contract in place of the one before: all active contracts of a task count."""
        guarded = self.guarded(who, pipeline)
        with guarded.state.read() as connection:
            earlier = active_contracts(connection, guarded.scope, task)
        contract = guarded.register(
            task, [Assumption("partitions", source, Comparison.equals("partition_count", partitions))],
            time.time() + lasts)
        for contract_id, revision in earlier:
            guarded.retire(contract_id, revision, "replaced")
        return contract

    def maintain(self, pipeline: str = PIPE) -> dict[str, Any]:
        """One pass of the worker, by its own command and in its own process."""
        done = subprocess.run(
            [sys.executable, "-m", "ncp.consistency", "maintain", "--apply", "--state", str(self.state_path),
             "--scope", TEAM, "--pipeline", pipeline, "--project", str(self.folder), "--principal", "reviewer",
             "--no-access-filters"], capture_output=True, text=True, timeout=60)
        if done.returncode:
            raise RuntimeError(done.stdout + done.stderr)
        return json.loads(done.stdout)

    def restore(self, backup: Path) -> None:
        """Put an older copy in the place of the sidecar, as an operator without the tools would."""
        shutil.copyfile(backup, self.state_path)
        for left in ("-journal", "-wal", "-shm"):
            Path(f"{self.state_path}{left}").unlink(missing_ok=True)

    def recover(self, name: str = "proof") -> dict[str, Any]:
        """What a reviewer does about it: look, write down what was found, and close it."""
        options: dict[str, Any] = {"pipeline_id": PIPE, "principal": "reviewer"}
        found = reopen(self.config, self.store, reason="", evidence_ids=(), dry_run=True, **options)
        self.write(name, 0, written_by="reviewer", source_refs=[found["incident"]])
        return reopen(self.config, self.store, reason="restored", evidence_ids=[name], no_missing_holds=True, **options)

    def serve(self) -> None:
        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            self.port = free.getsockname()[1]
        log = (self.folder / "server.log").open("ab")
        self.process = subprocess.Popen(
            [sys.executable, "-c", "from ncp.cli import main; main()", "serve", "--cwd", str(self.folder),
             "--port", str(self.port)], stdout=log, stderr=log)
        until = time.monotonic() + 30
        while True:
            try:
                httpx.get(f"http://127.0.0.1:{self.port}/healthz", timeout=1)
                return
            except httpx.TransportError:
                if time.monotonic() > until or self.process.poll() is not None:
                    raise RuntimeError(f"no server: {(self.folder / 'server.log').read_text()[-2000:]}") from None
                time.sleep(0.05)

    def stop(self) -> None:
        if self.process is not None and self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            try:
                self.process.wait(10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()


class Session:
    """An authenticated MCP session of one principal over HTTP."""

    def __init__(self, project: Project, who: str, trace: list[dict[str, Any]]) -> None:
        self.project, self.who, self.trace = project, who, trace
        self.client = httpx.Client(headers={"Authorization": f"Bearer tok-{who}"}, timeout=20)
        self.rpc("initialize", protocolVersion="2025-06-18", capabilities={},
                 clientInfo={"name": "scenario", "version": "1"})
        self.tools = {tool["name"] for tool in self.rpc("tools/list")["tools"]}

    def rpc(self, method: str, **params: Any) -> Any:
        answer = self.client.post(f"http://127.0.0.1:{self.project.port}/mcp", json={
            "jsonrpc": "2.0", "id": 1, "method": method, "params": params})
        if answer.status_code == 401:
            return {"unauthorized": True}
        body = answer.json()
        if "error" in body:
            return {"error": body["error"].get("message")}
        return body["result"]

    def __call__(self, tool: str, **args: Any) -> Any:
        result = self.rpc("tools/call", name=tool, arguments=args)
        found = json.loads(result["content"][0]["text"]) if "content" in result and not result.get("isError") else result
        self.trace.append({"principal": self.who, "tool": tool, "arguments": args, "answer": found})
        return found

    def allowed(self, task: str) -> bool:
        """The live contract, asked before every write. The feed is never asked for that."""
        report = self("ncp_knowledge_status", pipeline_id=PIPE, task_id=task)
        return bool(report.get("available")) and not report["requires_revalidation"]


class Recorder:
    """Slack's side of an incoming webhook."""

    def __init__(self) -> None:
        self.messages: list[str] = []
        recorder = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers["Content-Length"]))
                recorder.messages.append(json.loads(body)["text"])
                self.send_response(200)
                self.end_headers()

            def log_message(self, *args: Any) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def send(self, text: str) -> None:
        httpx.post(f"http://127.0.0.1:{self.server.server_port}/hook", json={"text": text}, timeout=5).raise_for_status()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class Agent:
    """A host that follows its tasks: it saves its place, warns once for each event and asks before it goes on.

    Its state is a file, so a crash is a new ``Agent`` on the same file.
    """

    def __init__(self, session: Session, slack: Recorder, state: Path, tasks: tuple[str, ...]) -> None:
        self.session, self.slack, self.state, self.tasks = session, slack, state, tasks
        saved = json.loads(state.read_text()) if state.exists() else {"cursor": None, "seen": []}
        self.cursor: str | None = saved["cursor"]
        self.seen: list[str] = saved["seen"]
        self.paused: set[str] = set(saved.get("paused", []))
        self.rejected = 0
        self.checks = 0

    def save(self) -> None:
        self.state.write_text(json.dumps({"cursor": self.cursor, "seen": self.seen, "paused": sorted(self.paused)}))

    def check(self, task: str) -> None:
        self.checks += 1
        (self.paused.discard if self.session.allowed(task) else self.paused.add)(task)

    def poll(self, *, limit: int = 50, crash: bool = False, answer: Callable[[Any], Any] = lambda page: page) -> Any:
        """Follow until there is no more. ``crash``: end after the first page was handled and before its place is saved."""
        while True:
            payload = answer(self.session("ncp_knowledge_changes", pipeline_id=PIPE, cursor=self.cursor, limit=limit))
            try:
                page = parse_page(payload, PIPE)
            except PageRejected:
                self.rejected += 1
                return payload  # the place stays, and so do the checks before every write
            if page.resync_required:
                for task in self.tasks:
                    self.check(task)
            for event in page.events:
                if event.event_id not in self.seen:
                    self.slack.send(f"{event.signal}: {event.task_id} ({event.reason})")
                    self.seen.append(event.event_id)
                    self.save()
                if event.signal == "recheck":
                    self.check(event.task_id)
            if crash:
                return page
            self.cursor = page.next_cursor
            self.save()
            if not page.has_more:
                return page


class Work:
    """The fake provider and the fake target."""

    def __init__(self) -> None:
        self.calls: Counter[str] = Counter()
        self.wasted: Counter[str] = Counter()
        self.writes: Counter[str] = Counter()

    def step(self, session: Session, task: str, agent: Agent | None = None) -> str:
        """One step of a task: ask the model, check the contract, write. With an agent, its pauses come first."""
        if agent is not None and task in agent.paused:
            return "paused"
        self.calls[task] += 1
        if not session.allowed(task):
            self.wasted[task] += 1
            return "refused"
        self.writes[task] += 1
        return "written"


def run(backend: str = "sqlite") -> dict[str, Any]:
    trace: list[dict[str, Any]] = []
    checks: dict[str, bool] = {}
    counts: dict[str, Any] = {}
    slack = Recorder()
    with throwaway(backend) as folder:
        project = Project(folder)
        try:
            project.serve()
            project.write("kafka-topic", 250)
            project.write("disk", 250)
            project.write("bill", 250, OTHER)
            project.register("planner", "size", "kafka-topic")
            project.register("planner", "retention", "disk")
            project.register("billing", "invoice", "bill", pipeline=OTHER)

            planner = Session(project, "planner", trace)
            checks["the tool is offered"] = "ncp_knowledge_changes" in planner.tools
            tasks = ("size", "retention")
            agent = Agent(planner, slack, folder / "agent.json", tasks)
            work = Work()
            first = agent.poll()
            checks["a new client checks everything first"] = first.resync_required and agent.checks == 2
            checks["both tasks run"] = all(work.step(planner, task, agent) == "written" for task in tasks)

            # -- the change ----------------------------------------------------------------
            before = agent.cursor
            project.write("kafka-topic", 500)
            changed_at = time.monotonic()
            project.maintain()
            page = agent.poll()
            counts["change_to_delivery_s"] = round(time.monotonic() - changed_at, 3)
            checks["the affected task is named, and no other"] = [
                (e.task_id, e.kind, e.signal) for e in page.events] == [("size", "source_changed", "recheck")]
            checks["it pauses before another model call"] = (
                work.step(planner, "size", agent) == "paused" and work.calls["size"] == 1)
            checks["independent work goes on"] = work.step(planner, "retention", agent) == "written"
            blind = Work()
            checks["without the feed the call is spent, and the write refused all the same"] = (
                blind.step(planner, "size") == "refused" and blind.writes["size"] == 0)
            counts["model_calls_spent_on_stale_work"] = {"with_feed": work.wasted["size"], "without": blind.wasted["size"]}

            # -- delivery faults -------------------------------------------------------------
            sent = len(slack.messages)
            agent.cursor = before
            again = agent.poll()
            checks["a duplicate page has the same events and no second alert"] = (
                again.events == page.events and len(slack.messages) == sent)
            contract = project.register("planner", "size", "kafka-topic", 500)
            project.guarded("planner").renew(contract.contract_id, contract.revision, time.time() + 7200)
            crashed = agent.poll(limit=1, crash=True)
            sent = len(slack.messages)
            repeated = crashed.events[0].event_id
            agent = Agent(planner, slack, folder / "agent.json", tasks)
            agent.poll(limit=1)
            checks["a crash before the checkpoint repeats the page and not the alert"] = (
                agent.seen.count(repeated) == 1 and len(slack.messages) == len(agent.seen) == sent + 2)
            checks["a new contract lets the task go on"] = work.step(planner, "size", agent) == "written"
            place = agent.cursor
            for payload in ({"version": 2}, [], None, "x", {"version": 1, "pipeline_id": OTHER, "events": [],
                            "next_cursor": "c", "has_more": False, "resync_required": False}):
                agent.poll(answer=lambda page, payload=payload: payload)
            checks["a page that is not understood changes nothing"] = agent.rejected == 5 and agent.cursor == place

            # -- predictions -------------------------------------------------------------------
            lasting = 6.0
            project.register("planner", "size", "kafka-topic", 500, lasts=lasting)
            due = time.monotonic() + lasting
            project.maintain()
            project.maintain()
            agent.poll()
            warnings = [m for m in slack.messages if m.startswith("advisory: size")]
            checks["an expiry is announced once"] = warnings == ["advisory: size (expiry_near)"]
            checks["a warning alone stops nothing"] = work.step(planner, "size", agent) == "written"
            counts["pauses_by_warnings_alone"] = 0 if checks["a warning alone stops nothing"] else 1
            time.sleep(max(0.0, due - time.monotonic()) + 0.3)
            stale = Work()  # polling is off for this one
            checks["the expiry itself stops the task with polling off"] = stale.step(planner, "size") == "refused"
            project.maintain()
            agent.poll()
            checks["and is delivered"] = "size" in agent.paused and slack.messages[-1] == "recheck: size (contract_changed)"

            # -- who may see it ------------------------------------------------------------------
            watcher, billing = Session(project, "watcher", trace), Session(project, "billing", trace)
            checks["a cursor of somebody else is refused"] = watcher(
                "ncp_knowledge_changes", pipeline_id=PIPE, cursor=agent.cursor) == {
                    "available": False, "error": "cursor_rejected"}
            checks["another pipeline is refused"] = billing("ncp_knowledge_changes", pipeline_id=PIPE) == {
                "available": False, "error": "access_denied"}
            fresh = billing("ncp_knowledge_changes", pipeline_id=OTHER)
            later = billing("ncp_knowledge_changes", pipeline_id=OTHER, cursor=fresh["next_cursor"])
            checks["the other scope is told nothing"] = later["events"] == [] and not later["resync_required"]
            project.write("kafka-topic", 750)
            project.maintain()
            project.guarded("reviewer").transition("kafka-topic", 0, "SECRET reason", to="quarantined")
            store = (folder / "store.toml").read_text()
            write_config(folder, store, {**PRINCIPALS, "planner": [OTHER]})
            refused = planner("ncp_knowledge_changes", pipeline_id=PIPE, cursor=agent.cursor)
            checks["access that ended before the delivery ends it"] = refused == {
                "available": False, "error": "access_denied"}
            write_config(folder, store, PRINCIPALS)
            held = agent.poll()
            checks["a hold is delivered without what is held"] = (
                [e.kind for e in held.events][-1] == "hold_changed" and work.step(planner, "size", agent) == "paused")

            # -- a restore -------------------------------------------------------------------------
            backup = Sidecar(project.state_path).backup(folder / "backup.db")
            project.register("planner", "retention", "disk")
            agent.poll()
            place = agent.cursor
            project.stop()
            project.restore(backup)
            project.serve()
            refused = agent.poll()
            checks["an older copy is refused, and the place stays"] = (
                refused == {"available": False, "error": "visibility_unavailable"} and agent.cursor == place)
            checks["no write while that is so"] = Work().step(planner, "retention") == "refused"
            project.recover()
            checked = agent.checks
            page = agent.poll()
            checks["after it is closed, the client checks everything"] = (
                page.resync_required and agent.checks == checked + 2 and agent.cursor != place)
            checks["and the hold is still there"] = work.step(planner, "size", agent) == "paused"

            text = "\n".join(slack.messages) + (folder / "server.log").read_text()
            checks["no message and no log names what is behind an event"] = not any(
                word in text for word in NOT_IN_MESSAGES)
            counts |= {
                "alerts": len(slack.messages), "events": len(agent.seen),
                "duplicate_alerts": len(slack.messages) - len(agent.seen),
                "model_calls": dict(work.calls), "writes": dict(work.writes), "full_checks_and_rechecks": agent.checks,
            }
            checks["one alert for each event"] = counts["duplicate_alerts"] == 0
        finally:
            slack.close()
            project.stop()
    return {"backend": backend, "ok": all(checks.values()), "checks": checks, "counts": counts,
            "slack": slack.messages, "trace": sanitized(trace)}


def sanitized(trace: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Ids and cursors by the order in which they appear, and times as seconds since the first one."""
    names: dict[str, str] = {}

    def named(match: re.Match[str]) -> str:
        found = match.group()
        kind = "event" if found.startswith("ev_") else "cursor"
        return names.setdefault(found, f"{kind}-{sum(n.startswith(kind) for n in names.values()) + 1}")

    text = re.sub(r"ev_[0-9a-f]+|\bc1\.[0-9A-Za-z_.]+", named, json.dumps(trace))
    first: list[float] = []

    def moment(match: re.Match[str]) -> str:
        at = time.mktime(time.strptime(match.group()[:19], "%Y-%m-%dT%H:%M:%S"))
        first.append(at)
        return f"T+{int(at - first[0])}s"

    return json.loads(re.sub(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|\+00:00)", moment, text))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--backend", choices=("sqlite", "pgvector"), default="sqlite")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = run(args.backend)
    text = json.dumps(report, indent=1)
    if args.output:
        args.output.write_text(text + "\n")
    print(json.dumps({k: report[k] for k in ("backend", "ok", "checks", "counts")}, indent=1))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
