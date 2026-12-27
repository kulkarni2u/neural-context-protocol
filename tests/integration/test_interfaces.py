"""``[knowledge]``: one service behind Python, ``ncp knowledge`` and MCP, and the guarded MCP endpoints.

Each deployment gets a real project configuration. The CLI and the server
build their own store from it, so on the async backend they read the same
tables through the sync store.
"""

from __future__ import annotations

import json
import os
from functools import partial
from pathlib import Path
from typing import Any

import anyio
import anyio.to_thread
import pytest
from click.testing import CliRunner

import ncp.mcp.server as server
from ncp.assembler import Assembler
from ncp.cli import main
from ncp.config import load_config
from ncp.consistency.errors import InvalidInput
from ncp.consistency import Assumption
from ncp.consistency.impact import WalkLimits
from ncp.integration import AsyncVisibility, KnowledgeService, service
from ncp.integration.service import MAX_BYTES, knowledge_directory
from ncp.principals import hash_token
from ncp.stores.factory import create_store

from conftest import DSN, PIPE, REDIS_URL
from test_visibility import _bind, _merge

ASK = {"agent_id": "alice", "role": "engineer", "task": "partitions", "slot": "s1", "intent": "size_topic",
       "pipeline_id": PIPE}
UNAVAILABLE = {"available": False, "error": "visibility_unavailable"}
REQUIREMENTS = [{"key": "kafka.partitions"}, {"key": "kafka.brokers", "min_roots": 1}, {"key": "nobody.knows"}]


def _configure(d: Any, *, profile: str = "full", knowledge: str = "", extra: str = "", enabled: bool = True) -> Any:
    """The project's configuration file, as an operator writes it."""
    if hasattr(d.store, "dsn"):
        store = (f'[store]\ntype = "pgvector"\n[pgvector]\ndsn = "{DSN}"\nschema = "{d.store.schema}"\n'
                 f'table_prefix = "t_"\n[redis]\nurl = "{REDIS_URL}"\nstream = "ncp:int:{d.store.schema}"\n')
    else:
        store = f'[store]\ntype = "sqlite"\npath = "{d.store.path}"\n'
    principals = "".join(
        f'[principals.{name}]\ntoken_sha256 = "{hash_token("tok-" + name)}"\nagent_id = "{name}"\npipelines = ["{PIPE}"]\n'
        + ('capabilities = ["verify"]\n' if name == "rita" else "") for name in ("alice", "bob", "rita"))
    folder = d.project / ".ncp"
    folder.mkdir(exist_ok=True)
    (folder / "config.toml").write_text(
        f'{store}[tools]\nprofile = "{profile}"\n[memoization]\nenabled = true\nallow_unverified = true\n'
        f'[knowledge]\nenabled = {str(enabled).lower()}\nsidecar = "state.db"\nprincipal_scope = "team"\n'
        f'principal = "alice"\n{knowledge or "access_policy = " + chr(34) + "none" + chr(34)}\n{principals}{extra}')
    return load_config(cwd=d.project)


class Server:
    """The tools of a stdio server, or of an HTTP server for one authenticated principal."""

    def __init__(self, d: Any) -> None:
        self.config = load_config(cwd=d.project)
        self.store = create_store(self.config)
        self.tools = {str(t["name"]) for t in server.tools_for_config(self.config)}
        self.handlers = server.handlers_for_tools(
            server.make_handlers(self.store, config=self.config), server.tools_for_config(self.config))

    async def __call__(self, tool: str, **args: Any) -> Any:
        return await anyio.to_thread.run_sync(self.handlers[tool], args)

    async def context(self, **args: Any) -> dict[str, Any]:
        return await self("ncp_get_context", **{**ASK, "k": 4, "diversity_limit": 9, **args})

    async def post(self, turn_id: str, **args: Any) -> dict[str, Any]:
        return await self("ncp_post_turn", **{
            **ASK, "turn_id": turn_id, "result_summary": f"RESULT of {turn_id}", "ack_whisper_ids": [],
            "retrieved_chunk_ids": [], **args})


def _cli(d: Any, *args: str, stdin: str | None = None) -> tuple[int, Any]:
    result = CliRunner().invoke(main, ["knowledge", args[0], "--cwd", str(d.project), *args[1:]], input=stdin)
    try:
        return result.exit_code, json.loads(result.stdout)
    except ValueError:
        return result.exit_code, result.output


async def _python(d: Any, name: str, report: Any, *args: Any, **kwargs: Any) -> Any:
    """The same report through a guard on the deployment's own store, async-native where it is one."""
    config = load_config(cwd=d.project)
    if d.is_async:
        guard: Any = AsyncVisibility(
            d.state.path, store=d.store, project=d.project, directory=knowledge_directory(config), config=config,
        ).guard(d.scope(name))
        return {"available": True, **await guard.call(report, *args, **kwargs)}
    guard = KnowledgeService(config, d.store).guard(PIPE, name)
    return await anyio.to_thread.run_sync(partial(service.answer, partial(report, *args, guard=guard, **kwargs)))


async def _knowledge(d: Any) -> None:
    _bind(d)
    await d.write("secret", "kafka partitions are SECRET 250", conditions=["key:kafka.partitions"])
    await d.write("open", "kafka partitions need OPENLY known brokers", conditions=["key:kafka.brokers"])


def _timeless(value: Any) -> Any:
    """Without the moment of each reading, and the ages that follow from it."""
    if isinstance(value, dict):
        return {k: _timeless(v) for k, v in value.items() if k not in ("as_of", "checked_at", "age_seconds")}
    return [_timeless(v) for v in value] if isinstance(value, list) else value


# -- one service, three interfaces ------------------------------------------


@pytest.mark.parametrize("name", ["alice", "rita"])
def test_python_cli_and_mcp_give_the_same_answers(deployment, kind, name) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            await _knowledge(d)
            await d.do("alice", "register", "size", [Assumption("s", "secret")], d.clock.now() + 3600)
            mcp = Server(d)
            requirements = d.project / "requirements.json"
            requirements.write_text(json.dumps(REQUIREMENTS))

            async def reports() -> dict[str, Any]:
                out = {}
                token = server._CURRENT_PRINCIPAL.set(mcp_principal(mcp, name))
                try:
                    for key, fn, args, cli, tool_args in (
                        ("status", service.status, (), ["--task", "size"], {"task_id": "size"}),
                        ("coverage", service.coverage, (REQUIREMENTS,), ["--requirements", str(requirements)],
                         {"requirements": REQUIREMENTS}),
                        ("debt", service.debt, (), ["--limit", "5"], {"limit": 5}),
                    ):
                        options = {} if key == "coverage" else tool_args
                        python = await _python(d, name, fn, *args, **options)
                        code, printed = await anyio.to_thread.run_sync(
                            partial(_cli, d, key, "--pipeline", PIPE, "--principal", name, *cli))
                        tool = await mcp(f"ncp_knowledge_{key}", pipeline_id=PIPE, **tool_args)
                        assert code == 0, printed
                        assert _timeless(python) == _timeless(printed) == _timeless(json.loads(json.dumps(tool)))
                        assert list(python) == list(printed) == list(tool)
                        out[key] = _timeless(tool)
                finally:
                    server._CURRENT_PRINCIPAL.reset(token)
                return out

            before = await reports()
            assert before["status"]["complete"] and before["coverage"]["counts"]["missing"] == 1
            assert before["status"]["requires_revalidation"] is (name == "rita"), "a contract is its owner's"
            await d.quarantine("secret")
            held = await reports()
            assert held["coverage"]["counts"]["missing"] == 2
            assert "secret" not in json.dumps(held["coverage"])
            if name == "rita":
                assert held["status"]["open_holds"] == 1
                assert [i["cause_id"] for i in held["debt"]["issues"] if "hold" in i["category"]] == ["secret"]
            else:
                assert held["status"]["requires_revalidation"] and "open_holds" not in held["status"]
                assert "secret" not in json.dumps(held["debt"])

    anyio.run(main)


def mcp_principal(mcp: Server, name: str) -> Any:
    from ncp.principals import load_principals

    registry = load_principals(mcp.config.principals_config)
    return next(p for p in registry.principals if p.name == name)


def test_reports_are_bounded_and_check_their_input(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _configure(d)
            await _knowledge(d)
            many = [{"key": f"key.{n:03}", "description": "x" * 400} for n in range(100)]
            found = await _python(d, "alice", service.coverage, many)
            assert found["truncated"] and len(json.dumps(found)) <= MAX_BYTES + 100 and found["counts"]["missing"] == 100
            keys = [r["key"] for r in found["requirements"]]
            assert keys == sorted(keys) and keys
            mcp = Server(d)
            for bad in ([], many + many[:1], "key", [1], [{"key": "a", "nonsense": 1}], [{}], None):
                with pytest.raises(ValueError):
                    await mcp("ncp_knowledge_coverage", pipeline_id=PIPE, requirements=bad)
            for limit in (0, 101, "5", True, 1.5):
                with pytest.raises(ValueError):
                    await mcp("ncp_knowledge_debt", pipeline_id=PIPE, limit=limit)
            for pipeline in (None, "", "with space", 7):
                with pytest.raises(ValueError):
                    await mcp("ncp_knowledge_status", pipeline_id=pipeline)
            assert (await mcp("ncp_knowledge_status", pipeline_id="elsewhere")) == {
                "available": False, "error": "access_denied"}
            assert (await anyio.to_thread.run_sync(partial(
                _cli, d, "coverage", "--pipeline", PIPE, "--requirements", "-", stdin="no json")))[0] == 2
            assert (await anyio.to_thread.run_sync(partial(_cli, d, "debt", "--pipeline", PIPE, "--limit", "0")))[0] == 2

    anyio.run(main)


# -- switched off, half configured, unavailable ------------------------------


def test_off_by_default(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            plain = load_config(cwd=d.project)
            _configure(d, enabled=False)
            off = load_config(cwd=d.project)
            assert not plain.knowledge.enabled and not off.knowledge.enabled
            for profile in ("minimal", "core", "standard", "full"):
                for config in (plain, off):
                    config.values["tools"] = {**config.values.get("tools", {}), "profile": profile}
                    config.values["memoization"] = {"enabled": True}
                assert server.tools_for_config(plain) == server.tools_for_config(off)
                assert not any("knowledge" in str(t["name"]) for t in server.tools_for_config(off))
            assert not any("knowledge" in name for name in server.make_handlers(d.store, config=off))
            assert not any("knowledge" in str(t["name"]) for t in server.MCP_TOOLS)
            code, out = await anyio.to_thread.run_sync(partial(_cli, d, "status", "--pipeline", PIPE))
            assert code == 2 and "not enabled" in out

    anyio.run(main)


def test_profiles_select_the_tools(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            for profile in ("minimal", "core", "standard", "full"):
                _configure(d, profile=profile, extra="[tasks]\nenabled = true\n[ontology]\nenabled = true\n")
                tools = Server(d).tools
                assert (server.KNOWLEDGE_TOOL_NAMES <= tools) is (profile in ("standard", "full"))
                assert tools <= server.PROTECTED_TOOL_NAMES | server.KNOWLEDGE_TOOL_NAMES
                assert "ncp_get_context" in tools
            tools_list = server.tools_for_config(load_config(cwd=d.project))
            minimal = {str(t["name"]) for t in server.narrow_tools(tools_list, profile="minimal")}
            assert minimal == {str(t["name"]) for t in server.narrow_tools(server.MCP_TOOLS, profile="minimal")}
            assert server.KNOWLEDGE_TOOL_NAMES <= {
                str(t["name"]) for t in server.narrow_tools(tools_list, profile="standard")}

    anyio.run(main)


def test_a_half_configured_project_does_not_start(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            with pytest.raises(ValueError):
                _configure(d, knowledge="nonsense = 1")
            with pytest.raises(ValueError):
                _configure(d, knowledge="# no access_policy")
            _configure(d)
            path = d.project / ".ncp" / "config.toml"
            path.write_text(path.read_text().split("[principals.alice]")[0])
            with pytest.raises(InvalidInput):
                Server(d)
            with pytest.raises(ValueError, match="read guard"):
                Assembler(store=d.store, config=load_config(cwd=d.project))

    anyio.run(main)


def test_unavailable_until_the_right_sidecar_is_back(deployment, kind, tmp_path: Path) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            mcp = Server(d)

            async def refused() -> None:
                assert await mcp("ncp_knowledge_status", pipeline_id=PIPE) == UNAVAILABLE
                assert await mcp("ncp_knowledge_debt", pipeline_id=PIPE) == UNAVAILABLE
                assert await mcp("ncp_knowledge_coverage", pipeline_id=PIPE, requirements=REQUIREMENTS) == UNAVAILABLE
                code, out = await anyio.to_thread.run_sync(partial(_cli, d, "status", "--pipeline", PIPE))
                assert (code, out) == (1, UNAVAILABLE)
                for call in (mcp.context(), mcp("ncp_fetch", query="kafka", pipeline_id=PIPE, agent_id="alice"),
                             mcp("ncp_recall", query="kafka", pipeline_id=PIPE)):
                    with pytest.raises(ValueError, match="^visibility_unavailable$"):
                        await call

            await d.write("secret", "kafka partitions are SECRET 250")
            await refused()  # there, but bound to nothing
            _bind(d)
            assert "SECRET" in (await mcp.context())["context"]
            await d.quarantine("secret")

            away = tmp_path / "away.db"
            os.replace(d.state.path, away)
            await refused()
            assert not d.state.path.exists(), "no empty sidecar takes its place"
            d.state.path.write_bytes(b"not a database")
            d.state.path.chmod(0o600)
            await refused()
            os.replace(away, d.state.path)
            assert (await mcp("ncp_knowledge_status", pipeline_id=PIPE))["available"]
            assert "SECRET" not in (await mcp.context())["context"]

    anyio.run(main)


def test_access_changes_apply_to_a_running_server(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            policy = d.project / "access.toml"
            policy.write_text("[alice]\n[bob]\n[rita]\n")
            _configure(d, knowledge='access_policy = "access.toml"')
            await _knowledge(d)
            mcp = Server(d)
            assert "SECRET" in (await mcp.context())["context"]
            policy.write_text("[alice]\nmin_trust = 0.99\n[bob]\n[rita]\n")
            assert "SECRET" not in (await mcp.context())["context"]
            policy.write_text("[alice]\nmin_trust = 0.1\n[bob]\n")
            with pytest.raises(ValueError, match="^access_denied$"):
                await mcp.context()
            policy.write_text("[alice]\nmin_trust = 0.1\n[bob]\n[rita]\n")
            assert "SECRET" in (await mcp.context())["context"]

    anyio.run(main)


def test_bind_command(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _configure(d)
            os.remove(d.state.path)

            async def bind(*args: str) -> tuple[int, Any]:
                return await anyio.to_thread.run_sync(partial(_cli, d, "bind", "--pipeline", PIPE, *args))

            assert (await bind("--principal", "rita"))[0] == 1 and not d.state.path.exists()
            assert (await bind("--principal", "rita", "--create"))[0] == 0
            assert "already" in (await bind("--principal", "rita"))[1]
            assert (await bind("--principal", "rita", "--create"))[0] == 1
            assert (await bind("--principal", "alice", "--replace"))[0] == 1, "needs a reviewer"
            assert (await Server(d)("ncp_knowledge_status", pipeline_id=PIPE))["available"]

    anyio.run(main)


# -- the existing endpoints --------------------------------------------------


def test_existing_tools_agree_about_a_hold(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            await _knowledge(d)
            await d.write("copy", "kafka partitions COPYOF secret", conditions=["key:kafka.partitions"])
            await _merge(d, "copy", "secret")
            mcp = Server(d)
            asked = 0

            async def everything() -> str:
                nonlocal asked
                asked += 1
                shown = [
                    await mcp.context(),
                    await mcp("ncp_fetch", query="kafka partitions", k=4, pipeline_id=PIPE, agent_id="alice",
                              session_id=f"s{asked}"),
                    await mcp("ncp_recall", query="kafka partitions", k=8, pipeline_id=PIPE),
                    await mcp("ncp_lookup_memo", task="t", context="c", pipeline_id=PIPE),
                    await mcp("ncp_knowledge_coverage", pipeline_id=PIPE, requirements=REQUIREMENTS),
                ]
                return json.dumps(shown)

            await mcp.context()
            assert (await mcp("ncp_record_memo", task="t", context="c", pipeline_id=PIPE,
                              result_summary="MEMOIZED"))["recorded"]
            free = await everything()
            assert "SECRET" in free and "MEMOIZED" in free and "secret" in free
            revision = await d.quarantine("secret")
            for _ in range(2):
                held = await everything()
                assert not any(word in held for word in ("SECRET", "MEMOIZED", "COPYOF", '"secret"', "chunk:secret"))
                assert "OPENLY" in held
            await d.release("secret", revision)
            assert "SECRET" in await everything()

    anyio.run(main)


def test_a_turn_rests_on_all_the_server_showed(deployment, kind) -> None:
    """Also if the caller names nothing, or something else."""
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            await _knowledge(d)
            mcp = Server(d)

            async def shown(turn_id: str, on: Server | None = None) -> bool:
                context = (await (on or mcp).context(recent=[f"r:sub/{turn_id}"], k=4))["context"]
                await (on or mcp).post("discard")
                return f"RESULT of {turn_id}" in context

            await mcp.context()
            await mcp.post("t1")
            sources = await d.raw("get_turn_sources", ["t1"])
            assert set(sources["t1"]) == {"open", "secret"}
            assert await shown("t1")

            await mcp.post("nothing_read")
            assert not await shown("nothing_read"), "what it rests on is not known"

            # Shown by a fetch only, after a context without it.
            await mcp.context(k=1)
            await mcp("ncp_fetch", query="SECRET 250 kafka partitions", k=4, pipeline_id=PIPE, agent_id="alice")
            await mcp.post("fetched")
            assert "secret" in (await d.raw("get_turn_sources", ["fetched"]))["fetched"]

            # A server that did not show the context does not pretend to know it.
            await mcp.context()
            other = Server(d)
            await other("ncp_fetch", query="kafka", pipeline_id=PIPE, agent_id="alice")
            await other.post("restarted", retrieved_chunk_ids=["open"])
            assert not await shown("restarted", other)

            await d.quarantine("secret")
            assert not await shown("t1") and not await shown("fetched")

    anyio.run(main)


def test_memos_over_mcp(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            await _knowledge(d)
            mcp = Server(d)
            key = {"task": "t", "context": "c", "pipeline_id": PIPE}
            assert await mcp("ncp_record_memo", **key, result_summary="x") | {"signature": ""} == {
                "recorded": False, "signature": "", "reason": "sources_unknown"}
            assert not (await mcp("ncp_record_memo", **key, result_summary="x", chunk_ids=["open"]))["recorded"], (
                "one source is named, but not known to be all")
            await mcp.context()
            await mcp.post("t1")
            recorded = await mcp("ncp_record_memo", **key, result_summary="MEMO")
            assert recorded["recorded"], "about the turn just posted"
            by_signature = await mcp("ncp_lookup_memo", signature=recorded["signature"], pipeline_id=PIPE)
            assert by_signature["found"] and (await mcp("ncp_lookup_memo", **key))["found"]
            assert (await mcp("ncp_verify_memo", **key, outcome=1.0))["verified"]

            token = server._CURRENT_PRINCIPAL.set(mcp_principal(mcp, "bob"))
            try:
                assert not (await mcp("ncp_lookup_memo", **key))["found"], "somebody else's"
                assert not (await mcp("ncp_verify_memo", **key))["verified"]
            finally:
                server._CURRENT_PRINCIPAL.reset(token)

            await d.write("secret", "kafka partitions are CORRECTED 500", conditions=["key:kafka.partitions"])
            assert not (await mcp("ncp_lookup_memo", **key))["found"], "made from the old text"

    anyio.run(main)


def test_waiting_for_whispers_does_not_announce_hidden_ones(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            await _knowledge(d)
            mcp = Server(d)
            for ref in ("secret", "open"):
                await mcp("ncp_emit_whisper", **{"from": "bob"}, target="alice", type="nudge", payload=f"about {ref}",
                          confidence=0.9, pipeline_id=PIPE, ref=ref)

            async def waiting() -> int:
                found = await mcp("ncp_wait_whispers", agent_id="alice", pipeline_id=PIPE, timeout_seconds=0)
                return len(found["whispers"])

            assert await waiting() == 2
            revision = await d.quarantine("secret")
            assert await waiting() == 1
            context = await mcp.context()
            assert "about secret" not in context["context"] and len(context["pending_whisper_ids"]) == 1
            await d.release("secret", revision)
            assert await waiting() == 2

    anyio.run(main)


def test_a_caller_cannot_be_somebody_else(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _configure(d)
            await _knowledge(d)
            mcp = Server(d)
            for fields in ({"agent_id": "bob"}, {"pipeline_id": "elsewhere"}, {"pipeline_id": None}):
                with pytest.raises(ValueError):
                    await mcp.context(**fields)
                with pytest.raises(ValueError):
                    await mcp.post("t", **fields)
            await d.quarantine("secret")
            with pytest.raises(ValueError, match="not a stored chunk"):
                await mcp.post("t", result_ref="secret", result_summary="s")
            written = await mcp("ncp_write_memory", content="secret was wrong", src="agent_inferred", layer="semantic",
                                written_by="alice", pipeline_id=PIPE, supersedes="secret")
            assert written["written"] and "secret" not in json.dumps(written)
            assert "superseded" not in written, "whether the named chunk exists"
            large = await mcp.post("large", result_full="y" * 30000)
            assert "raw_ref" not in large, "no unguarded copy of a long answer"

    anyio.run(main)


def test_http_routes_and_principals(deployment) -> None:
    import threading

    import httpx

    async def main() -> None:
        async with deployment() as d:
            _configure(d, extra='[principals.admin]\ntoken_sha256 = "%s"\nagent_id = "admin"\ncapabilities = ["admin", "verify"]\n'
                                % hash_token("tok-admin"))
            await _knowledge(d)
            await d.quarantine("secret")
            http = server.create_http_server(port=0, cwd=d.project)
            thread = threading.Thread(target=http.serve_forever, daemon=True)
            thread.start()
            try:
                def call(token: str | None, tool: str, **args: Any) -> Any:
                    headers = {} if token is None else {"Authorization": f"Bearer {token}"}
                    return httpx.post(f"http://127.0.0.1:{http.server_port}/mcp", headers=headers, timeout=20, json={
                        "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool, "arguments": args}})

                def everything() -> None:
                    assert call(None, "ncp_knowledge_status", pipeline_id=PIPE).status_code == 401
                    for name, holds in (("alice", False), ("rita", True), ("admin", True)):
                        text = call(f"tok-{name}", "ncp_knowledge_status", pipeline_id=PIPE).text
                        assert "unresolved_impacts" in text and ("open_holds" in text) is holds, name
                    assert "error" in call("tok-alice", "ncp_knowledge_status", pipeline_id="elsewhere").json()
                    text = call("tok-alice", "ncp_get_context", **ASK).text
                    assert "OPENLY" in text and "SECRET" not in text
                    for path in ("/api/overview", "/api/chunks", "/api/turns"):
                        got = httpx.get(f"http://127.0.0.1:{http.server_port}{path}",
                                        headers={"Authorization": "Bearer tok-admin"})
                        assert got.status_code == 404, path

                await anyio.to_thread.run_sync(everything)
            finally:
                http.shutdown()
                http.server_close()

    anyio.run(main)


# -- an unfinished walk --------------------------------------------------------


def test_an_unfinished_walk_is_reported_until_it_is_resumed(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            await _knowledge(d)
            await d.do("alice", "add_dependency", "secret", "open", required=True, justification="uses it")
            for n in range(4):
                await d.write(f"dep{n}", f"dep {n}")
                await d.do("alice", "add_dependency", "open", f"dep{n}", required=True, justification="uses it")
            await d.do("alice", "register", "size", [Assumption("s", "secret")], d.clock.now() + 3600)
            old = (await d.do("alice", "source", "secret")).revision
            await d.write("secret", "kafka partitions are 500", conditions=["key:kafka.partitions"])
            new = (await d.do("alice", "source", "secret")).revision
            await d.do("alice", "ingest", "change-1", "secret", old, new, limits=WalkLimits(max_nodes=1))
            mcp = Server(d)
            status = await mcp("ncp_knowledge_status", pipeline_id=PIPE, task_id="size")
            assert not status["complete"] and status["requires_revalidation"]
            assert not (await mcp("ncp_knowledge_debt", pipeline_id=PIPE))["complete"]
            await d.do("alice", "resume", "change-1")
            status = await mcp("ncp_knowledge_status", pipeline_id=PIPE, task_id="size")
            assert status["complete"] and status["requires_revalidation"] and status["unresolved_impacts"] >= 1

    anyio.run(main)


def test_every_report_is_limited_to_the_callers_pipelines() -> None:
    from ncp.principals import PIPELINE_SCOPED_TOOLS

    assert server.KNOWLEDGE_TOOL_NAMES <= PIPELINE_SCOPED_TOOLS
    for tool in server.KNOWLEDGE_MCP_TOOLS:
        assert "pipeline_id" in tool["inputSchema"]["required"]  # type: ignore[index]


def test_nothing_runs_on_import() -> None:
    import subprocess
    import sys

    code = ("import threading, sys, ncp.mcp.server, ncp.api, ncp.cli\n"
            "assert threading.active_count() == 1\n"
            "assert not [m for m in sys.modules if m.startswith(('ncp.integration', 'ncp.consistency'))]\n"
            "import ncp.integration, ncp.mcp.knowledge\n"
            "assert threading.active_count() == 1\n")
    subprocess.run([sys.executable, "-c", code], check=True, timeout=60)

