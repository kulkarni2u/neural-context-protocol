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
from ncp.consistency.sources import revision_token
from ncp.integration import AsyncVisibility, KnowledgeService, service
from ncp.integration.service import MAX_BYTES, knowledge_directory
from ncp.principals import AuthorizationError, hash_token
from ncp.stores.factory import create_store
from ncp.types import TaskRecord

from test_reads import _store
from test_visibility import PIPE, _bind, _merge

# Not imported from conftest: tests/consistency has one of that name too.
DSN, REDIS_URL = os.getenv("NCP_PGVECTOR_DSN"), os.getenv("NCP_REDIS_URL")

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
        self.contexts: list[str] = []

    async def __call__(self, tool: str, **args: Any) -> Any:
        found = await anyio.to_thread.run_sync(self.handlers[tool], args)
        if isinstance(found, dict) and "context_id" in found:
            self.contexts.append(found["context_id"])
        return found

    async def context(self, **args: Any) -> dict[str, Any]:
        return await self("ncp_get_context", **{**ASK, "k": 4, "diversity_limit": 9, **args})

    async def post(self, turn_id: str, **args: Any) -> dict[str, Any]:
        """A turn that names the contexts since the last one, like a host that follows the tool description."""
        named, self.contexts = self.contexts, []
        return await self("ncp_post_turn", **{
            **ASK, "turn_id": turn_id, "result_summary": f"RESULT of {turn_id}", "ack_whisper_ids": [],
            "retrieved_chunk_ids": [], "context_ids": named, **args})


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
            await mcp.post("t1")
            assert (await mcp("ncp_record_memo", task="t", context="c", pipeline_id=PIPE, turn_id="t1",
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
            assert "secret" not in (await mcp.context(k=1, task="brokers"))["retrieved_chunk_ids"]
            await mcp("ncp_fetch", query="SECRET 250 kafka partitions", k=4, pipeline_id=PIPE, agent_id="alice")
            await mcp.post("fetched")
            assert "secret" in (await d.raw("get_turn_sources", ["fetched"]))["fetched"]

            # A server that did not show the context does not pretend to know it.
            await mcp.context()
            other = Server(d)
            await other.context()
            before_and_after = [*mcp.contexts, *other.contexts]
            assert not (await other.post("restarted", context_ids=before_and_after))["sources_recorded"]
            assert not await shown("restarted", other)
            assert not (await other.post("unnamed", context_ids=None, retrieved_chunk_ids=["open"]))["sources_recorded"]
            with pytest.raises(ValueError):
                await other.post("t", context_ids="ctx_1")

            await d.quarantine("secret")
            assert not await shown("t1") and not await shown("fetched")

    anyio.run(main)


def test_overlapping_turns_keep_their_own_sources(deployment, kind) -> None:
    """Two workers of one principal: neither loses what it was shown when the other posts."""
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            await _knowledge(d)
            mcp = Server(d)

            async def rests_on(turn_id: str, *context_ids: str) -> set[str]:
                assert (await mcp.post(turn_id, context_ids=list(context_ids)))["sources_recorded"]
                return set((await d.raw("get_turn_sources", [turn_id]))[turn_id])

            await mcp.context()
            await mcp.post("earlier")
            only_open = {"k": 1, "task": "brokers", "recent": []}
            # Shown to the first worker through an earlier turn, not as a chunk.
            first = await mcp.context(**{**only_open, "k": 2, "recent": ["r:sub/earlier"]})
            assert "RESULT of earlier" in first["context"] and "secret" not in first["retrieved_chunk_ids"]
            second = await mcp.context(**only_open)
            assert "secret" in await rests_on("by_second", second["context_id"])
            third = await mcp.context(**only_open)
            assert "secret" in await rests_on("by_first", first["context_id"])
            assert await rests_on("by_third", third["context_id"]) == {"open"}, "nothing else is open any more"
            # Still in the caller's transcript, so it names it again.
            fourth = await mcp.context(**only_open)
            assert "secret" in await rests_on("by_fourth", first["context_id"], fourth["context_id"])

            # Shown between two turns: belongs to the next one.
            await mcp("ncp_recall", query="kafka partitions SECRET 250", k=8, pipeline_id=PIPE)
            fifth = await mcp.context(**only_open)
            assert "secret" in await rests_on("by_fifth", fifth["context_id"])

            # A delta would leave out what earlier contexts showed.
            await mcp.context(session_id="s", recent=[])
            again = await mcp.context(session_id="s", recent=[], delta=True)
            assert "seen:1" not in again["context"] and again["telemetry"]["delta"]["reason"] == "protected_mode"

    anyio.run(main)


def test_what_was_fetched_between_turns_is_not_lost(deployment, kind) -> None:
    """Whether another turn of the principal is open, and whether it posts first (review of #89)."""
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            await _knowledge(d)
            mcp = Server(d)
            only_open = {"k": 1, "task": "brokers", "recent": []}
            reads = {
                "ncp_fetch": {"query": "partitions SECRET", "k": 4, "agent_id": "alice"},
                "ncp_recall": {"query": "kafka partitions SECRET 250", "k": 8},
            }
            for tool, args in reads.items():
                other = await mcp.context(**only_open)
                fetched = await mcp(tool, pipeline_id=PIPE, **args)
                assert "SECRET 250" in fetched["result"]
                for turn_id, context in (("other", other), ("ours", None), ("named", fetched), ("after", None)):
                    context = context or await mcp.context(**only_open)
                    name = f"{turn_id}_{tool}"
                    assert (await mcp.post(name, context_ids=[context["context_id"]]))["sources_recorded"]
                    rests_on = (await d.raw("get_turn_sources", [name]))[name].keys()
                    assert ("secret" in rests_on) == (turn_id != "after"), name

            # The turn that returns a stored chunk as its result rests on that chunk; later ones do not.
            shown = await mcp.context(**only_open)
            named = [shown["context_id"]]
            await mcp.post("by_ref", result_ref="secret", context_ids=named)
            await mcp.post("after_ref", context_ids=named)
            sources = await d.raw("get_turn_sources", ["by_ref", "after_ref"])
            assert "secret" in sources["by_ref"] and "secret" not in sources["after_ref"]

    anyio.run(main)


def test_a_turn_that_names_what_it_may_not_read_is_not_shown(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _configure(d)
            await _knowledge(d)
            mcp = Server(d)
            shown = await mcp.context(k=1, task="brokers")
            await d.quarantine("secret")
            posted = await mcp.post("t1", retrieved_chunk_ids=[*shown["retrieved_chunk_ids"], "secret"])
            assert posted["posted"] and not posted["sources_recorded"]
            with d.store._connect() as connection:
                linked = {row[0] for row in connection.execute(
                    "SELECT chunk_id FROM turn_chunks WHERE turn_id = 't1' AND relation = 'retrieved'")}
            assert linked == {"open"}, "an outcome of this turn must not credit what it could not read"
            shown_again = await mcp.context(recent=["r:sub/t1"])
            assert "RESULT of t1" not in shown_again["context"]

    anyio.run(main)


def test_forgotten_contexts_do_not_count(monkeypatch) -> None:
    import ncp.mcp.knowledge as knowledge

    class Guard:
        class scope:  # noqa: N801
            principal, pipeline_id = "alice", PIPE

    guard: Any = Guard()
    reads = knowledge.ProtectedReads(None, lambda: None)  # type: ignore[arg-type]
    now = [1000.0]
    monkeypatch.setattr(knowledge.time, "monotonic", lambda: now[0])
    for n in range(knowledge._MAX_CONTEXTS + 1):
        reads.show_context(guard, f"c{n}", {f"x{n}": "1"})
    assert reads.take(guard, ["c0"]) is None, "too long ago to be known"
    assert len(reads.take(guard, ["c1"]) or {}) == knowledge._MAX_CONTEXTS + 1, "but what it showed still counts"
    reads.show_context(guard, "broken", {"y": "1"})
    reads.show_context(guard, "broken", None)
    assert reads.take(guard, ["c2"]) is None, "one open context could not be tracked"
    now[0] += knowledge._CONTEXT_SECONDS + 1
    assert reads.take(guard, ["c3"]) is None
    fetched = reads.show(guard, {"x": "1"})
    reads.show_context(guard, "new", {"z": "1"})
    assert reads.take(guard, ["new"]) == {"x": "1", "z": "1"}, "nothing from before"
    assert reads.take(guard, ["new"]) == {"x": "1", "z": "1"}, "nobody named the fetch, so it is still open"
    assert reads.take(guard, ["new", fetched]) == {"x": "1", "z": "1"}
    assert reads.take(guard, ["new"]) == {"z": "1"}, "now it belongs to a turn"

    # What had to make room is not lost, and what belongs to a turn already goes first.
    reads.show(guard, {"unnamed": "1"})
    for n in range(knowledge._MAX_CONTEXTS - 4):
        reads.show(guard, {f"y{n}": "1"})
    reads.show_context(guard, "last", {"z": "1"})
    assert reads.take(guard, ["new"]) is not None and reads.take(guard, [fetched]) is not None
    reads.show_context(guard, "one more", {"z": "1"})
    assert reads.take(guard, [fetched]) is None
    for n in range(5):
        reads.show(guard, {f"more{n}": "1"})
    assert {"unnamed", "y0", "z"} <= (reads.take(guard, ["last"]) or {}).keys()
    now[0] += knowledge._CONTEXT_SECONDS + 1
    reads.show_context(guard, "later", {"z": "1"})
    assert reads.take(guard, ["later"]) == {"z": "1"}
    now[0] += knowledge._CONTEXT_SECONDS + 1
    old, posted = reads.show(guard, {"old": "1"}), reads.show(guard, {"posted": "1"})
    assert reads.take(guard, [posted])
    for n in range(knowledge._MAX_CONTEXTS - 1):
        reads.show(guard, {"z": "1"})
    assert reads.take(guard, [posted]) is None and reads.take(guard, [old]) is not None

    # Two versions of one chunk, whichever is found first and however long ago the other was shown.
    for between in (0, knowledge._MAX_CONTEXTS):
        now[0] += knowledge._CONTEXT_SECONDS + 1
        reads.show(guard, {"x": "1"})
        for n in range(between):
            reads.show(guard, {"z": "1"})
        assert reads.take(guard, [reads.show(guard, {"x": "2"})]) is None


def test_memos_over_mcp(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            await _knowledge(d)
            mcp = Server(d)
            key = {"task": "t", "context": "c", "pipeline_id": PIPE}
            refused = {"recorded": False, "signature": "", "reason": "sources_unknown"}
            only_open = {"k": 1, "task": "brokers", "recent": []}
            await mcp.context()
            await mcp.post("t1")
            await mcp.context(**only_open)
            await mcp.post("t2")
            await mcp.post("hidden")
            for named in ({}, {"turn_id": "unknown"}, {"turn_id": "hidden"}, {"chunk_ids": ["open"]}):
                assert await mcp("ncp_record_memo", **key, result_summary="x", **named) | {"signature": ""} == refused
            # About the first of two turns, although another one was posted since.
            recorded = await mcp("ncp_record_memo", **key, result_summary="MEMO", turn_id="t1")
            assert recorded["recorded"]
            by_signature = await mcp("ncp_lookup_memo", signature=recorded["signature"], pipeline_id=PIPE)
            assert by_signature["found"] and by_signature["memo"]["signature"] == recorded["signature"]
            assert (await mcp("ncp_lookup_memo", **key))["found"]
            with pytest.raises(AuthorizationError, match="verify"):
                await mcp("ncp_verify_memo", **key, outcome=1.0, version=recorded["version"])

            for name in ("bob", "rita"):
                token = server._CURRENT_PRINCIPAL.set(mcp_principal(mcp, name))
                try:
                    assert not (await mcp("ncp_lookup_memo", **key))["found"], "somebody else's"
                    assert await mcp("ncp_record_memo", **key, result_summary="x", turn_id="t1") | {
                        "signature": ""} == refused
                    if name == "rita":
                        assert not (await mcp("ncp_verify_memo", **key, version=recorded["version"]))["verified"]
                        with pytest.raises(ValueError, match="version"):
                            await mcp("ncp_verify_memo", **key)
                finally:
                    server._CURRENT_PRINCIPAL.reset(token)

            await d.write("secret", "kafka partitions are CORRECTED 500", conditions=["key:kafka.partitions"])
            assert not (await mcp("ncp_lookup_memo", **key))["found"], "made from the old text"

    anyio.run(main)


CORRECTED = {"content": "kafka partitions are CORRECTED 500", "conditions": ["key:kafka.partitions"]}


@pytest.mark.parametrize("unverified", [True, False])
def test_a_memo_is_replaced_as_a_whole_or_not_at_all(deployment, kind, monkeypatch, unverified) -> None:
    """The old answer never passes with the sources of the new one (review finding P3C-01)."""
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            await _knowledge(d)
            mcp = Server(d)
            mcp.config.values["memoization"]["allow_unverified"] = unverified
            rita = {"agent_id": "rita"}
            key = {"task": "t", "context": "c", "pipeline_id": PIPE}
            real_write, real_read = mcp.store.record_memo, mcp.store.peek_memo

            async def look() -> str | None:
                found = await mcp("ncp_lookup_memo", **key)
                assert "@" not in json.dumps(found), "sources are plain ids for the caller"
                return found["memo"]["result_summary"] if found["found"] else None

            versions: dict[str, str] = {}

            async def record(text: str, turn_id: str) -> None:
                recorded = await mcp("ncp_record_memo", **key, result_summary=text, turn_id=turn_id)
                assert recorded["recorded"]
                versions[turn_id] = recorded["version"]

            async def verify(turn_id: str) -> bool:
                return (await mcp("ncp_verify_memo", **key, outcome=1.0, version=versions[turn_id]))["verified"]

            async def reviewed(turn_id: str) -> None:
                if not unverified:
                    assert await look() is None, "not before it was verified"
                    for other in versions.keys() - {turn_id}:
                        assert not await verify(other), "checked another answer, or one from other sources"
                    assert await look() is None
                    assert await verify(turn_id)

            token = server._CURRENT_PRINCIPAL.set(mcp_principal(mcp, "rita"))  # she may verify her own
            try:
                await mcp.context(**rita)
                await mcp.post("v1", **rita)
                await record("ANSWER 250", "v1")
                await reviewed("v1")
                assert await look() == "ANSWER 250"
                await mcp.context(**rita)
                await mcp.post("read_it", **rita)  # what a lookup showed belongs to the next turn
                await d.write("secret", **CORRECTED)
                assert await look() is None
                await mcp.context(**rita)
                await mcp.post("v2", **rita)

                def lost(*args: Any, **kwargs: Any) -> Any:
                    raise RuntimeError("the store went away")

                monkeypatch.setattr(mcp.store, "record_memo", lost)
                with pytest.raises(RuntimeError):
                    await record("ANSWER 500", "v2")
                monkeypatch.setattr(mcp.store, "record_memo", real_write)
                assert await look() is None, "the failed write changed nothing for the old answer"

                # A lookup that has read the old memo when the new one is stored.
                def slow(signature: str) -> Any:
                    memo = real_read(signature)
                    monkeypatch.setattr(mcp.store, "peek_memo", real_read)
                    anyio.from_thread.run(record, "ANSWER 500", "v2")
                    return memo

                monkeypatch.setattr(mcp.store, "peek_memo", slow)
                assert await look() is None, "the old answer, read before, with the new sources, read after"
                await reviewed("v2")
                assert await look() == "ANSWER 500"
                # The same answer again keeps its review; the same words from another revision do not.
                await record("ANSWER 500", "v2")
                assert await look() == "ANSWER 500"
                await mcp.context(**rita)
                await mcp.post("read_that", **rita)
                await d.write("secret", "kafka partitions are STILL 500", conditions=["key:kafka.partitions"])
                await mcp.context(**rita)
                await mcp.post("v3", **rita)
                await record("ANSWER 500", "v3")
                await reviewed("v3")
                assert await look() == "ANSWER 500"
            finally:
                server._CURRENT_PRINCIPAL.reset(token)

    anyio.run(main)


def test_every_store_keeps_a_memo_and_its_sources_together(deployment, kind, monkeypatch) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            await _knowledge(d)
            versions: dict[str, str] = {}
            write, read = ("async_record_memo", "async_peek_memo") if d.is_async else ("record_memo", "peek_memo")
            real_write, real_read = getattr(d.store, write), getattr(d.store, read)

            async def revision() -> str:
                return revision_token((await d.raw("get_chunk_records_by_ids", ["secret"]))["secret"]["chunk"])[-16:]

            async def record(text: str) -> None:
                versions[text] = await _store(
                    d, "record_sourced_memo", "sig", "task", {"secret": await revision()}, text)
                assert versions[text]

            async def look() -> str | None:
                found = await _store(d, "peek_sourced_memo", "sig")
                return None if found is None else found[0]["result_summary"]

            await record("ANSWER 250")
            assert await look() == "ANSWER 250"
            await d.write("secret", **CORRECTED)
            assert await look() is None

            def lost(*args: Any, **kwargs: Any) -> Any:
                raise RuntimeError("the store went away")

            monkeypatch.setattr(d.store, write, lost)
            with pytest.raises(RuntimeError):
                await record("ANSWER 500")
            monkeypatch.setattr(d.store, write, real_write)
            assert await look() is None

            async def slow(signature: str) -> Any:
                monkeypatch.setattr(d.store, read, real_read)
                memo = await d.raw("peek_memo", signature)
                await record("ANSWER 500")
                return memo

            monkeypatch.setattr(d.store, read, slow if d.is_async else lambda s: anyio.from_thread.run(slow, s))
            assert await look() is None
            assert await look() == "ANSWER 500"

            async def verify(text: str) -> bool:
                return await _store(d, "verify_sourced_memo", "sig", versions[text], 1.0)

            async def verified() -> bool:
                return bool((await d.raw("peek_memo", "sig"))["verified"])

            assert not await verify("ANSWER 250") and not await verified()
            assert await verify("ANSWER 500") and await verified()
            await record("ANSWER 501")
            assert not await verified()
            # Replaced after the version was compared, before the store writes.
            monkeypatch.setattr(d.store, read, slow if d.is_async else lambda s: anyio.from_thread.run(slow, s))
            assert not await verify("ANSWER 501") and not await verified()
            assert await look() == "ANSWER 500"
            held = await d.quarantine("secret")
            assert await look() is None
            assert not await verify("ANSWER 500"), "nobody can read it now"
            await d.release("secret", held)
            assert not await verified()
            await d.quarantine("secret", revision=held + 1)
            if not d.is_async:  # which cannot delete for good
                await d.raw("forget", chunk_ids=["secret"])
                assert await d.raw("peek_memo", "sig") is None, "a deletion still finds the memo by the plain id"

    anyio.run(main)


def test_a_memo_needs_all_its_sources_and_passes_them_on(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            await _knowledge(d)
            await d.write("extra", "a note about payroll")
            await d.write("newer", "another note about payroll")

            async def look(signature: str = "sig") -> Any:
                return await _store(d, "peek_sourced_memo", signature)

            opened = {"open": revision_token((await d.raw("get_chunk_records_by_ids", ["open"]))["open"]["chunk"])[-16:]}
            assert await _store(d, "record_sourced_memo", "sig", "task", {}, "x") is None
            assert await d.raw("peek_memo", "sig") is None
            both = {**opened, "extra": revision_token(
                (await d.raw("get_chunk_records_by_ids", ["extra"]))["extra"]["chunk"])[-16:]}
            assert await _store(d, "record_sourced_memo", "sig", "task", both, "x")
            memo, sources = await look()
            assert set(sources) == {"open", "extra"} and json.loads(memo["chunk_ids"]) == ["extra", "open"]
            await d.raw("supersede", "extra", "newer")
            assert await look() is None, "outdated, although nobody rewrote it"
            token = f"open@{opened['open']}"
            for damaged in (["open"], [token], ["open", token, "secret"], [token, "open"], ["open", token, "open", token]):
                await d.raw("record_memo", "other", "task", damaged, "x")
                assert await look("other") is None
            await d.raw("record_memo", "other", "task", ["open", token], "x")
            assert await look("other") is not None

            # What a memo says belongs to the next turn, so its sources do as well.
            mcp = Server(d)
            key = {"task": "t", "context": "c", "pipeline_id": PIPE}
            only_open = {"k": 1, "task": "brokers", "recent": []}
            await mcp.context()
            await mcp.post("t1")
            refused = await mcp("ncp_record_memo", **key, result_summary="MEMO", turn_id="t1", chunk_ids=["newer"])
            assert refused["reason"] == "sources_unknown", "readable, but the turn does not rest on it"
            assert (await mcp("ncp_record_memo", **key, result_summary="MEMO", turn_id="t1", chunk_ids=["open"]))["recorded"]
            await mcp.context(**only_open)
            assert (await mcp("ncp_lookup_memo", **key))["found"]
            await mcp.post("t2")
            assert set((await d.raw("get_turn_sources", ["t2"]))["t2"]) >= {"open", "secret"}

    anyio.run(main)


def test_waiting_for_whispers_does_not_announce_hidden_ones(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            await _knowledge(d)
            mcp = Server(d)
            for ref in ("secret", "open"):
                token = server._CURRENT_PRINCIPAL.set(mcp_principal(mcp, "bob"))
                try:
                    await mcp("ncp_emit_whisper", **{"from": "bob"}, target="alice", type="nudge",
                              payload=f"about {ref}", confidence=0.9, pipeline_id=PIPE, ref=ref)
                finally:
                    server._CURRENT_PRINCIPAL.reset(token)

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
            note = {"content": "a new note", "src": "agent_inferred", "layer": "semantic", "pipeline_id": PIPE}
            whisper = {"from": "alice", "target": "rita", "type": "nudge", "payload": "p", "confidence": 0.9,
                       "pipeline_id": PIPE}
            for fields in ({"agent_id": "bob"}, {"pipeline_id": "elsewhere"}, {"pipeline_id": None}):
                with pytest.raises((ValueError, AuthorizationError)):
                    await mcp.context(**fields)
                with pytest.raises((ValueError, AuthorizationError)):
                    await mcp.post("t", **fields)
            for tool, good, bad in (
                ("ncp_write_memory", note, {"written_by": "bob"}),
                ("ncp_write_memory", note, {"src": "user_verified"}),
                ("ncp_write_memory", note, {"pipeline_id": "elsewhere"}),
                ("ncp_write_memory", note, {"scope": "global"}),
                ("ncp_emit_whisper", whisper, {"from": "bob"}),
                ("ncp_emit_whisper", whisper, {"pipeline_id": "elsewhere"}),
                ("ncp_remember", {"content": "Something new.", "pipeline_id": PIPE}, {"written_by": "bob"}),
                ("ncp_record_outcome", {"success": True, "pipeline_id": PIPE, "chunk_ids": ["open"]}, {}),
            ):
                with pytest.raises((ValueError, AuthorizationError)):
                    await mcp(tool, **{**good, **bad})
                if bad:
                    await mcp(tool, **good)
            assert (await d.raw("list_chunks", pipeline_id="elsewhere", limit=10))["chunks"] == []
            assert {c["written_by"] for c in (await d.raw("list_chunks", pipeline_id=PIPE, limit=50))["chunks"]} == {
                "seed", "alice"}, "an omitted author is the caller"

    anyio.run(main)


def _raised(call: Any) -> Any:
    async def run(*args: Any, **kwargs: Any) -> str:
        try:
            return json.dumps(await call(*args, **kwargs))
        except (ValueError, AuthorizationError) as exc:
            return f"{type(exc).__name__}: {exc}"

    return run


def test_writes_do_not_tell_a_hidden_chunk_from_none(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d, extra='[principals.judge]\ntoken_sha256 = "%s"\nagent_id = "judge"\npipelines = ["%s"]\n'
                                'capabilities = ["record_outcome"]\n' % (hash_token("tok-judge"), PIPE))
            await _knowledge(d)
            await d.write("mine", "a claim that ALICE made", written_by="alice")
            await d.write("foreign", "SECRET of another pipeline", pipeline_id="elsewhere")
            await d.quarantine("secret")
            await d.quarantine("mine")
            mcp = Server(d)
            note = {"content": "a note on something else", "src": "agent_inferred", "layer": "semantic",
                    "pipeline_id": PIPE}
            answers = _raised(mcp)
            for hidden in ("secret", "mine", "foreign"):
                for tool, args in (
                    ("ncp_write_memory", lambda i: {**note, "supersedes": i}),
                    ("ncp_write_memory", lambda i: {**note, "edges": [{"dst": i, "type": "contradicts"}]}),
                    ("ncp_emit_whisper", lambda i: {"from": "alice", "target": "rita", "type": "dissent", "ref": i,
                                                    "payload": "p", "confidence": 0.9, "pipeline_id": PIPE}),
                    ("ncp_record_outcome", lambda i: {"success": True, "chunk_ids": [i], "pipeline_id": PIPE}),
                ):
                    token = server._CURRENT_PRINCIPAL.set(
                        mcp_principal(mcp, "judge" if tool == "ncp_record_outcome" else "alice"))
                    try:
                        found, unknown = await answers(tool, **args(hidden)), await answers(tool, **args("nobody"))
                    finally:
                        server._CURRENT_PRINCIPAL.reset(token)
                    assert found.replace(hidden, "nobody") == unknown and "Error" in unknown, (tool, hidden)
                # An id is taken or not; whose it is, where it is and what it says is not told.
                taken = [await answers("ncp_write_memory", **note, chunk_id=hidden),
                         await _raised(mcp.post)("t", memory_chunks=[{**note, "chunk_id": hidden}])]
                assert taken == ["ValueError: chunk_id is not available"] * 2
                with pytest.raises(ValueError, match="not a stored chunk"):
                    await mcp.post("t", result_ref=hidden, result_summary="s")
            assert "250" in (await d.raw("get_chunk_records_by_ids", ["secret"]))["secret"]["chunk"].content
            assert "written by 'seed'" in await answers("ncp_write_memory", **note, chunk_id="open")

            # A turn of somebody else is not replaced, and stays as unknown as it was.
            token = server._CURRENT_PRINCIPAL.set(mcp_principal(mcp, "bob"))
            try:
                await mcp.post("bobs", agent_id="bob")
            finally:
                server._CURRENT_PRINCIPAL.reset(token)
            with pytest.raises(ValueError, match="^turn_id is not available$"):
                await mcp.post("bobs")

            # A near copy of a held text is new evidence, not a duplicate. One of a readable text still is.
            copy = {**note, "content": "kafka partitions are SECRET 250"}
            assert (await mcp("ncp_write_memory", **copy, chunk_id="again"))["written"]
            assert not (await mcp("ncp_write_memory", **copy))["written"]
            posted = await mcp.post("t2", memory_chunks=[{**note, "content": "a claim that ALICE made"}])
            assert "suppressed_chunk_ids" not in posted
            large = await mcp.post("large", result_full="y" * 30000)
            assert "raw_ref" not in large, "no unguarded copy of a long answer"

    anyio.run(main)


def test_notes_are_not_carried_over(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _configure(d)
            await _knowledge(d)
            mcp = Server(d)
            await mcp.context()
            await mcp.post("t1", failed=["partitions=SECRET_250"], tried=["SECRET_250"])
            await d.quarantine("secret")
            assert "SECRET" not in (await mcp.context())["context"]
            assert "SECRET" in (await mcp.context(failed=["SECRET"]))["context"], "what the caller says itself"

    anyio.run(main)


def test_drift_is_computed_from_readable_turns(deployment, monkeypatch) -> None:
    async def main() -> None:
        async with deployment() as d:
            _configure(d, extra="[drift]\ndrift_computed_enabled = true\n")
            await _knowledge(d)
            mcp = Server(d)
            none = (await mcp.context(recent=[]))["drift"]
            await mcp.post("t1", task="bake_bread")
            assert (await mcp.context(recent=[]))["drift"] != none
            await d.quarantine("secret")
            assert (await mcp.context(recent=[]))["drift"] | {"self_reported": None} == none | {"self_reported": None}

            # Turns that may not be read take no place in the window either.
            await mcp.post("rests_on_what_is_held_now")
            shown = await mcp.context(k=1, task="brokers", recent=[])
            for n in range(3):
                assert (await mcp.post(f"open{n}", task="bake_bread", context_ids=[shown["context_id"]]))["sources_recorded"]
            seen = [t.turn_id for t in await _store(d, "recent_turns", pipeline_id=PIPE, limit=2)]
            for n in range(12):
                await mcp.post(f"unknown{n}", context_ids=None)
            assert seen == ["open1", "open2"]
            assert [t.turn_id for t in await _store(d, "recent_turns", pipeline_id=PIPE, limit=2)] == seen
            assert [t.turn_id for t in await _store(d, "recent_turns", pipeline_id=PIPE, limit=9)] == ["open0", *seen]
            assert (await mcp.context(recent=[]))["drift"]["score"] > none["score"]
            for n in range(60):
                await mcp.post(f"unknown{n + 12}", context_ids=None)
            asked = []
            real = d.store.recent_turns
            monkeypatch.setattr(d.store, "recent_turns", lambda **o: asked.append(o["limit"]) or real(**o))
            assert await _store(d, "recent_turns", pipeline_id=PIPE, limit=2) == [] and asked == [2, 64], "bounded"
            assert await _store(d, "recent_turns", pipeline_id=PIPE, limit=10) != []
            monkeypatch.undo()

    anyio.run(main)


def test_no_tool_runs_without_the_sidecar(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _configure(d, extra='[intelligence]\nenabled = true\nworkspace_id = "w1"\nproject_id = "demo"\n')
            await _knowledge(d)
            mcp = Server(d)
            arguments = {
                "ncp_get_context": ASK, "ncp_post_turn": {**ASK, "result_summary": "x"},
                "ncp_write_memory": {"content": "x", "layer": "semantic", "src": "agent_inferred"},
                "ncp_emit_whisper": {"from": "alice", "target": "bob", "type": "nudge", "payload": "p", "confidence": 1},
                "ncp_wait_whispers": {"agent_id": "alice", "timeout_seconds": 0}, "ncp_fetch": {"query": "x"},
                "ncp_record_outcome": {"success": True, "chunk_ids": ["open"]}, "ncp_remember": {"content": "x"},
                "ncp_recall": {"query": "x"}, "ncp_lookup_memo": {"task": "t"},
                "ncp_record_memo": {"task": "t"}, "ncp_verify_memo": {"task": "t"},
                "ncp_intelligence_report": {"record": {}},
            }
            assert arguments.keys() == server.PROTECTED_TOOL_NAMES
            os.rename(d.state.path, d.project / "away.db")
            for tool, args in arguments.items():
                with pytest.raises(ValueError, match="^visibility_unavailable$"):
                    await mcp(tool, **{**args, "pipeline_id": PIPE})
            os.rename(d.project / "away.db", d.state.path)
            assert (await mcp("ncp_wait_whispers", agent_id="alice", pipeline_id=PIPE, timeout_seconds=0))["ready"] is False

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
                    refused = call("tok-alice", "ncp_knowledge_status", pipeline_id="elsewhere").json()["result"]
                    assert json.loads(refused["content"][0]["text"]) == {"available": False, "error": "access_denied"}
                    text = call("tok-alice", "ncp_get_context", **ASK).text
                    assert "OPENLY" in text and "SECRET" not in text
                    for path in ("/api/overview", "/api/chunks", "/api/turns"):
                        got = httpx.get(f"http://127.0.0.1:{http.server_port}{path}",
                                        headers={"Authorization": "Bearer tok-admin"})
                        assert got.status_code == 404, path
                    alice = {"Authorization": "Bearer tok-alice"}
                    with httpx.stream("GET", f"http://127.0.0.1:{http.server_port}/events?agent_id=alice&pipeline_id={PIPE}",
                                      headers=alice, timeout=5) as events:
                        assert events.status_code == 404
                    assert httpx.post(f"http://127.0.0.1:{http.server_port}/skills", headers=alice, json={}).status_code == 404
                    text = call("tok-alice", "ncp_write_memory", content="x", src="agent_inferred", layer="semantic",
                                chunk_id="secret", pipeline_id=PIPE).text
                    assert "not available" in text and "seed" not in text

                    # A new token or grant counts for the next request, for writes as well.
                    path = d.project / ".ncp" / "config.toml"
                    before = path.read_text()
                    path.write_text(before.replace(hash_token("tok-alice"), hash_token("tok-new")))
                    write = {"content": "one more", "src": "agent_inferred", "layer": "semantic", "pipeline_id": PIPE}
                    assert call("tok-alice", "ncp_write_memory", **write).status_code == 401
                    assert '\\"written\\": true' in call("tok-new", "ncp_write_memory", **write).text
                    path.write_text("not toml")
                    assert call("tok-new", "ncp_write_memory", **write).status_code == 401
                    path.write_text(before)
                    assert call("tok-alice", "ncp_knowledge_status", pipeline_id=PIPE).status_code == 200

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
            ask = {"pipeline_id": PIPE, "requirements": REQUIREMENTS}
            assert not (await mcp("ncp_knowledge_coverage", **ask))["complete"]
            await d.do("alice", "resume", "change-1")
            status = await mcp("ncp_knowledge_status", pipeline_id=PIPE, task_id="size")
            assert status["complete"] and status["requires_revalidation"] and status["unresolved_impacts"] >= 1
            assert (await mcp("ncp_knowledge_coverage", **ask))["complete"]

    anyio.run(main)


def test_status_changes_nothing_and_is_bounded(deployment, kind) -> None:
    """Also for a change nobody has ingested: asking twice gives the same answer."""
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d)
            await _knowledge(d)
            keys = [f"{n:03}" + "k" * 200 for n in range(150)]
            await d.do("alice", "register", "size", [Assumption(k, "secret") for k in keys], d.clock.now() + 3600)
            await d.write("secret", "kafka partitions are 500", conditions=["key:kafka.partitions"])
            mcp = Server(d)
            first, second = [_timeless(await mcp("ncp_knowledge_status", pipeline_id=PIPE, task_id="size"))
                             for _ in range(2)]
            assert first == second and first["requires_revalidation"] and first["unresolved_impacts"] == 0
            assert first["truncated"] and first["task"]["warning_count"] == 150
            assert len(json.dumps(first)) < MAX_BYTES
            guard = KnowledgeService(mcp.config, mcp.store).guard(PIPE, "alice")
            validation = await anyio.to_thread.run_sync(guard.validate, "size")
            assert validation.requires_revalidation
            after = await mcp("ncp_knowledge_status", pipeline_id=PIPE, task_id="size")
            assert after["unresolved_impacts"] == 1, "running the task records it"

    anyio.run(main)


def test_debt_is_not_complete_without_all_tasks(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _configure(d)
            await _knowledge(d)
            assert (await _python(d, "alice", service.debt))["complete"]
            for n in range(60):
                await d.raw("create_task", TaskRecord(pipeline_id=PIPE, slot="s", title=f"task {n}", created_by="alice"))
            found = await _python(d, "alice", service.debt)
            assert not found["complete"] and found["incomplete_coverage_count"]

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


def test_the_strict_checks_can_be_configured(deployment) -> None:
    async def main_() -> None:
        async with deployment() as d:
            for line, strict in (("", False), ("strict_checks = true", True)):
                config = _configure(d, knowledge=f'access_policy = "none"\n{line}')
                assert KnowledgeService(config, d.store).guard(PIPE, "alice").visibility.strict is strict

    anyio.run(main_)
