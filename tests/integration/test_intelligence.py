"""Phase 7A on every backend: traced requests, access that is withdrawn, and F03 against real contracts."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import anyio
import pytest

from ncp.intelligence import parse_record
from ncp.intelligence.tracing import ledger_for

from test_contract_set import _register, _valid
from test_interfaces import ASK, PIPE, Server, _configure
from test_visibility import _bind

F03 = json.loads((Path(__file__).parents[1] / "fixtures/intelligence_v1/f03_replacement.json").read_text())
ON = '\n[intelligence]\nenabled = true\nworkspace_id = "w1"\nproject_id = "demo"\ncandidate_enabled = true\nmin_samples = 2\n'
TRACE = {"task_id": "t1", "run_id": "r1", "task_class": "pr_review.small", "variant": "fixed"}


def _items(answer: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {item["item_id"]: item for item in answer["retrieval"]["payload"]["items"]}


def _outcome(answer: dict[str, Any], used: list[str]) -> dict[str, Any]:
    record = answer["retrieval"]
    return {**record, "kind": "outcome", "record_id": "o-" + record["record_id"], "payload": {
        "retrieval_ids": [record["record_id"]], "task_class": "pr_review.small",
        "variant": record["payload"]["variant"], "attempt_id": "a1", "result": "success", "used_ids": used,
        "verified_ids": [], "retries": 0, "corrections": 0, "elapsed_ms": 5,
        "usage": {"mode": "measured", "input_tokens": 900, "output_tokens": 100}}}


@pytest.mark.parametrize("protected", [False, True], ids=["open", "protected"])
def test_a_traced_request_and_its_outcome(deployment, kind, protected) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d, enabled=protected, extra=ON)
            file = d.project / ".ncp" / "config.toml"
            alice = "[principals.alice]\n"
            file.write_text(file.read_text().replace(alice, alice + 'capabilities = ["record_outcome"]\n'))
            _bind(d)
            for n in range(6):
                await d.write(f"f{n}", "partitions " + " ".join(f"word{n}x{i}" for i in range(40)))
            await d.write("policy", "Never approve your own change")
            mcp = Server(d)
            assert "ncp_intelligence_report" in mcp.tools
            ask = {"k": 6, "max_tokens": 700}

            plain = await mcp.context(**ask)
            fixed = await mcp.context(**ask, trace={**TRACE, "required_ids": ["policy"]})
            assert "retrieval" not in plain and "Never approve" in fixed["context"]
            items = _items(fixed)
            assert items["policy"]["required"] and len(items) > 3
            if protected:  # The revision that the rest of the knowledge layer knows.
                for name in items:
                    assert items[name]["revision"] == (await d.do("alice", "source", name)).revision
            record = parse_record(fixed["retrieval"])
            assert ledger_for(mcp.config).records() == [record]

            optional = next(name for name in items if name != "policy")
            for run in ("r1", "r2"):
                shown = fixed if run == "r1" else await mcp.context(**ask, trace={**TRACE, "run_id": run})
                report = {"pipeline_id": PIPE, "record": _outcome(shown, [optional])}
                assert await mcp("ncp_intelligence_report", **report) == {"status": "accepted"}
                assert await mcp("ncp_intelligence_report", **report) == {"status": "duplicate"}

            cut = await mcp.context(**ask, trace={**TRACE, "required_ids": ["policy"], "variant": "candidate"})
            assert set(_items(cut)) < set(items) and _items(cut)["policy"]["required"]
            assert cut["retrieval"]["payload"]["context_tokens"] <= cut["retrieval"]["payload"]["budget_tokens"] < 700

    anyio.run(main)


def test_a_required_source_that_is_withdrawn_stops_the_request(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _configure(d, extra=ON)
            _bind(d)
            await d.write("policy", "WITHDRAWN partitions rule")
            await d.write("other", "partitions are fine")
            mcp = Server(d)
            wanted = {"trace": {**TRACE, "required_ids": ["policy"]}}
            assert "WITHDRAWN" in (await mcp.context(**wanted))["context"]
            revision = await d.quarantine("policy")
            for _ in range(2):
                answer = await mcp.context(**wanted)
                assert answer["required_unavailable"] == ["policy"] and answer["retrieval"] is None
                assert "WITHDRAWN" not in json.dumps(answer) and answer["context"] == ""
            # As something optional it is just not there.
            assert set(_items(await mcp.context(trace=TRACE))) == {"other"}
            await d.release("policy", revision)
            assert "WITHDRAWN" in (await mcp.context(**wanted))["context"]

    anyio.run(main)


class _Target:
    """What is written to. It is given the idempotency key and applies each once."""

    def __init__(self) -> None:
        self.effects: dict[str, int] = {}

    def write(self, key: str, partitions: int) -> str:
        if key in self.effects:
            return "already_applied"
        self.effects[key] = partitions
        return "applied"


def test_f03(deployment, kind) -> None:
    async def main() -> None:
        async with deployment(kind) as d:
            _bind(d)
            target, approvals, sets, now, contract = _Target(), {}, {}, {}, None

            async def allowed(step: dict[str, Any]) -> bool:
                return approvals[step["approval"]] == await _valid(d)

            for step in F03["timeline"]:
                match step["do"]:
                    case "register" | "replace":
                        now = {"partitions": step["partition_count"]}
                        await d.write("topic", now)
                        if contract is not None:
                            await d.do("alice", "retire", contract.contract_id, contract.revision, "replaced")
                        contract = await _register(d, "topic", step["partition_count"])
                        assert contract.revision == step["revision"]
                        sets[step["contract_set"]] = await _valid(d)
                    case "approve":
                        approvals[step["approval"]] = await _valid(d)
                        assert approvals[step["approval"]] == sets[step["contract_set"]]
                    case "resume":
                        assert ("allowed" if await allowed(step) else "refused") == step["expect"]
                    case "write":
                        # Checked right before the write, every time.
                        found = target.write(step["key"], now["partitions"]) if await allowed(step) else "refused"
                        assert ("unknown" if step.get("answer") == "lost" else found) == step["expect"], step
            assert len(set(sets.values())) == 2
            assert [{"key": k, "partition_count": n} for k, n in target.effects.items()] == F03["expect"]["effects"]

    anyio.run(main)


def test_the_same_request_selects_the_same_on_every_backend(deployment, kind) -> None:
    """Compared with SQLite, where the ranking has one definition."""
    async def main() -> None:
        async def selected(which: str) -> Any:
            async with deployment(which, f"same-{which}") as d:
                _configure(d, enabled=False, extra=ON)
                for n in range(4):
                    await d.write(f"f{n}", "partitions " + f"word{n} " * (10 + n), base_trust=0.5 + n / 10,
                                  created_at=1_700_000_000.0)
                payload = (await Server(d).context(trace={**TRACE, "required_ids": ["f0"]}))["retrieval"]["payload"]
                return payload["items"], payload["context_tokens"]

        assert await selected(kind) == await selected("sqlite")

    anyio.run(main)


def test_every_trace_needs_the_pipeline(deployment) -> None:
    async def main() -> None:
        async with deployment() as d:
            _configure(d, enabled=False, extra=ON)
            with pytest.raises(ValueError, match="pipeline_id"):
                await Server(d)("ncp_get_context", **{k: v for k, v in ASK.items() if k != "pipeline_id"}, trace=TRACE)

    anyio.run(main)
