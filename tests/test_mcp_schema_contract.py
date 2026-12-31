"""Contract tests pinning MCP tool schemas and preventing doc/template drift."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from ncp.mcp.server import MCP_TOOLS

ROOT = Path(__file__).resolve().parents[1]
AGENTS_MD_MAX_CHARS = 9_000

# Snapshot of required fields and parameter names for every tool in MCP_TOOLS.
EXPECTED_TOOL_CONTRACTS: dict[str, dict[str, list[str]]] = {
    "ncp_get_context": {
        "required": ["agent_id", "intent", "role", "slot", "task"],
        "properties": [
            "agent_id",
            "as_of",
            "calibration_id",
            "compact",
            "context_policy",
            "ctx_used",
            "delta",
            "diversity_limit",
            "drift_score",
            "echo_ids",
            "escalate_to",
            "failed",
            "goal_version",
            "intent",
            "k",
            "max_tokens",
            "must_not",
            "owns",
            "pipeline_id",
            "query_text",
            "recent",
            "response_max_tokens",
            "role",
            "session_id",
            "slot",
            "slot_age",
            "slot_confidence",
            "steps_completed",
            "steps_total",
            "stream",
            "task",
            "tried",
        ],
    },
    "ncp_write_memory": {
        "required": ["content", "layer", "src"],
        "properties": [
            "base_trust",
            "caused_by",
            "chunk_id",
            "chunk_type",
            "conditions",
            "content",
            "edges",
            "evidence_id",
            "layer",
            "owner",
            "pipeline_id",
            "result_attempts",
            "result_confidence",
            "signature",
            "src",
            "supersedes",
            "valid_from",
            "valid_to",
            "valid_while",
            "written_by",
        ],
    },
    "ncp_emit_whisper": {
        "required": ["confidence", "from", "payload", "target", "type"],
        "properties": [
            "confidence",
            "from",
            "in_reply_to",
            "payload",
            "pipeline_id",
            "ref",
            "signature",
            "signature_version",
            "target",
            "task_id",
            "thread_id",
            "ttl_seconds",
            "type",
        ],
    },
    "ncp_wait_whispers": {
        "required": ["agent_id"],
        "properties": ["agent_id", "pipeline_id", "thread_id", "timeout_seconds", "types"],
    },
    "ncp_task": {
        "required": ["action"],
        "properties": [
            "action",
            "agent_id",
            "assign_to",
            "checkpoint_chunk_id",
            "dedupe_key",
            "error",
            "lease_seconds",
            "lease_token",
            "limit",
            "max_attempts",
            "owner",
            "parent_task_id",
            "pipeline_id",
            "progress",
            "reason",
            "result_chunk_ids",
            "slot",
            "status",
            "summary",
            "task_id",
            "title",
            "turn_id",
        ],
    },
    "ncp_overview": {
        "required": ["agent_id"],
        "properties": [
            "agent_id",
            "max_pipelines",
            "max_tokens",
            "pipeline_prefix",
            "pipelines",
            "since_seconds",
        ],
    },
    "ncp_post_turn": {
        "required": ["agent_id", "intent", "result_summary", "role", "slot", "task"],
        "properties": [
            "ack_whisper_ids",
            "agent_id",
            "cache_read_tokens",
            "calibration_id",
            "cost_usd",
            "escalate_to",
            "input_tokens",
            "intent",
            "latency_ms",
            "memory_chunks",
            "model",
            "output_tokens",
            "pipeline_id",
            "redact",
            "result_full",
            "result_ref",
            "result_summary",
            "retrieved_chunk_ids",
            "role",
            "session_id",
            "slot",
            "task",
            "turn_id",
        ],
    },
    "ncp_remember": {
        "required": ["content"],
        "properties": ["content", "max_atoms", "pipeline_id", "signature", "written_by"],
    },
    "ncp_recall": {
        "required": ["query"],
        "properties": ["context_policy", "k", "mode", "pipeline_id", "query"],
    },
    "ncp_improve": {
        "required": [],
        "properties": ["pipeline_id"],
    },
    "ncp_explain_chunk": {
        "required": ["chunk_id"],
        "properties": ["chunk_id", "context_policy", "max_depth"],
    },
    "ncp_fetch": {
        "required": ["query"],
        "properties": [
            "agent_id",
            "context_policy",
            "diversity_limit",
            "k",
            "layer",
            "pipeline_id",
            "query",
            "session_id",
        ],
    },
    "ncp_skill": {
        "required": ["action"],
        "properties": [
            "action",
            "agent_id",
            "content_hash",
            "context_policy",
            "detail",
            "k",
            "pipeline_id",
            "query",
            "session_id",
            "skill_id",
        ],
    },
    "ncp_improvement_log": {
        "required": ["action"],
        "properties": [
            "action",
            "attempt_id",
            "benchmark",
            "candidate_chunk_id",
            "dst_problem_id",
            "files",
            "fixed",
            "mean_output_tokens",
            "missed",
            "model",
            "note",
            "passed",
            "pipeline_id",
            "predicted",
            "problem_id",
            "problem_name",
            "rationale",
            "scope",
            "src_problem_id",
            "status",
            "total",
            "what",
        ],
    },
    "ncp_record_decision": {
        "required": ["agent_id", "decision", "rationale"],
        "properties": [
            "agent_id",
            "alternatives",
            "backend",
            "caused_by",
            "choice",
            "chunk_ids",
            "confidence",
            "confidence_source",
            "decision",
            "evidence_refs",
            "options",
            "outcome",
            "pipeline_id",
            "probs",
            "rationale",
            "schema_id",
            "schema_version",
            "slot",
            "state_hash",
            "tags",
            "turn_id",
        ],
    },
    "ncp_get_decision": {
        "required": ["decision_id"],
        "properties": ["decision_id"],
    },
    "ncp_compile_decision_query": {
        "required": ["agent_id", "intent", "schema_id", "slot", "task"],
        "properties": [
            "agent_id",
            "drift_score",
            "failed",
            "intent",
            "k",
            "min_confidence",
            "must_not",
            "owns",
            "pipeline_id",
            "pressure",
            "role",
            "schema_id",
            "slot",
            "slot_confidence",
            "task",
            "tried",
        ],
    },
    "ncp_record_outcome": {
        "required": [],
        "properties": [
            "agent_id",
            "chunk_ids",
            "ctx",
            "decision_id",
            "note",
            "outcome_id",
            "success",
            "turn_id",
            "weight",
        ],
    },
    "ncp_lookup_memo": {
        "required": [],
        "properties": ["context", "context_policy", "model", "pipeline_id", "provider", "signature", "task"],
    },
    "ncp_record_memo": {
        "required": ["chunk_ids", "task"],
        "properties": [
            "chunk_ids",
            "context",
            "kind",
            "model",
            "output_tokens_est",
            "pipeline_id",
            "provider",
            "result_summary",
            "signature",
            "task",
        ],
    },
    "ncp_verify_memo": {
        "required": [],
        "properties": [
            "context",
            "model",
            "outcome",
            "pipeline_id",
            "provider",
            "signature",
            "task",
        ],
    },
}


def _instruction_files() -> list[Path]:
    paths: list[Path] = [ROOT / "AGENTS.md"]
    for base in (ROOT / "ncp" / "templates", ROOT / "claude-plugin"):
        paths.extend(p for p in sorted(base.rglob("*")) if p.is_file())
    paths.extend(sorted((ROOT / ".claude" / "agents").glob("*.md")))
    return paths


def test_mcp_tools_schema_contract() -> None:
    actual = {
        tool["name"]: {
            "required": sorted(tool["inputSchema"].get("required", [])),
            "properties": sorted(tool["inputSchema"].get("properties", {}).keys()),
        }
        for tool in MCP_TOOLS
    }
    assert sorted(actual) == sorted(EXPECTED_TOOL_CONTRACTS)
    for name, expected in EXPECTED_TOOL_CONTRACTS.items():
        assert actual[name]["required"] == expected["required"], f"{name} required mismatch"
        assert actual[name]["properties"] == expected["properties"], f"{name} properties mismatch"


def test_key_schema_invariants() -> None:
    by_name = {tool["name"]: tool["inputSchema"]["properties"] for tool in MCP_TOOLS}
    assert "ack_whisper_ids" in by_name["ncp_post_turn"]
    assert "pending_whisper_ids" not in by_name["ncp_post_turn"]
    assert "retrieved_chunk_ids" in by_name["ncp_post_turn"]
    assert "retrieved_chunk_ids" not in by_name["ncp_write_memory"]
    assert "derived_from" not in by_name["ncp_write_memory"]
    assert "caused_by" in by_name["ncp_write_memory"]
    assert "edges" in by_name["ncp_write_memory"]
    edge_types = by_name["ncp_write_memory"]["edges"]["items"]["properties"]["type"]["enum"]
    assert "derived_from" in edge_types
    assert "ctx" in by_name["ncp_record_outcome"]


@pytest.mark.parametrize("path", _instruction_files(), ids=lambda p: str(p.relative_to(ROOT)))
def test_instructions_do_not_misname_post_turn_or_write_memory_params(path: Path) -> None:
    text = path.read_text(encoding="utf-8")

    # Never instruct passing pending_whisper_ids to ncp_post_turn without ack_whisper_ids.
    post_turn_bad = re.compile(r"ncp_post_turn[^.\n]{0,120}\bpending_whisper_ids\b")
    for match in post_turn_bad.finditer(text):
        window = text[match.start() : match.end() + 80]
        assert "ack_whisper_ids" in window, f"{path}: mentions pending_whisper_ids for ncp_post_turn without ack_whisper_ids: {window!r}"

    # Never instruct passing retrieved_chunk_ids to ncp_write_memory (same sentence/bullet).
    for paragraph in re.split(r"\n(?=- |\n)", text):
        if "ncp_write_memory" in paragraph and "retrieved_chunk_ids" in paragraph:
            # Allow only when ncp_post_turn is the tool explicitly owning retrieved_chunk_ids.
            write_clause = re.search(
                r"ncp_write_memory[^.\n]*?\bretrieved_chunk_ids\b",
                paragraph,
            )
            assert write_clause is None or "ncp_post_turn" in write_clause.group(0), (
                f"{path}: appears to pass retrieved_chunk_ids to ncp_write_memory: {write_clause.group(0)!r}"
            )


def test_agents_md_stays_under_char_cap() -> None:
    text = (ROOT / "AGENTS.md").read_text(encoding="utf-8")
    assert len(text) <= AGENTS_MD_MAX_CHARS, (
        f"AGENTS.md is {len(text)} chars (limit {AGENTS_MD_MAX_CHARS})"
    )
