"""Regression tests for nirnaya MCP/memory/batch security & validation fixes."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from ncp.batch import run_batch
from ncp.config import load_config
from ncp.identity import (
    canonical_authorship_payload,
    generate_ed25519_identity,
    sign,
    store_secret_key,
)
from ncp.mcp import server as mcp_server
from ncp.mcp.server import DEFAULT_FETCH_SESSION_ID, _handle_request, make_handlers
from ncp.memory import compile_memory
from ncp.stores.sqlite import SQLiteStore
from ncp.types import SubconsciousChunk


def _call(name: str, arguments: dict, req_id: int = 1) -> dict:
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "method": "tools/call",
        "params": {"name": name, "arguments": arguments},
    }


def _parsed(raw: str) -> dict:
    return json.loads(raw)


def _content(raw: str) -> dict:
    data = _parsed(raw)
    assert "error" not in data, data
    return json.loads(data["result"]["content"][0]["text"])


def _error_message(raw: str) -> str:
    data = _parsed(raw)
    assert "error" in data, data
    return str(data["error"]["message"])


def _config(tmp_path: Path, **sections: dict) -> object:
    cfg = load_config(cwd=tmp_path)
    for section, values in sections.items():
        cfg.values.setdefault(section, {}).update(values)
    return cfg


def _register_identity(store: SQLiteStore, keys_dir: Path) -> str:
    identity_id, public_key, private_key = generate_ed25519_identity()
    store_secret_key(identity_id, private_key, keystore_dir=keys_dir)
    store.register_identity(identity_id=identity_id, public_key=public_key, label="test")
    return identity_id


def _row(store: SQLiteStore, chunk_id: str) -> sqlite3.Row | None:
    with sqlite3.connect(store.path) as conn:
        conn.row_factory = sqlite3.Row
        return conn.execute("SELECT * FROM chunks WHERE chunk_id = ?", (chunk_id,)).fetchone()


def _all_chunk_ids(store: SQLiteStore) -> list[str]:
    with sqlite3.connect(store.path) as conn:
        return [str(r[0]) for r in conn.execute("SELECT chunk_id FROM chunks").fetchall()]


# ---------------------------------------------------------------------------
# 1. ncp_get_context skill access_filter fail-closed
# ---------------------------------------------------------------------------


def _skill_policy_config(tmp_path: Path, *, min_trust: float = 0.0) -> object:
    return _config(
        tmp_path,
        skill_cache={"enabled": True},
        context_policies={
            "skill_policy": {
                "version": 1,
                "access": {
                    "allowed_src": ["skill_ref", "tool_result"],
                    "min_trust": min_trust,
                },
            }
        },
    )


def test_skill_access_filter_fails_closed_when_manifest_chunk_id_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    cfg = _skill_policy_config(tmp_path, min_trust=0.5)
    handlers = make_handlers(store, config=cfg)

    fake_no_attr = SimpleNamespace(skill_id="team/demo", content_hash="a" * 64, kind="workflow")
    monkeypatch.setattr(mcp_server, "latest_registered_skill", lambda *a, **kw: fake_no_attr)

    result = _content(
        _handle_request(
            _call(
                "ncp_get_context",
                {
                    "agent_id": "worker",
                    "role": "build",
                    "task": "skill_test",
                    "slot": "check",
                    "intent": "verify",
                    "skills": ["team/demo"],
                    "context_policy": "skill_policy",
                },
            ),
            handlers,
        )
    )
    assert "team/demo" in result.get("skills_missing", [])


def test_skill_access_filter_fails_closed_when_manifest_chunk_unresolvable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    cfg = _skill_policy_config(tmp_path, min_trust=0.5)
    handlers = make_handlers(store, config=cfg)

    fake_missing_row = SimpleNamespace(
        skill_id="team/ghost",
        content_hash="b" * 64,
        kind="workflow",
        manifest_chunk_id="skl_nonexistent_manifest",
    )
    monkeypatch.setattr(mcp_server, "latest_registered_skill", lambda *a, **kw: fake_missing_row)

    result = _content(
        _handle_request(
            _call(
                "ncp_get_context",
                {
                    "agent_id": "worker",
                    "role": "build",
                    "task": "skill_test",
                    "slot": "check",
                    "intent": "verify",
                    "skills": ["team/ghost"],
                    "context_policy": "skill_policy",
                },
            ),
            handlers,
        )
    )
    assert "team/ghost" in result.get("skills_missing", [])


def test_skill_access_filter_allows_valid_manifest_and_blocks_disallowed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    store.write(
        SubconsciousChunk(
            chunk_id="skl_ok_manifest",
            layer="semantic",
            content="manifest ok",
            src="skill_ref",
            written_by="ncp:skill_cache:team/ok",
            base_trust=0.80,
        )
    )
    store.write(
        SubconsciousChunk(
            chunk_id="skl_low_manifest",
            layer="semantic",
            content="manifest low",
            src="skill_ref",
            written_by="ncp:skill_cache:team/low",
            base_trust=0.20,
        )
    )
    cfg = _skill_policy_config(tmp_path, min_trust=0.5)
    handlers = make_handlers(store, config=cfg)

    mapping = {
        "team/ok": SimpleNamespace(
            skill_id="team/ok",
            content_hash="c" * 64,
            kind="workflow",
            manifest_chunk_id="skl_ok_manifest",
        ),
        "team/low": SimpleNamespace(
            skill_id="team/low",
            content_hash="d" * 64,
            kind="workflow",
            manifest_chunk_id="skl_low_manifest",
        ),
    }
    monkeypatch.setattr(mcp_server, "latest_registered_skill", lambda sid, **kw: mapping.get(sid))

    result = _content(
        _handle_request(
            _call(
                "ncp_get_context",
                {
                    "agent_id": "worker",
                    "role": "build",
                    "task": "skill_test",
                    "slot": "check",
                    "intent": "verify",
                    "skills": ["team/ok", "team/low"],
                    "context_policy": "skill_policy",
                },
            ),
            handlers,
        )
    )
    assert result.get("skills_missing") == ["team/low"]
    assert "team/ok@" in result["context"]


# ---------------------------------------------------------------------------
# 2. ncp_write_memory validation order & caused_by clamping across pipelines
# ---------------------------------------------------------------------------


def test_write_memory_invalid_chunk_leaves_no_orphan_raw_chunk(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    handlers = make_handlers(store)
    noisy = "dup line here\ndup line here\ndup line here\nfinal result"

    raw_resp = _handle_request(
        _call(
            "ncp_write_memory",
            {
                "content": noisy,
                "layer": "not_a_real_layer",
                "src": "tool_result",
            },
        ),
        handlers,
    )
    assert "error" in _parsed(raw_resp)
    assert _all_chunk_ids(store) == []


def test_write_memory_clamps_caused_by_and_edges_across_pipelines(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    store.write(
        SubconsciousChunk(
            chunk_id="low_same_pipe",
            layer="semantic",
            content="weak source in same pipeline",
            src="agent_inferred",
            base_trust=0.30,
            pipeline_id="pipe_main",
        )
    )
    store.write(
        SubconsciousChunk(
            chunk_id="low_other_pipe",
            layer="semantic",
            content="weak source in other pipeline",
            src="agent_inferred",
            base_trust=0.20,
            pipeline_id="pipe_other",
        )
    )
    handlers = make_handlers(store)

    r_same_caused = _content(
        _handle_request(
            _call(
                "ncp_write_memory",
                {
                    "chunk_id": "derived_same_caused_by",
                    "content": "claims high trust via same-pipeline caused_by",
                    "layer": "semantic",
                    "src": "tool_result",
                    "pipeline_id": "pipe_main",
                    "caused_by": "low_same_pipe",
                },
            ),
            handlers,
        )
    )
    assert r_same_caused["written"] is True
    assert float(_row(store, "derived_same_caused_by")["base_trust"]) == pytest.approx(0.30)

    r_same_edge = _content(
        _handle_request(
            _call(
                "ncp_write_memory",
                {
                    "chunk_id": "derived_same_edge",
                    "content": "claims high trust via same-pipeline derived_from edge",
                    "layer": "semantic",
                    "src": "tool_result",
                    "pipeline_id": "pipe_main",
                    "edges": [{"dst": "low_same_pipe", "type": "derived_from"}],
                },
            ),
            handlers,
        )
    )
    assert r_same_edge["written"] is True
    assert float(_row(store, "derived_same_edge")["base_trust"]) == pytest.approx(0.30)

    # Verify the server layer itself clamps against cross-pipeline sources
    # before handing the chunk to store.write (SQLiteStore also rejects
    # cross-pipeline edge targets).
    seen: list[SubconsciousChunk] = []

    class _SpyStore:
        def __getattr__(self, name: str):
            return getattr(store, name)

        def write(self, chunk: SubconsciousChunk) -> bool:
            seen.append(chunk)
            return True

        def add_chunk_edges(self, edges) -> int:
            return len(list(edges))

    spy_handlers = make_handlers(_SpyStore())
    _content(
        _handle_request(
            _call(
                "ncp_write_memory",
                {
                    "chunk_id": "derived_cross_caused_by",
                    "content": "claims high trust via cross-pipeline caused_by",
                    "layer": "semantic",
                    "src": "tool_result",
                    "pipeline_id": "pipe_main",
                    "caused_by": "low_other_pipe",
                },
            ),
            spy_handlers,
        )
    )
    _content(
        _handle_request(
            _call(
                "ncp_write_memory",
                {
                    "chunk_id": "derived_cross_edge",
                    "content": "claims high trust via cross-pipeline derived_from edge",
                    "layer": "semantic",
                    "src": "tool_result",
                    "pipeline_id": "pipe_main",
                    "edges": [{"dst": "low_other_pipe", "type": "derived_from"}],
                },
            ),
            spy_handlers,
        )
    )
    assert [c.base_trust for c in seen] == [pytest.approx(0.20), pytest.approx(0.20)]


def test_post_turn_batch_clamps_caused_by_across_pipelines(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    store.write(
        SubconsciousChunk(
            chunk_id="weak_same",
            layer="episodic",
            content="weak same-pipeline source",
            src="agent_inferred",
            base_trust=0.35,
            pipeline_id="pipe_main",
        )
    )
    store.write(
        SubconsciousChunk(
            chunk_id="weak_foreign",
            layer="episodic",
            content="weak cross-pipeline source",
            src="agent_inferred",
            base_trust=0.25,
            pipeline_id="pipe_other",
        )
    )
    handlers = make_handlers(store)

    _content(
        _handle_request(
            _call(
                "ncp_post_turn",
                {
                    "agent_id": "executor",
                    "role": "build",
                    "task": "batch_clamp",
                    "slot": "post_turn",
                    "intent": "verify",
                    "pipeline_id": "pipe_main",
                    "turn_id": "turn_clamp_same",
                    "result_summary": "done",
                    "ack_whisper_ids": [],
                    "retrieved_chunk_ids": [],
                    "memory_chunks": [
                        {
                            "chunk_id": "batch_derived_same",
                            "content": "derived batch claim same pipeline",
                            "layer": "semantic",
                            "src": "tool_result",
                            "caused_by": "weak_same",
                        }
                    ],
                },
            ),
            handlers,
        )
    )
    assert float(_row(store, "batch_derived_same")["base_trust"]) == pytest.approx(0.35)

    seen: list[SubconsciousChunk] = []

    class _SpyStore:
        def __getattr__(self, name: str):
            return getattr(store, name)

        def write(self, chunk: SubconsciousChunk) -> bool:
            seen.append(chunk)
            return True

    spy_handlers = make_handlers(_SpyStore())
    _content(
        _handle_request(
            _call(
                "ncp_post_turn",
                {
                    "agent_id": "executor",
                    "role": "build",
                    "task": "batch_clamp",
                    "slot": "post_turn",
                    "intent": "verify",
                    "pipeline_id": "pipe_main",
                    "turn_id": "turn_clamp_cross",
                    "result_summary": "done",
                    "ack_whisper_ids": [],
                    "retrieved_chunk_ids": [],
                    "memory_chunks": [
                        {
                            "chunk_id": "batch_derived_cross",
                            "content": "derived batch claim cross pipeline",
                            "layer": "semantic",
                            "src": "tool_result",
                            "caused_by": "weak_foreign",
                        }
                    ],
                },
            ),
            spy_handlers,
        )
    )
    matched = [c for c in seen if c.chunk_id == "batch_derived_cross"]
    assert len(matched) == 1
    assert matched[0].base_trust == pytest.approx(0.25)


# ---------------------------------------------------------------------------
# 3. Default-session reset isolation
# ---------------------------------------------------------------------------


def test_named_session_get_context_resets_default_but_not_other_sessions(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    handlers = make_handlers(store)

    # Consume all 3 fetches on the default session and on a named one.
    for i in range(3):
        for args in ({"query": "x"}, {"query": "x", "session_id": "sess_other"}):
            res = _content(_handle_request(_call("ncp_fetch", args, req_id=i + 1), handlers))
            assert res["result"].startswith("ncp_fetch:")

    # Another session calls ncp_get_context.
    _content(
        _handle_request(
            _call(
                "ncp_get_context",
                {
                    "session_id": "sess_isolated",
                    "agent_id": "other",
                    "role": "build",
                    "task": "isolate",
                    "slot": "sessions",
                    "intent": "test",
                },
                req_id=10,
            ),
            handlers,
        )
    )

    # An identity-less fetch starts the new turn fresh; the other named session does not.
    res = _content(_handle_request(_call("ncp_fetch", {"query": "x"}, req_id=11), handlers))
    assert res["result"].startswith("ncp_fetch:")
    other = {"query": "x", "session_id": "sess_other"}
    err = _error_message(_handle_request(_call("ncp_fetch", other, req_id=12), handlers))
    assert "limit reached" in err.lower()


def test_coordination_reset_covers_target_and_default_session(tmp_path: Path) -> None:
    reset_calls: list[tuple[str, str | None]] = []

    class _Coord:
        def reset_fetch_session(
            self, session_id: str, *, pipeline_id: str | None = None, ttl_seconds: int = 3600
        ) -> None:
            reset_calls.append((session_id, pipeline_id))

    real_store = SQLiteStore(tmp_path / "ncp.db")

    class _Store:
        coordination = _Coord()

        def __getattr__(self, name: str):
            return getattr(real_store, name)

    handlers = make_handlers(_Store())
    _content(
        _handle_request(
            _call(
                "ncp_get_context",
                {
                    "session_id": "sess_a",
                    "agent_id": "alpha",
                    "role": "build",
                    "task": "coord",
                    "slot": "reset",
                    "intent": "verify",
                    "pipeline_id": "pipe_1",
                },
            ),
            handlers,
        )
    )
    assert reset_calls == [(DEFAULT_FETCH_SESSION_ID, "pipe_1"), ("sess_a", "pipe_1")]


# ---------------------------------------------------------------------------
# 4. ncp_post_turn(redact=True) ordering
# ---------------------------------------------------------------------------


def test_post_turn_redact_verifies_signature_pre_redaction_then_redacts(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    keys = tmp_path / "keys"
    identity_id = _register_identity(store, keys)
    cfg = _config(tmp_path, identity={"require_signatures": True})
    handlers = make_handlers(store, config=cfg)

    secret_val = "sk_live_SUPERSECRET1234567890"
    raw_content = f"api_key={secret_val} used during verification"
    payload = canonical_authorship_payload(identity_id, raw_content, "pipe_redact")
    signature = sign(payload, identity_id=identity_id, keystore_dir=keys)

    _content(
        _handle_request(
            _call(
                "ncp_post_turn",
                {
                    "agent_id": identity_id,
                    "role": "build",
                    "task": "redact_sig",
                    "slot": "post_turn",
                    "intent": "verify",
                    "pipeline_id": "pipe_redact",
                    "turn_id": "turn_redact_sig",
                    "result_summary": "done",
                    "ack_whisper_ids": [],
                    "retrieved_chunk_ids": [],
                    "redact": True,
                    "memory_chunks": [
                        {
                            "chunk_id": "batch_redacted_signed",
                            "content": raw_content,
                            "layer": "semantic",
                            "src": "agent_inferred",
                            "written_by": identity_id,
                            "signature": signature,
                        }
                    ],
                },
            ),
            handlers,
        )
    )

    row = _row(store, "batch_redacted_signed")
    assert row is not None
    assert bool(row["verified"]) is True
    assert secret_val not in row["content"]
    assert "[REDACTED]" in row["content"]


def test_post_turn_redact_applies_to_result_ref_before_truncation(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    cfg = _config(tmp_path, turns={"result_full_max_chars": 80})
    handlers = make_handlers(store, config=cfg)

    secret_val = "top_secret_token_9876543210"
    big_content = f"password={secret_val} " + ("x" * 200)
    store.write(
        SubconsciousChunk(
            chunk_id="ref_secret_chunk",
            layer="episodic",
            content=big_content,
            src="tool_result",
            pipeline_id="pipe_ref",
        )
    )

    result = _content(
        _handle_request(
            _call(
                "ncp_post_turn",
                {
                    "agent_id": "executor",
                    "role": "build",
                    "task": "redact_ref",
                    "slot": "post_turn",
                    "intent": "verify",
                    "pipeline_id": "pipe_ref",
                    "turn_id": "turn_redact_ref",
                    "result_summary": "summary ok",
                    "result_ref": "ref_secret_chunk",
                    "ack_whisper_ids": [],
                    "retrieved_chunk_ids": [],
                    "redact": True,
                },
            ),
            handlers,
        )
    )

    assert result["result_truncated"] is True
    assert result["raw_ref"] != "ref_secret_chunk"
    assert result["raw_ref"].startswith("raw_turn_")
    raw_row = _row(store, result["raw_ref"])
    assert raw_row is not None
    assert secret_val not in raw_row["content"]
    assert "[REDACTED]" in raw_row["content"]

    with sqlite3.connect(store.path) as conn:
        conn.row_factory = sqlite3.Row
        turn_row = conn.execute(
            "SELECT result_full FROM turn_records WHERE turn_id = ?", ("turn_redact_ref",)
        ).fetchone()
    assert turn_row is not None
    assert secret_val not in turn_row["result_full"]
    assert "[REDACTED]" in turn_row["result_full"]


# ---------------------------------------------------------------------------
# 5. require_grounded_high_trust bypass
# ---------------------------------------------------------------------------


def test_auto_raw_ref_does_not_ground_user_verified_but_grounds_tool_result(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    cfg = _config(tmp_path, identity={"require_grounded_high_trust": True})
    handlers = make_handlers(store, config=cfg)
    noisy = "same line\nsame line\nsame line\noutcome"

    r_user = _content(
        _handle_request(
            _call(
                "ncp_write_memory",
                {
                    "chunk_id": "uv_auto_raw",
                    "content": noisy,
                    "layer": "episodic",
                    "src": "user_verified",
                },
            ),
            handlers,
        )
    )
    assert r_user["trust_demoted"] is True
    assert float(_row(store, "uv_auto_raw")["base_trust"]) == pytest.approx(0.60)

    r_tool = _content(
        _handle_request(
            _call(
                "ncp_write_memory",
                {
                    "chunk_id": "tr_auto_raw",
                    "content": noisy + " distinct",
                    "layer": "episodic",
                    "src": "tool_result",
                },
            ),
            handlers,
        )
    )
    assert "trust_demoted" not in r_tool
    assert float(_row(store, "tr_auto_raw")["base_trust"]) == pytest.approx(0.80)


def test_low_trust_evidence_id_does_not_ground_high_trust_claims(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    store.write(
        SubconsciousChunk(
            chunk_id="ev_low",
            layer="semantic",
            content="low trust chunk",
            src="agent_inferred",
            base_trust=0.49,
        )
    )
    store.write(
        SubconsciousChunk(
            chunk_id="ev_border",
            layer="semantic",
            content="borderline proof chunk",
            src="agent_inferred",
            base_trust=0.50,
        )
    )
    cfg = _config(tmp_path, identity={"require_grounded_high_trust": True})
    handlers = make_handlers(store, config=cfg)

    r_low = _content(
        _handle_request(
            _call(
                "ncp_write_memory",
                {
                    "chunk_id": "claim_low_ev",
                    "content": "ungrounded due to low-trust evidence",
                    "layer": "semantic",
                    "src": "tool_result",
                    "evidence_id": "ev_low",
                },
            ),
            handlers,
        )
    )
    assert r_low["trust_demoted"] is True
    assert float(_row(store, "claim_low_ev")["base_trust"]) == pytest.approx(0.60)

    r_border = _content(
        _handle_request(
            _call(
                "ncp_write_memory",
                {
                    "chunk_id": "claim_border_ev",
                    "content": "grounded by 0.50 trust evidence",
                    "layer": "semantic",
                    "src": "tool_result",
                    "evidence_id": "ev_border",
                },
            ),
            handlers,
        )
    )
    assert "trust_demoted" not in r_border
    assert float(_row(store, "claim_border_ev")["base_trust"]) == pytest.approx(0.80)


# ---------------------------------------------------------------------------
# 6. ncp_remember / ncp/memory.py gates
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("src", "ceiling"),
    [
        ("user_verified", 0.95),
        ("tool_result", 0.80),
        ("synthesis", 0.70),
        ("agent_inferred", 0.60),
        ("subcon_retrieved", 0.55),
        ("skill_ref", 0.60),
    ],
)
def test_compile_memory_caps_source_and_atom_trust_to_src_ceiling(src: str, ceiling: float) -> None:
    res = compile_memory("First fact. Second fact.", src=src)  # type: ignore[arg-type]
    assert res.source_chunk.base_trust <= ceiling + 1e-12
    assert all(atom.base_trust <= ceiling + 1e-12 for atom in res.atoms)


def test_remember_enforces_require_signatures(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    keys = tmp_path / "keys"
    identity_id = _register_identity(store, keys)
    cfg = _config(tmp_path, identity={"require_signatures": True})
    handlers = make_handlers(store, config=cfg)

    err = _error_message(
        _handle_request(
            _call(
                "ncp_remember",
                {
                    "content": "Unsigned remembered fact.",
                    "written_by": identity_id,
                    "pipeline_id": "pipe_rem",
                },
            ),
            handlers,
        )
    )
    assert "require_signatures" in err

    content = "Signed remembered fact."
    payload = canonical_authorship_payload(identity_id, content, "pipe_rem")
    signature = sign(payload, identity_id=identity_id, keystore_dir=keys)
    ok = _content(
        _handle_request(
            _call(
                "ncp_remember",
                {
                    "content": content,
                    "written_by": identity_id,
                    "pipeline_id": "pipe_rem",
                    "signature": signature,
                },
            ),
            handlers,
        )
    )
    assert ok["remembered"] is True


# ---------------------------------------------------------------------------
# 7. ncp/batch.py validation parity
# ---------------------------------------------------------------------------


def test_batch_write_memory_filters_caps_trust_and_rejects_skill_namespace(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "ncp.db")
    noisy = "repeated line\nrepeated line\nrepeated line\nkept fact"
    results = run_batch(
        [
            {
                "op": "write_memory",
                "chunk_id": "b_cap",
                "content": noisy,
                "layer": "semantic",
                "src": "agent_inferred",
                "base_trust": 1.0,
            },
            {
                "op": "write_memory",
                "chunk_id": "b_default",
                "content": "default trust for subcon_retrieved",
                "layer": "semantic",
                "src": "subcon_retrieved",
            },
            {
                "op": "write_memory",
                "chunk_id": "skl_forged",
                "content": "forged skill id",
                "layer": "semantic",
                "src": "agent_inferred",
            },
            {
                "op": "write_memory",
                "chunk_id": "b_bad_author",
                "content": "forged skill author",
                "layer": "semantic",
                "src": "agent_inferred",
                "written_by": "ncp:skill_cache:evil/skill",
            },
            {
                "op": "write_memory",
                "chunk_id": "b_bad_src",
                "content": "forged skill src",
                "layer": "semantic",
                "src": "skill_ref",
            },
        ],
        store,
    )

    assert results[0]["ok"] is True
    cap_row = _row(store, "b_cap")
    assert cap_row is not None
    assert float(cap_row["base_trust"]) == pytest.approx(0.60)
    assert cap_row["content"].count("repeated line") < 3

    assert results[1]["ok"] is True
    assert float(_row(store, "b_default")["base_trust"]) == pytest.approx(0.55)

    for idx in (2, 3, 4):
        assert results[idx]["ok"] is False
        assert "reserved" in results[idx]["error"].lower()
