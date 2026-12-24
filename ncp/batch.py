"""Batch / non-interactive JSONL processor for NCP operations."""

from __future__ import annotations

from typing import Any, Callable, Iterable

from ncp.chunker import filter_content
from ncp.skill_cache import SKILL_AUTHOR_PREFIX, is_reserved_skill_identity
from ncp.stores.base import BaseStore
from ncp.types import SubconsciousChunk, Whisper

_SRC_TRUST_CEILING: dict[str, float] = {
    "user_verified": 0.95,
    "tool_result": 0.80,
    "synthesis": 0.70,
    "agent_inferred": 0.60,
    "subcon_retrieved": 0.55,
    "skill_ref": 0.60,
}
_UNKNOWN_SRC_TRUST = 0.70


def run_batch(
    operations: Iterable[dict[str, Any]],
    store: BaseStore,
    *,
    dry_run: bool = False,
    stop_on_error: bool = False,
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for op in operations:
        result = _dispatch(op, store, dry_run=dry_run)
        results.append(result)
        if stop_on_error and not result.get("ok", False):
            break
    return results


def _dispatch(
    op: dict[str, Any],
    store: BaseStore,
    *,
    dry_run: bool,
) -> dict[str, Any]:
    op_name = op.get("op", "")
    if "error" in op and op.get("ok") is False:
        return dict(op)
    handler = _HANDLERS.get(op_name)
    if handler is None:
        return {"op": op_name, "ok": False, "error": "unknown op"}
    try:
        return handler(op, store, dry_run=dry_run)
    except Exception as exc:
        return {"op": op_name, "ok": False, "error": str(exc)}


def _handle_write_memory(
    op: dict[str, Any],
    store: BaseStore,
    *,
    dry_run: bool,
) -> dict[str, Any]:
    written_by = str(op.get("written_by", "batch_agent"))
    src = str(op["src"])
    chunk_id = op.get("chunk_id")
    if is_reserved_skill_identity(
        written_by=written_by,
        chunk_id=None if chunk_id is None else str(chunk_id),
    ):
        raise ValueError(
            f"batch write_memory rejected: written_by/chunk_id lies in the reserved skill-cache namespace "
            f"({SKILL_AUTHOR_PREFIX!r} / 'skl_')"
        )
    if src == "skill_ref":
        raise ValueError(
            "batch write_memory rejected: src='skill_ref' is reserved for skill registration"
        )
    filtered = filter_content(str(op["content"]))
    src_ceiling = _SRC_TRUST_CEILING.get(src, _UNKNOWN_SRC_TRUST)
    if "base_trust" in op and op["base_trust"] is not None:
        raw_trust = float(op["base_trust"])
        base_trust = min(src_ceiling, max(0.0, raw_trust))
    else:
        base_trust = src_ceiling
    kwargs: dict[str, Any] = {
        "content": filtered.filtered,
        "layer": op["layer"],
        "src": src,
        "written_by": written_by,
        "pipeline_id": op.get("pipeline_id"),
        "base_trust": base_trust,
    }
    if "chunk_id" in op:
        kwargs["chunk_id"] = chunk_id
    chunk = SubconsciousChunk(**kwargs)
    if dry_run:
        return {"op": "write_memory", "ok": True, "chunk_id": chunk.chunk_id, "written": False}
    written = store.write(chunk)
    return {"op": "write_memory", "ok": True, "chunk_id": chunk.chunk_id, "written": written}


def _handle_emit_whisper(
    op: dict[str, Any],
    store: BaseStore,
    *,
    dry_run: bool,
) -> dict[str, Any]:
    whisper = Whisper(
        from_agent=op["from_agent"],
        target=op["to"],
        whisper_type=op["whisper_type"],
        payload=op["payload"],
        confidence=op.get("confidence", 0.8),
        pipeline_id=op.get("pipeline_id"),
    )
    if not dry_run:
        store.emit_whisper(whisper)
    return {"op": "emit_whisper", "ok": True}


def _handle_query(
    op: dict[str, Any],
    store: BaseStore,
    *,
    dry_run: bool,
) -> dict[str, Any]:
    k = op.get("k", 4)
    pipeline_id = op.get("pipeline_id")
    results = store.query(op["text"], k=k, pipeline_id=pipeline_id)
    serialized = [
        {
            "chunk_id": chunk.chunk_id,
            "relevance": chunk.relevance,
            "content": chunk.content,
            "layer": chunk.layer,
            "base_trust": chunk.base_trust,
        }
        for chunk in results
    ]
    return {"op": "query", "ok": True, "results": serialized}


def _handle_consolidate(
    op: dict[str, Any],
    store: BaseStore,
    *,
    dry_run: bool,
) -> dict[str, Any]:
    pipeline_id = op.get("pipeline_id")
    effective_dry_run = dry_run or op.get("dry_run", False)
    report = store.consolidate(pipeline_id=pipeline_id, dry_run=effective_dry_run)
    return {
        "op": "consolidate",
        "ok": True,
        "merged": report.merged,
        "tombstoned": report.tombstoned,
        "clusters_scanned": report.clusters_scanned,
        "duration_seconds": report.duration_seconds,
    }


def _handle_calibrate(
    op: dict[str, Any],
    store: BaseStore,
    *,
    dry_run: bool,
) -> dict[str, Any]:
    pipeline_id = op.get("pipeline_id")
    effective_dry_run = dry_run or op.get("dry_run", False)
    report = store.calibrate(pipeline_id=pipeline_id, dry_run=effective_dry_run)
    return {
        "op": "calibrate",
        "ok": True,
        "adjusted": report.adjusted,
        "protected": report.protected,
        "duration_seconds": report.duration_seconds,
    }


_HANDLERS: dict[str, Callable[..., dict[str, Any]]] = {
    "write_memory": _handle_write_memory,
    "emit_whisper": _handle_emit_whisper,
    "query": _handle_query,
    "consolidate": _handle_consolidate,
    "calibrate": _handle_calibrate,
}
