"""Pidgin encoder for assembled NCP context blocks."""

from __future__ import annotations

import json
import re
import time
from collections.abc import Mapping, Sequence

from .types import BudgetContext, ConsciousBlock, SubconsciousChunk, Whisper


_WIRE_LINE_RE = re.compile(
    r"^(?:\[NCP:|chunk:|wsp(?:\s|$)|src:|trust:|from:|to:|t:|c:|age:"
    r"|note:|verified:|distilled:|raw_ref:|owns:|must-not:|skills:"
    r"|id:|re:|th:|task:|drift_score:|score:|layer:)"
)


def _fmt_float(value: float) -> str:
    return f"{value:.1f}"


def _fmt_compact_list(values: Sequence[str]) -> str:
    return f"[{','.join(values)}]"


def _fmt_recent_list(values: Sequence[str]) -> str:
    return f"[{' | '.join(values)}]"


def _indent_block(value: str) -> str:
    return "\n".join(f"  {_escape_wire_line(line)}" for line in value.splitlines() or [""])


def _escape_wire_line(line: str) -> str:
    leading = line[: len(line) - len(line.lstrip())]
    stripped = line.lstrip()
    if _WIRE_LINE_RE.match(stripped):
        return f"{leading}\\{stripped}"
    return line


def _escape_payload_value(value: str) -> str:
    return "\\n".join(_escape_wire_line(line) for line in value.splitlines() or [""])


def _fmt_age_bucket(age_seconds: int) -> str:
    if age_seconds < 60:
        return "<1m"
    if age_seconds < 3600:
        return f"{age_seconds // 60}m"
    if age_seconds < 86400:
        return f"{age_seconds // 3600}h"
    return f"{age_seconds // 86400}d"


def _fmt_payload_value(value: object) -> str:
    if isinstance(value, list):
        return f"[{','.join(_escape_payload_value(str(item)) for item in value)}]"
    if isinstance(value, dict):
        return _escape_payload_value(json.dumps(value, separators=(",", ":")))
    return _escape_payload_value(str(value))


class EncodedContext(str):
    """The assembled context string plus the offsets of its sections.

    ``offsets`` maps a section label (``conscious``, ``subconscious``,
    ``ontology``, ``whispers``, ``budget``) to its start index in the string.
    ``volatile_offset`` is where the turn-varying tail begins (whispers when
    present, else the budget block), so a provider adapter can place a cache
    breakpoint without searching for marker text that chunk content could
    also contain.
    """

    offsets: dict[str, int]

    def __new__(cls, text: str, offsets: dict[str, int] | None = None) -> EncodedContext:
        obj = super().__new__(cls, text)
        obj.offsets = dict(offsets or {})
        return obj

    @property
    def volatile_offset(self) -> int | None:
        for label in ("whispers", "budget"):
            if label in self.offsets:
                return self.offsets[label]
        return None


class PidginEncoder:
    """Encode assembled context into the V1 NCP pidgin wire format.

    ``show_score`` (default off) prints ``score:`` in each chunk header. The
    score folds in wall-clock recency, so printing it makes the cacheable
    prefix change between turns.
    """

    def __init__(self, *, show_score: bool = False) -> None:
        self.show_score = show_score
        # Cross-turn delta: ids the receiving session already holds unchanged
        # render as a bare ``chunk:<id> seen:1`` header (set by the Assembler).
        self.seen_ids: frozenset[str] = frozenset()
        # Session-pinned trust display: chunk_id -> trust to print instead of the
        # live value, so an outcome-driven trust change does not rewrite headers
        # already sent in this session. Read-only here (the server owns the map).
        self.trust_pins: Mapping[str, float] = {}

    def assemble(
        self,
        conscious: ConsciousBlock,
        chunks: Sequence[SubconsciousChunk],
        whispers: Sequence[Whisper],
        budget: BudgetContext,
        *,
        now: float | None = None,
        contradiction_notes: Sequence[tuple[str, str]] | None = None,
        graph_text: str | None = None,
    ) -> EncodedContext:
        """Assemble the wire-format block ordering for one provider turn."""

        return self.assemble_from_parts(
            conscious_text=self._encode_conscious(conscious),
            chunk_entries=[self._encode_chunk_entry(chunk) for chunk in chunks],
            whispers_text=self._encode_whispers(whispers, now=now) if whispers else None,
            budget_text=self._encode_budget(budget),
            contradiction_notes=contradiction_notes,
            graph_text=graph_text,
        )

    def assemble_from_parts(
        self,
        *,
        conscious_text: str,
        chunk_entries: Sequence[str],
        whispers_text: str | None,
        budget_text: str,
        contradiction_notes: Sequence[tuple[str, str]] | None = None,
        graph_text: str | None = None,
    ) -> EncodedContext:
        """Assemble from already-encoded blocks/entries.

        Lets callers that re-check token budgets across many candidate
        chunks (e.g. incremental fitting) reuse already-encoded conscious,
        budget, and prior chunk-entry text instead of re-encoding the whole
        context on every candidate.

        ``contradiction_notes`` is additive: pairs of chunk ids that the
        fan-in reducer found related but divergent (see
        ``ncp.stores.consolidation.reduce_candidates``). NCP groups and
        drops duplicates itself, but a contradiction is a call for the
        reading model, not the bus -- so it's surfaced as a plain note
        appended to the subconscious block rather than resolved here.

        ``graph_text`` is the opt-in ``[NCP:ONTOLOGY]`` block (verified domain
        graph paths), placed after memory and before whispers. ``None`` (the
        default) leaves the legacy layout untouched.
        """

        blocks: list[tuple[str, str]] = [("conscious", conscious_text)]
        if chunk_entries:
            note_lines = [f"note:contradicts {a}<->{b}" for a, b in contradiction_notes or []]
            blocks.append(("subconscious", "\n".join(["[NCP:SUBCONSCIOUS]", *chunk_entries, *note_lines])))
        if graph_text is not None:
            blocks.append(("ontology", graph_text))
        if whispers_text is not None:
            blocks.append(("whispers", whispers_text))
        blocks.append(("budget", budget_text))
        offsets: dict[str, int] = {}
        position = 0
        for label, text in blocks:
            offsets[label] = position
            position += len(text) + 2
        return EncodedContext("\n\n".join(text for _, text in blocks), offsets)

    def _encode_budget(self, budget: BudgetContext) -> str:
        elapsed_seconds = int(round(budget.elapsed_seconds))
        # ``steps:N/?`` carries no information when the total is unknown.
        steps = (
            f"steps:{budget.steps_completed}/{budget.steps_total} "
            if budget.steps_total is not None
            else ""
        )
        return (
            "[NCP:BUDGET] "
            f"ctx_used:{_fmt_float(budget.ctx_used)} "
            f"{steps}"
            f"elapsed:{elapsed_seconds}s "
            f"pressure:{budget.pressure}"
        )

    def _encode_conscious(self, conscious: ConsciousBlock) -> str:
        lines = [
            "[NCP:CONSCIOUS]",
            f"id:{conscious.agent_id} role:{conscious.role} ncp_v:{conscious.ncp_v}",
            f"task:{conscious.task}",
            f"slot:{conscious.slot}",
            f"intent:{conscious.intent}",
        ]
        if conscious.owns:
            lines.append(f"owns:{_fmt_compact_list(conscious.owns)}")
        if conscious.must_not:
            lines.append(f"must-not:{_fmt_compact_list(conscious.must_not)}")
        if conscious.skills:
            lines.append("skills:" + " ".join(conscious.skills))
        slot_bits = []
        if conscious.slot_age:
            slot_bits.append(f"slot_age:{conscious.slot_age}")
        if conscious.slot_confidence < 1.0:
            slot_bits.append(f"slot_conf:{_fmt_float(conscious.slot_confidence)}")
        if slot_bits:
            lines.append(" ".join(slot_bits))
        if conscious.goal_version != 1:
            lines.append(f"goal_version:{conscious.goal_version}")
        if conscious.recent:
            lines.append(f"recent:{_fmt_recent_list(conscious.recent)}")
        if conscious.tried:
            lines.append(f"tried:{_fmt_compact_list(conscious.tried)}")
        if conscious.failed:
            lines.append(f"failed:{_fmt_compact_list(conscious.failed)}")
        if conscious.drift_score > 0.0:
            lines.append(f"drift_score:{_fmt_float(conscious.drift_score)}")
        return "\n".join(lines)

    def _encode_subconscious(self, chunks: Sequence[SubconsciousChunk]) -> str:
        return "\n".join(
            ["[NCP:SUBCONSCIOUS]", *(self._encode_chunk_entry(chunk) for chunk in chunks)]
        )

    def _encode_chunk_entry(self, chunk: SubconsciousChunk) -> str:
        if chunk.chunk_id in self.seen_ids:
            return f"chunk:{chunk.chunk_id} seen:1"
        parts = [
            f"chunk:{chunk.chunk_id}",
            f"layer:{chunk.layer}",
            *([f"score:{_fmt_float(chunk.effective_score)}"] if self.show_score else []),
            f"src:{chunk.src}",
            f"trust:{_fmt_float(self.trust_pins.get(chunk.chunk_id, chunk.base_trust))}",
        ]
        if chunk.verified:
            parts.append("verified:1")
        if chunk.distilled:
            parts.append("distilled:1")
        if chunk.raw_ref:
            parts.append(f"raw_ref:{chunk.raw_ref}")
        return " ".join(parts) + "\n" + _indent_block(chunk.content)

    def _encode_whispers(self, whispers: Sequence[Whisper], *, now: float | None) -> str:
        effective_now = time.time() if now is None else now
        return "\n".join(
            [
                "[NCP:WHISPERS]",
                *(self._encode_whisper_entry(whisper, now=effective_now) for whisper in whispers),
            ]
        )

    def _encode_whisper_entry(self, whisper: Whisper, *, now: float) -> str:
        age_seconds = max(0, int(round(now - whisper.created_at)))
        header = " ".join(
            [
                "wsp",
                f"from:{whisper.from_agent}",
                f"to:{whisper.target}",
                f"t:{whisper.whisper_type}",
                f"c:{_fmt_float(whisper.confidence)}",
                f"age:{_fmt_age_bucket(age_seconds)}",
                *self._encode_whisper_thread_tokens(whisper),
            ]
        )
        return "\n".join([header, *self._encode_whisper_payload_lines(whisper.payload)])

    def _encode_whisper_thread_tokens(self, whisper: Whisper) -> list[str]:
        """Request/reply linkage tokens; empty for unthreaded, task-less whispers.

        ``id:`` is what a receiver passes back as ``in_reply_to``; ``th:`` is
        shown only when it adds information beyond ``id``/``re``.
        """

        if whisper.thread_id is None and whisper.in_reply_to is None and whisper.task_id is None:
            return []
        tokens = [f"id:{whisper.whisper_id}"]
        if whisper.in_reply_to is not None:
            tokens.append(f"re:{whisper.in_reply_to}")
        if whisper.thread_id is not None and whisper.thread_id not in {
            whisper.whisper_id,
            whisper.in_reply_to,
        }:
            tokens.append(f"th:{whisper.thread_id}")
        if whisper.task_id is not None:
            tokens.append(f"task:{whisper.task_id}")
        return tokens

    def _encode_whisper_payload_lines(self, payload: str) -> list[str]:
        try:
            parsed = json.loads(payload)
        except (TypeError, json.JSONDecodeError):
            return [_indent_block(payload)]
        if not isinstance(parsed, dict):
            return [_indent_block(str(parsed))]
        lines: list[str] = []
        for key, value in parsed.items():
            if value in (None, "", []):
                continue
            rendered = f"{_escape_payload_value(str(key))}:{_fmt_payload_value(value)}"
            if not (str(key) == "note" and not rendered.startswith("note:contradicts")):
                rendered = _escape_wire_line(rendered)
            lines.append(f"  {rendered}")
        return lines
