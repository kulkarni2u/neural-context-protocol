"""Secrets are taken out before anything is stored. A net with holes: it knows the usual shapes, not every secret."""

from __future__ import annotations

import re

from ncp.agent_handoff import _redact_secrets

_MARK = "[REDACTED]"
# Shapes that are never an ordinary word, path or symbol.
_TOKENS = (
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}\b"),
    re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"),
    re.compile(r"\bglpat-[A-Za-z0-9_-]{16,}\b"),
    re.compile(r"\bsk-[A-Za-z0-9_-]{16,}\b"),
    re.compile(r"\bsk_(?:live|test)_[A-Za-z0-9]{10,}\b"),
    re.compile(r"\bAIza[A-Za-z0-9_-]{30,}\b"),
    re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"),
    re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*"),
    re.compile(r"(?<=://)[^/\s:@]*:[^/\s@]+(?=@)"),
)


def redact(text: str) -> tuple[str, int]:
    """``(text, how many places were taken out)``."""
    before = text.count(_MARK)
    for pattern in _TOKENS:
        text = pattern.sub(_MARK, text)
    text = _redact_secrets(text)
    return text, max(0, text.count(_MARK) - before)


def looks_secret(value: str) -> bool:
    return any(pattern.search(value) for pattern in _TOKENS)
