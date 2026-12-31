"""Which facts a turn is about. Deterministic, and strict: a fact that merely exists in the repository is not shown.

A fact matches by a path or a symbol the turn names, in its fields or in its
text, or by at least two significant words its statement shares with the text.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass

from ncp.lifecycle.revisions import any_touches

_WORD = re.compile(r"[A-Za-z][A-Za-z0-9]*|\d+")
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:[.:]+[A-Za-z_][A-Za-z0-9_]*)*")
_PATH = re.compile(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)+|[A-Za-z0-9_-]+\.[A-Za-z][A-Za-z0-9]{0,4}\b")
_CAMEL = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")
_MIN_SHARED = 2
_MIN_SHARE = 0.25


def _stem(word: str) -> str:
    """Without the usual endings, so that round, rounds, rounded and rounding are one word."""
    if word.endswith("ies") and len(word) > 4:
        return word[:-3] + "y"
    if word.endswith("s") and not word.endswith("ss") and len(word) > 3:
        word = word[:-1]
    for ending in ("ing", "ed"):
        if word.endswith(ending) and len(word) - len(ending) >= 3:
            word = word[:-len(ending)]
            if word[-1] == word[-2] and word[-1] not in "ls":
                word = word[:-1]
            break
    return word.removesuffix("e") if len(word) > 3 else word


# Words of every ticket. Two of them in common say nothing.
_COMMON = frozenset(_stem(word) for word in (
    "a about above add adding after again all also always an and any are as at be because been before being below "
    "between both bug but by call can change changes check code could create do does done each ensure error every "
    "existing feature file files find fix fixed for from function get give given had handle has have how if "
    "implement implementation improve in into is issue it its just keep like line list make many may method might "
    "more most move must need needs never new no not now of off on once one only or other our out over please pull "
    "refactor remove rename replace request return returns run same see set should show since so some still such "
    "support task test tests than that the their them then there these they this those through ticket to too under "
    "until up update use used uses using value values want was way we were what when where whether which while who "
    "why will with without work would write you your").split())


def terms(text: str) -> frozenset[str]:
    """The significant words of a text, without their endings."""
    words = (_stem(word.lower()) for part in _CAMEL.split(text) for word in _WORD.findall(part))
    return frozenset(word for word in words if len(word) > 2 and word not in _COMMON)


@dataclass(frozen=True, slots=True)
class Question:
    """What one turn is about."""

    paths: tuple[str, ...]
    symbols: frozenset[str]
    named: frozenset[str]
    words: frozenset[str]

    @classmethod
    def of(cls, text: str, paths: Iterable[str], symbols: Iterable[str]) -> Question:
        named = {name for name in _IDENTIFIER.findall(text) if "_" in name or "." in name or _CAMEL.search(name)}
        named |= {part for name in named for part in re.split(r"[.:]+", name) if "_" in part or _CAMEL.search(part)}
        in_text = [match.strip(".") for match in _PATH.findall(text)]
        return cls(tuple(dict.fromkeys([*paths, *in_text])), frozenset(symbols), frozenset(named), terms(text))


@dataclass(frozen=True, slots=True)
class Match:
    score: float
    reasons: tuple[str, ...]


def match(question: Question, *, paths: Iterable[str], symbols: Iterable[str], words: frozenset[str]) -> Match | None:
    """How a fact with these paths, symbols and words answers the question, or None."""
    paths, symbols = tuple(paths), frozenset(symbols)
    reasons, score = [], 0.0
    if any_touches(question.paths, paths):
        reasons.append("path_match")
        score = 0.9
    if symbols & (question.symbols | question.named) or _last(symbols) & _last(question.symbols):
        reasons.append("symbol_match")
        score = max(score, 0.85) + 0.05
    shared = question.words & words
    share = len(shared) / max(1, min(len(question.words), len(words)))
    if len(shared) >= _MIN_SHARED and share >= _MIN_SHARE:
        reasons.append("text_match")
        score = max(score, 0.4) + 0.05 * share
    return Match(min(score, 1.0), tuple(reasons)) if reasons else None


def _last(symbols: Iterable[str]) -> frozenset[str]:
    """``billing.rounding.round_total`` and ``round_total`` are one symbol."""
    return frozenset(re.split(r"[.:#]+", symbol)[-1] for symbol in symbols)
