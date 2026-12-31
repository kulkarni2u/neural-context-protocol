"""Multi-signal retrieval policy for hybrid score fusion.

Both SQLiteStore and PgvectorStore use RetrievalPolicy to keep retrieval
behavior aligned across backends. The policy combines three signals:

  - Lexical (BM25): normalized 0-1 relevance to the query
  - Recency:        exponential decay from creation time
  - Trust:          base_trust field set at write time

Weights must sum to 1.0. Generation penalty is applied multiplicatively
after fusion so old derived chunks are demoted regardless of signal mix.
"""

from __future__ import annotations

import json
import math
import re
import unicodedata
from dataclasses import dataclass
from typing import Callable, TYPE_CHECKING, TypeVar

from rank_bm25 import BM25Okapi

if TYPE_CHECKING:
    from ncp.types import SubconsciousChunk


T = TypeVar("T")


def blend_trust(
    base_trust: float,
    reputation: tuple[float, float] | None,
    weight: float,
) -> float:
    """Blend a chunk's ``base_trust`` with its author's reputation confidence.

    Shared CAP-T4 formula used by every store backend at query time.
    ``reputation`` is the author's Beta evidence ``(alpha, beta)`` as loaded
    from the reputation table; confidence is ``alpha / (alpha + beta)``::

        blended_trust = (1 - weight) * base_trust + weight * confidence

    When ``weight`` is <= 0.0 (default config) or the author is unknown
    (``reputation`` is ``None``) the raw ``base_trust`` passes through
    unchanged. Blended results are clamped to [0.0, 1.0].
    """
    if weight <= 0.0 or reputation is None:
        return base_trust
    alpha, beta = reputation
    total = alpha + beta
    if total <= 0.0:
        return base_trust
    confidence = alpha / total
    return max(0.0, min(1.0, (1.0 - weight) * base_trust + weight * confidence))


@dataclass
class RetrievalPolicy:
    """Configurable weights for multi-signal retrieval score fusion."""

    w_lexical: float = 0.5
    w_recency: float = 0.3
    w_trust: float = 0.2
    recency_half_life_seconds: float = 14400.0  # 4-hour default
    generation_penalty_base: float = 0.9  # per-generation score multiplier

    def __post_init__(self) -> None:
        total = self.w_lexical + self.w_recency + self.w_trust
        if abs(total - 1.0) > 1e-6:
            raise ValueError(
                f"RetrievalPolicy weights must sum to 1.0, got {total:.6f}"
            )
        for name, val in (
            ("w_lexical", self.w_lexical),
            ("w_recency", self.w_recency),
            ("w_trust", self.w_trust),
        ):
            if not 0.0 <= val <= 1.0:
                raise ValueError(f"{name} must be in [0.0, 1.0], got {val}")
        if self.recency_half_life_seconds <= 0:
            raise ValueError("recency_half_life_seconds must be > 0")
        if not 0.0 < self.generation_penalty_base <= 1.0:
            raise ValueError("generation_penalty_base must be in (0.0, 1.0]")

    def score(
        self,
        *,
        bm25_normalized: float,
        age_seconds: float,
        base_trust: float,
        generation: int = 0,
        written_at_drift: float = 0.0,
    ) -> float:
        """Compute fused hybrid score for a single candidate chunk.

        Returns a value in [0, 1]. Generation penalty is applied
        multiplicatively so heavily-derived chunks are naturally demoted.
        Chunks written during high drift (written_at_drift > 0.3) are
        discounted by (1 - written_at_drift).
        """
        recency = math.exp(-0.693 * max(0.0, age_seconds) / self.recency_half_life_seconds)
        gen_penalty = self.generation_penalty_base ** max(0, generation)
        drift = max(0.0, min(1.0, written_at_drift))
        drift_penalty = 1.0 - drift if drift > 0.3 else 1.0
        fused = (
            self.w_lexical * max(0.0, min(1.0, bm25_normalized))
            + self.w_recency * recency
            + self.w_trust * max(0.0, min(1.0, base_trust))
        )
        return fused * gen_penalty * drift_penalty

    def score_with_vector(
        self,
        *,
        bm25_normalized: float,
        vector_normalized: float | None,
        age_seconds: float,
        base_trust: float,
        generation: int = 0,
        vector_mix: float = 0.5,
        written_at_drift: float = 0.0,
    ) -> float:
        """Compute hybrid score with an optional vector similarity signal.

        The existing lexical weight is preserved as the total "relevance"
        budget. When a vector score is present, lexical and vector signals are
        blended within that budget using ``vector_mix``.
        """
        if vector_normalized is None:
            return self.score(
                bm25_normalized=bm25_normalized,
                age_seconds=age_seconds,
                base_trust=base_trust,
                generation=generation,
                written_at_drift=written_at_drift,
            )

        mix = max(0.0, min(1.0, vector_mix))
        lexical = max(0.0, min(1.0, bm25_normalized))
        vector = max(0.0, min(1.0, vector_normalized))
        blended_relevance = ((1.0 - mix) * lexical) + (mix * vector)
        return self.score(
            bm25_normalized=blended_relevance,
            age_seconds=age_seconds,
            base_trust=base_trust,
            generation=generation,
            written_at_drift=written_at_drift,
        )

    def score_no_bm25(
        self,
        *,
        age_seconds: float,
        base_trust: float,
        generation: int = 0,
        written_at_drift: float = 0.0,
    ) -> float:
        """Score without BM25 for non-lexical backends.

        Weights are renormalized to (w_recency + w_trust) so the result
        stays in [0, 1] even though the lexical signal is absent.
        Generation penalty is still applied multiplicatively.
        Chunks written during high drift (written_at_drift > 0.3) are
        discounted by (1 - written_at_drift).
        """
        recency = math.exp(-0.693 * max(0.0, age_seconds) / self.recency_half_life_seconds)
        gen_penalty = self.generation_penalty_base ** max(0, generation)
        drift = max(0.0, min(1.0, written_at_drift))
        drift_penalty = 1.0 - drift if drift > 0.3 else 1.0
        w_sum = self.w_recency + self.w_trust
        if w_sum == 0.0:
            return 0.0
        fused = (
            self.w_recency * recency
            + self.w_trust * max(0.0, min(1.0, base_trust))
        ) / w_sum
        return fused * gen_penalty * drift_penalty


DEFAULT_RETRIEVAL_POLICY = RetrievalPolicy()


@dataclass(frozen=True)
class LexicalCandidate:
    """Shared lexical retrieval inputs for a single candidate row."""

    doc_tokens: list[str]
    lexical_signal: float | None


def normalize_query_terms(text: str) -> set[str]:
    """Normalize user query text into a lowercased term set."""
    return {term for term in text.lower().split() if term}


_ASCII_WORD_RE = re.compile(r"[a-z0-9]+")

# The combining marks that SQLite's tokenizer leaves out of a word. Any other mark ends it.
_LEFT_OUT = frozenset(
    chr(code)
    for code in (*range(0x300, 0x305), *range(0x306, 0x30D), 0x30F, 0x311, 0x31B, *range(0x323, 0x329), 0x32D, 0x32E,
                 0x330, 0x331)
)


class _Folding(dict[int, str]):
    """For ``str.translate``: each character as SQLite's ``unicode61`` tokenizer takes it, worked out on first use."""

    def __missing__(self, code: int) -> str:
        self[code] = folded = self._fold(chr(code))
        return folded

    @staticmethod
    def _fold(char: str) -> str:
        if char in _LEFT_OUT:
            return ""
        category = unicodedata.category(char)
        if category[0] not in "LN" and category != "Co":
            return " "
        small = char.casefold()
        if len(small) > 1:
            small = char.lower()[0]
        # Only a Latin letter with one mark loses it: "é" is "e", but "が" is not "か".
        parts = unicodedata.normalize("NFD", small)
        return parts[0] if len(parts) == 2 and parts[0].isascii() else small


_FOLDING = _Folding()


def lexical_words(text: str) -> list[str]:
    """The words of ``text`` in order, without case, punctuation and the accents of Latin letters.

    These are the words that SQLite's full-text index (FTS5, ``unicode61``) finds, so that a query matches the
    same chunks in every store. Compatibility forms stay what they are, as there: "ＡＰＩ" in full width is not
    "api". One difference is known and left: SQLite takes a character that is newer than its own Unicode tables
    (6.1, from 2012), such as "🤖" or "₽", for a letter. Here it is what Python's tables say, so it separates words.
    """
    if text.isascii():
        return _ASCII_WORD_RE.findall(text.lower())
    return text.translate(_FOLDING).split()


def lexical_query_terms(text: str) -> set[str]:
    """What a query looks for: each piece between spaces, as the words in it.

    A piece of several words, such as ``fix_payment_bug`` or ``store.py``, is one
    phrase: it matches these words in a row. A piece without any word stays as it
    is and matches nothing, unlike a blank query, which leaves every chunk in.
    """
    return {" ".join(lexical_words(piece)) or piece for piece in text.split()}


def _with_phrases(words: list[str], phrases: list[list[str]]) -> list[str]:
    """``words`` and, for each time that a phrase occurs in them, the phrase as one more term."""
    found: list[str] = []
    for phrase in phrases:
        size = len(phrase)
        found += [
            " ".join(phrase)
            for start, word in enumerate(words)
            if word == phrase[0] and words[start : start + size] == phrase
        ]
    return words + found


def lexical_signal_for_candidate(
    *,
    query_terms: set[str],
    doc_tokens: list[str],
    bm25_normalized: float,
) -> float | None:
    """Return lexical relevance budget or None when the candidate should be skipped.

    Blank queries intentionally treat every candidate as eligible and use the
    full lexical budget so trust/recency (and optional vector signals) can rank
    the current working set without accidental BM25 noise.
    """
    if not query_terms:
        return 1.0
    if not query_terms.intersection(set(doc_tokens)):
        return None
    return max(0.0, min(1.0, bm25_normalized))


def normalize_bm25_scores(raw_scores: list[float]) -> list[float]:
    """Normalize BM25 scores into [0, 1] using the max-score guard."""
    if not raw_scores:
        return []
    max_bm25 = max(raw_scores)
    if max_bm25 <= 0.0:
        return [0.0] * len(raw_scores)
    return [score / max_bm25 for score in raw_scores]


def build_lexical_candidates(text: str, documents: list[str]) -> list[LexicalCandidate]:
    """Build normalized lexical candidate signals in the input row order."""
    query_terms = lexical_query_terms(text)
    phrases = [term.split() for term in sorted(query_terms) if " " in term]
    corpus = [_with_phrases(lexical_words(document), phrases) for document in documents]
    if not corpus:
        return []
    if any(corpus):
        raw_scores = list(BM25Okapi(corpus).get_scores(sorted(query_terms)))
    else:  # Nothing but punctuation, which BM25 divides by.
        raw_scores = [0.0] * len(corpus)
    normalized_scores = normalize_bm25_scores(raw_scores)
    return [
        LexicalCandidate(
            doc_tokens=doc_tokens,
            lexical_signal=lexical_signal_for_candidate(
                query_terms=query_terms,
                doc_tokens=doc_tokens,
                bm25_normalized=normalized,
            ),
        )
        for normalized, doc_tokens in zip(normalized_scores, corpus, strict=True)
    ]


def score_trust_recency_candidate(
    policy: RetrievalPolicy,
    *,
    created_at: float,
    now: float,
    base_trust: float,
    generation: int,
    written_at_drift: float = 0.0,
) -> float:
    """Shared trust/recency-only candidate score."""
    age_seconds = max(0.0, now - created_at)
    return policy.score_no_bm25(
        age_seconds=age_seconds,
        base_trust=base_trust,
        generation=generation,
        written_at_drift=written_at_drift,
    )


def score_vector_distance(distance: float | None) -> float:
    """Convert pgvector distance into the shared [0, 1] relevance space."""
    if distance is None:
        distance = 1.0
    bounded = max(0.0, float(distance))
    return 1.0 / (1.0 + bounded)


# Every pgvector ``chunks`` column except ``embedding``. A 1536-d vector is ~20KB
# of text per row, so ranking queries compute distance in SQL and leave it behind.
PG_CHUNK_COLUMNS = (
    "chunk_id, pipeline_id, scope, zone, layer, chunk_type, content, src, written_by,"
    " caused_by, conscious_hash, evidence_id, version, supersedes, source_refs,"
    " schema_version, created_at, base_trust, generation, result_confidence,"
    " result_attempts, conditions, valid_while, expiry, owner, meta, retrieval_count,"
    " last_retrieved_at, written_at_drift, dissent_count, verified, valid_from,"
    " valid_to, superseded_by"
)


def parse_pgvector_text(body: str) -> list[float]:
    """Parse pgvector's ``[x,y,...]`` text form."""
    return [float(item) for item in json.loads(body)]


def similarity_from_cosine_distance(distance: float | None) -> float | None:
    """Map pgvector ``<=>`` to the [0, 1] hybrid vector signal.

    NULL (no stored vector) and NaN (zero vector) yield no signal.
    """
    if distance is None or math.isnan(float(distance)):
        return None
    cosine = max(-1.0, min(1.0, 1.0 - float(distance)))
    return (cosine + 1.0) / 2.0


def normalize_result_limit(k: int) -> int:
    """Normalize requested result count to the runtime minimum contract."""
    return max(1, k)


def apply_diversity_limit(
    ranked: list[T],
    *,
    k: int,
    diversity_limit: int,
    author_getter: Callable[[T], str],
) -> list[T]:
    """Trim ranked candidates using the shared author-diversity contract."""
    result_cap = normalize_result_limit(k)
    per_author_cap = max(1, diversity_limit)
    author_count: dict[str, int] = {}
    results: list[T] = []
    for item in ranked:
        author = author_getter(item)
        if author_count.get(author, 0) >= per_author_cap:
            continue
        author_count[author] = author_count.get(author, 0) + 1
        results.append(item)
        if len(results) >= result_cap:
            break
    return results


def _stable_corpus_size(pool_size: int) -> int:
    """Minimum corpus size for stable BM25 IDF.

    ``_bm25_similarity`` from consolidation needs at least 5 documents so
    that the BM25Okapi IDF floor (epsilon) stays positive.
    """
    return max(5, pool_size)


def _embedding_similarity(a: SubconsciousChunk, b: SubconsciousChunk) -> float | None:
    if a.embedding is None or b.embedding is None:
        return None
    if len(a.embedding) != len(b.embedding):
        return None
    dot = sum(left * right for left, right in zip(a.embedding, b.embedding, strict=True))
    norm_a = math.sqrt(sum(value * value for value in a.embedding))
    norm_b = math.sqrt(sum(value * value for value in b.embedding))
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return max(0.0, min(1.0, dot / (norm_a * norm_b)))


def apply_mmr_selection(
    chunks: list[SubconsciousChunk],
    *,
    query_text: str,
    diversity_lambda: float,
    chunk_cap: int,
) -> list[SubconsciousChunk]:
    """Select a diverse subset via Maximal Marginal Relevance.

    Greedy MMR selection between relevance to *query_text* and redundancy
    with already-selected chunks.  Similarity is measured via BM25 through
    the shared helper from ``ncp.stores.consolidation._bm25_similarity``.

    Parameters
    ----------
    diversity_lambda : float
        Trade-off between relevance (1.0) and diversity (0.0).
        At 1.0 the result is identical to picking top-*k* by relevance.
        At 0.7 redundant content is penalised.
    """
    if chunk_cap <= 0:
        return []
    sorted_chunks = sorted(chunks, key=lambda c: -float(c.relevance))
    if not sorted_chunks or diversity_lambda >= 1.0:
        return sorted_chunks[:chunk_cap]

    from ncp.stores.consolidation import bm25_similarity

    mix = max(0.0, min(1.0, diversity_lambda))
    corpus_sz = _stable_corpus_size(len(sorted_chunks))

    if len(sorted_chunks) <= chunk_cap:
        return sorted_chunks

    selected: list[SubconsciousChunk] = [sorted_chunks[0]]
    remaining: list[SubconsciousChunk] = sorted_chunks[1:]

    # Each remaining candidate's max similarity to the selected set only
    # ever needs the newest selection scored against it: similarities are
    # independent of round number, so max(running_max, new_sim) equals
    # recomputing similarity against every selected chunk from scratch.
    # This avoids O(chunk_cap) redundant bm25_similarity/BM25Okapi builds
    # per candidate per round.
    max_similarities: list[float] = [0.0] * len(remaining)

    while len(selected) < chunk_cap and remaining:
        newest_selected = selected[-1]
        best_idx = 0
        best_mmr = -1.0
        for i, candidate in enumerate(remaining):
            relevance = float(candidate.relevance)
            embedding_sim = _embedding_similarity(candidate, newest_selected)
            sim_to_newest = (
                embedding_sim
                if embedding_sim is not None
                else bm25_similarity(candidate.content, newest_selected.content, corpus_sz)
            )
            max_similarities[i] = max(max_similarities[i], sim_to_newest)
            mmr = mix * relevance - (1.0 - mix) * max_similarities[i]
            if mmr > best_mmr:
                best_mmr = mmr
                best_idx = i
        selected.append(remaining.pop(best_idx))
        max_similarities.pop(best_idx)

    return selected
