"""Shared clustering and merge logic for consolidation passes."""

from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from difflib import SequenceMatcher
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ncp.types import SubconsciousChunk


def split_current_and_historical(
    chunks: list[SubconsciousChunk], *, now: float | None = None
) -> tuple[list[SubconsciousChunk], list[SubconsciousChunk]]:
    """Partition chunks into (current, historical).

    Mirrors the retrieval definition of "current" (``superseded_by IS NULL AND
    (valid_to IS NULL OR valid_to > now)``). Historical chunks -- superseded
    versions or ones whose validity window has closed -- are retained for
    ``as_of`` queries and must never be merged, either as keeper or loser.
    """
    ts = time.time() if now is None else now
    current: list[SubconsciousChunk] = []
    historical: list[SubconsciousChunk] = []
    for chunk in chunks:
        superseded = getattr(chunk, "superseded_by", None) is not None
        valid_to = getattr(chunk, "valid_to", None)
        expired = valid_to is not None and valid_to <= ts
        (historical if superseded or expired else current).append(chunk)
    return current, historical


_BM25_CLUSTER_MIN = 5  # use BM25 for clusters >= this size; SequenceMatcher below


def cluster_by_tags(chunks: list[SubconsciousChunk]) -> list[list[SubconsciousChunk]]:
    """Group chunks into clusters by (layer, zone, pipeline_id, scope).

    Only chunks within the same cluster are merge candidates; including
    ``scope`` prevents a ``pipeline``-scoped chunk from merging with a
    ``global``-scoped chunk (P0-B MemoryPolicy invariant).
    """
    buckets: dict[tuple[str, str, str | None, str], list[SubconsciousChunk]] = {}
    for chunk in chunks:
        key = (chunk.layer, chunk.zone, chunk.pipeline_id, chunk.scope)
        buckets.setdefault(key, []).append(chunk)
    return [group for group in buckets.values() if len(group) > 1]


def score_pair(a: SubconsciousChunk, b: SubconsciousChunk, cluster_size: int) -> float:
    """Return similarity score [0, 1] between two chunks.

    Uses BM25 for large clusters (avoids SequenceMatcher's O(n²) cost at scale)
    and SequenceMatcher for small ones (BM25 is noisy on tiny corpora).
    """
    if cluster_size >= _BM25_CLUSTER_MIN:
        return bm25_similarity(a.content, b.content, cluster_size)
    return SequenceMatcher(None, a.content, b.content).ratio()


def bm25_similarity(text_a: str, text_b: str, corpus_size: int) -> float:
    """Approximate normalized BM25 similarity between two texts.

    Tokenises both texts, builds a tiny 2-doc corpus, scores text_b against
    text_a's terms, and normalises by the self-score of text_a.
    """
    try:
        from rank_bm25 import BM25Okapi
    except ModuleNotFoundError:  # pragma: no cover
        return SequenceMatcher(None, text_a, text_b).ratio()

    tokens_a = text_a.lower().split()
    tokens_b = text_b.lower().split()
    if not tokens_a or not tokens_b:
        return 0.0

    # Pad corpus to at least corpus_size docs so IDF doesn't collapse
    padding = [["_pad_"] for _ in range(max(0, corpus_size - 2))]
    corpus = [tokens_a, tokens_b, *padding]
    bm25 = BM25Okapi(corpus)

    scores = bm25.get_scores(tokens_a)
    self_score = float(scores[0])
    cross_score = float(scores[1])

    if self_score <= 0.0:
        return 0.0
    return min(1.0, cross_score / self_score)


_bm25_similarity = bm25_similarity


def merged_dissent_count(counts: dict[str, int], dissenters: dict[str, set[str]]) -> int:
    """``dissent_count`` for a consolidation keeper.

    ``counts`` and ``dissenters`` hold each merged chunk's counter and the
    identities ``dissent_log`` records against it. An identity counts once
    across the whole group, so dissenting against several near-duplicates cannot
    stack penalties. Counts with no log row (anonymous dissent) are all kept.
    """
    logged = {cid: min(count, len(dissenters.get(cid, ()))) for cid, count in counts.items()}
    unlogged = sum(counts.values()) - sum(logged.values())
    identities: set[str] = set().union(*dissenters.values()) if dissenters else set()
    return unlogged + min(sum(logged.values()), len(identities))


def select_authoritative(candidates: list[SubconsciousChunk]) -> SubconsciousChunk:
    """Pick the chunk to keep: highest base_trust, tie-break by lowest age_seconds (newest)."""
    return max(candidates, key=lambda c: (c.base_trust, -c.age_seconds))


def find_merge_candidates(
    cluster: list[SubconsciousChunk],
    *,
    similarity_threshold: float,
) -> list[tuple[SubconsciousChunk, list[SubconsciousChunk]]]:
    """Return (authoritative_chunk, [chunks_to_merge_away]) pairs for a cluster.

    Uses a greedy union-find approach: once a chunk is absorbed into a group
    it cannot be the authoritative chunk of another group. Pairs that are not
    ``_mergeable`` (opposite claim polarity, or disjoint validity windows) are
    never grouped however similar their wording, so a merge only ever joins
    claims that say the same thing about the same time.
    """
    n = len(cluster)
    absorbed: set[str] = set()
    groups: list[list[SubconsciousChunk]] = []

    for i in range(n):
        if cluster[i].chunk_id in absorbed:
            continue
        group = [cluster[i]]
        for j in range(i + 1, n):
            if cluster[j].chunk_id in absorbed:
                continue
            if not _mergeable(cluster[i], cluster[j]):
                continue
            sim = score_pair(cluster[i], cluster[j], n)
            if sim >= similarity_threshold:
                group.append(cluster[j])
                absorbed.add(cluster[j].chunk_id)
        if len(group) > 1:
            groups.append(group)

    result = []
    for group in groups:
        keeper = select_authoritative(group)
        losers = [c for c in group if c.chunk_id != keeper.chunk_id]
        result.append((keeper, losers))
    return result


# Deterministic, no-model-call contradiction cue: a hand-picked set of
# reversal/closure phrases common in bug-triage and status-report language
# ("already fixed", "no longer reproduces", "still throws"). Similarity
# alone cannot separate "same claim, different wording" from "opposite
# claim, similar wording" -- two paraphrases of one finding can score just
# as low on lexical similarity as two genuinely different claims about the
# same topic, so a plain similarity band produces false positives on real
# paraphrase variance. Requiring one side (and not the other) of a
# same-cluster pair to carry a reversal cue is a narrower, more honest
# signal for "this looks like a status reversal, worth a second look" --
# still a heuristic, not semantic entailment, and still just surfaced for
# the reading agent to judge, never resolved by NCP itself.
_CONTRADICTION_CUES: tuple[str, ...] = (
    "already",
    "no longer",
    "not reproducible",
    "cannot reproduce",
    "can't reproduce",
    "was fixed",
    "is fixed",
    "has been fixed",
    "did not resolve",
    "didn't resolve",
    "does not resolve",
    "not resolved",
    "false positive",
    "not a bug",
    "not an issue",
    "still throws",
    "still fails",
    "still broken",
)


def _has_reversal_cue(content: str, cues: tuple[str, ...] = _CONTRADICTION_CUES) -> bool:
    lowered = content.lower()
    return any(cue in lowered for cue in cues)


# _CONTRADICTION_CUES split by which way they point, so "already fixed" and
# "still throws" -- both cues -- are recognised as opposite claims.
_PERSISTENCE_CUES: tuple[str, ...] = (
    "still throws",
    "still fails",
    "still broken",
    "did not resolve",
    "didn't resolve",
    "does not resolve",
    "not resolved",
)
_RESOLUTION_CUES: tuple[str, ...] = tuple(c for c in _CONTRADICTION_CUES if c not in _PERSISTENCE_CUES)
_NEGATION_RE = re.compile(r"\b(?:not|never|cannot|\w+n't)\b")


def claim_polarity(content: str) -> tuple[bool, bool, bool]:
    """Deterministic (resolved, persists, negated) cue signature of a claim.

    Two claims whose signatures differ may be opposite statements about the
    same thing even when their wording is nearly identical ("X still
    reproduces" / "X no longer reproduces", "retries on 429" / "does not
    retry on 429"). A heuristic, not entailment.
    """
    lowered = content.lower()
    return (
        any(cue in lowered for cue in _RESOLUTION_CUES),
        any(cue in lowered for cue in _PERSISTENCE_CUES),
        _NEGATION_RE.search(lowered) is not None,
    )


_NUMBER_RE = re.compile(r"\d+(?:\.\d+)?")


def claim_values(content: str) -> tuple[str, ...]:
    """The numeric values a claim states, in order ("v2", "3 retries", "port 8080")."""
    return tuple(_NUMBER_RE.findall(content))


_WORD_RE = re.compile(r"[a-z0-9]+")
_STOPWORDS = frozenset(
    "a an the this that these those is are was were be been being am of in on at to for from by with as "
    "and or but if then so it its it's there here has have had do does did will would can could should "
    "may might must shall into onto over under than too very just also again still only".split()
)
_STEM_SUFFIXES = ("ing", "ied", "ies", "ed", "es", "s", "d")
# A correction rewrites one or two words; beyond this a text is being reworded.
_MAX_VALUE_SUBSTITUTIONS = 2


def _stem(word: str) -> str:
    """Cheap inflection stripper: retries/retried -> retry, paged/pages -> page."""
    for suffix in _STEM_SUFFIXES:
        if word.endswith(suffix) and len(word) - len(suffix) >= 3:
            stem = word[: -len(suffix)]
            return stem + "y" if suffix in ("ies", "ied") else stem
    return word


def _same_word(a: str, b: str) -> bool:
    """Whether two lowercase tokens are one word up to inflection."""
    if a == b:
        return True
    sa, sb = _stem(a), _stem(b)
    if sa == sb:
        return True
    short, long_ = sorted((sa, sb), key=len)
    return len(short) >= 3 and len(long_) - len(short) <= 1 and long_.startswith(short)


def claim_value_substitutions(a: str, b: str) -> int:
    """Count content words substituted at aligned positions of two same-length texts.

    Counts positions where the lowercase word tokens of ``a`` and ``b`` differ
    and neither token is a stopword, contains a digit (numbers are compared by
    ``claim_values``) or is an inflection of the other. Returns 0 when the
    token counts differ (added filler, removed clauses) or the texts hold the
    same words in another order, so only "same sentence, one word swapped"
    registers: "deploys on Friday morning" vs "deploys on Tuesday morning".
    """
    ta, tb = _WORD_RE.findall(a.lower()), _WORD_RE.findall(b.lower())
    if len(ta) != len(tb) or sorted(ta) == sorted(tb):
        return 0
    return sum(
        1
        for x, y in zip(ta, tb, strict=True)
        if x != y
        and x not in _STOPWORDS and y not in _STOPWORDS
        and not (any(c.isdigit() for c in x) or any(c.isdigit() for c in y))
        and not _same_word(x, y)
    )


def same_claim_shape(a: str, b: str) -> bool:
    """Whether two texts can be the same claim: equal numeric values and polarity.

    Text similarity alone cannot tell "fact version v1" from "fact version
    v2" or "retries 3 times" from "retries 5 times" -- a corrected value is a
    one-character edit. Dedup, consolidation and fan-in merging all require
    this before treating two texts as one.
    """
    return claim_values(a) == claim_values(b) and claim_polarity(a) == claim_polarity(b)


def is_near_duplicate(a: str, b: str, *, threshold: float = 0.92) -> bool:
    """Write-time dedup predicate shared by every store backend.

    On top of ``same_claim_shape`` it also refuses to call two texts the same
    claim when one or two content words were swapped in an otherwise identical
    sentence (``claim_value_substitutions``): "deploys on Friday morning" and
    "deploys on Tuesday morning" are a value conflict, not a rewording, and
    dropping the second at write time loses a correction. Consolidation and
    fan-in merging deliberately keep the looser ``same_claim_shape`` rule: they
    run at a lower similarity threshold on already-stored chunks, where
    treating every one-word difference as distinct would stop them merging
    paraphrases at all.
    """
    return (
        same_claim_shape(a, b)
        and not 1 <= claim_value_substitutions(a, b) <= _MAX_VALUE_SUBSTITUTIONS
        and SequenceMatcher(None, a, b).ratio() > threshold
    )


def _windows_overlap(a: SubconsciousChunk, b: SubconsciousChunk) -> bool:
    """Whether two validity windows ([valid_from, valid_to), None = open) intersect."""
    if a.valid_to is not None and b.valid_from is not None and a.valid_to <= b.valid_from:
        return False
    if b.valid_to is not None and a.valid_from is not None and b.valid_to <= a.valid_from:
        return False
    return True


def _mergeable(a: SubconsciousChunk, b: SubconsciousChunk) -> bool:
    return same_claim_shape(a.content, b.content) and _windows_overlap(a, b)


@dataclass(slots=True)
class ReduceResult:
    """Result of a fan-in reduction pass over one turn's candidate chunks.

    ``kept`` preserves input order for chunks that were not absorbed into a
    merge; merged-away and contradicting chunks are reported by id so a
    caller can log or surface them without re-deriving the clustering.
    """

    kept: list[SubconsciousChunk]
    merged_away: list[tuple[str, str]] = field(default_factory=list)  # (loser_id, keeper_id)
    contradictions: list[tuple[str, str]] = field(default_factory=list)  # (chunk_id_a, chunk_id_b)
    dropped_malformed: list[str] = field(default_factory=list)


def reduce_candidates(
    chunks: list[SubconsciousChunk],
    *,
    similarity_threshold: float,
    contradict_floor: float,
    min_cluster: int,
) -> ReduceResult:
    """Deterministic fan-in reducer for many-workers-to-one-reader candidate sets.

    Drops malformed (empty/whitespace-only) candidates, clusters the rest by
    ``(layer, zone, pipeline_id)`` same as ``consolidate()``, and within any
    cluster at or above ``min_cluster`` in size: merges near-duplicate claims
    down to the highest-trust version (``find_merge_candidates`` /
    ``select_authoritative``), and flags surviving same-cluster pairs as
    contradictions when their similarity clears ``contradict_floor`` (related
    enough to plausibly be about the same thing) but stays below
    ``similarity_threshold`` (not similar enough to merge) *and* exactly one
    side carries a reversal cue the other lacks (``_has_reversal_cue`` --
    "already fixed", "no longer reproduces", "still throws", ...). The
    similarity band alone is not a reliable contradiction signal: two
    paraphrases of the same finding can score just as low as two genuinely
    different claims, so the cue requirement is what actually discriminates
    "status reversal" from "different wording." Grouping and dropping
    duplicates is a deterministic code decision; NCP never resolves a
    contradiction itself, it only surfaces the pair for the reading agent to
    reason about.

    Clusters smaller than ``min_cluster`` pass through unchanged: this is a
    fan-in reducer for genuine high-fanout bursts, not a general dedup pass
    (``consolidate()`` already covers that case as an explicit maintenance
    operation).
    """
    malformed_ids = [c.chunk_id for c in chunks if not c.content.strip()]
    well_formed = [c for c in chunks if c.content.strip()]

    clusters = cluster_by_tags(well_formed)
    clustered_ids = {c.chunk_id for cluster in clusters for c in cluster}
    kept: list[SubconsciousChunk] = [c for c in well_formed if c.chunk_id not in clustered_ids]
    merged_away: list[tuple[str, str]] = []
    contradictions: list[tuple[str, str]] = []

    for cluster in clusters:
        if len(cluster) < min_cluster:
            kept.extend(cluster)
            continue

        merges = find_merge_candidates(cluster, similarity_threshold=similarity_threshold)
        absorbed_ids = {
            c.chunk_id for _, losers in merges for c in losers
        } | {keeper.chunk_id for keeper, _ in merges}
        for keeper, losers in merges:
            merged_away.extend((loser.chunk_id, keeper.chunk_id) for loser in losers)

        standing = [keeper for keeper, _ in merges] + [c for c in cluster if c.chunk_id not in absorbed_ids]
        kept.extend(standing)

        # Contradiction-first: merging never joins opposite-polarity claims,
        # so every such pair is still standing here -- including near-
        # identical ones, which are the strongest contradiction signal.
        # Claims about disjoint time windows are both kept, not flagged.
        for i in range(len(standing)):
            for j in range(i + 1, len(standing)):
                left, right = standing[i], standing[j]
                if claim_polarity(left.content) == claim_polarity(right.content):
                    continue
                if not _windows_overlap(left, right):
                    continue
                if score_pair(left, right, len(cluster)) >= contradict_floor:
                    contradictions.append((left.chunk_id, right.chunk_id))

    return ReduceResult(
        kept=kept,
        merged_away=merged_away,
        contradictions=contradictions,
        dropped_malformed=malformed_ids,
    )
