"""How long the shared word matcher takes, next to the one before it that split text at spaces only.

    python -m benchmarks.retrieval.lexical_speed [--chunks N ...]

It prints JSON after about a minute; 10,000 chunks take as long again. There is no limit and no test on the times: compare runs on one machine.
"""

from __future__ import annotations

import argparse
import json
import math
import platform
import random
import sqlite3
import statistics
import sys
import time
from collections.abc import Callable

from rank_bm25 import BM25Okapi

from ncp.stores.retrieval import build_lexical_candidates

CHUNKS = (1_000, 2_500, 5_000)
WORDS_PER_CHUNK = 80
WARM_UPS, RUNS = 2, 20
QUERIES = {
    "plain words": "retry the payment when the refund queue is full",
    "multiword identifiers": "fix_payment_bug ncp/stores/retrieval.py refund_queue.retry build-lexical-candidates",
}


def corpus(chunks: int, *, accents: bool) -> list[str]:
    rng = random.Random(7)
    known = " ".join(QUERIES.values()).split()
    words = known + [f"word{n}" for n in range(3_000)] + [f"some_name_{n}" for n in range(300)]
    if accents:
        words += [f"caf\u00e9{n}" for n in range(300)]
    return [" ".join(rng.choices(words, k=WORDS_PER_CHUNK)) + "." for _ in range(chunks)]


def split_at_spaces(text: str, documents: list[str]) -> list[float]:
    """The matcher of NCP 1.9.7, without its last, cheap step."""
    return list(BM25Okapi([document.lower().split() for document in documents]).get_scores(text.split()))


def measure(match: Callable[[str, list[str]], object], query: str, documents: list[str]) -> dict[str, float]:
    times = []
    for number in range(WARM_UPS + RUNS):
        start = time.perf_counter()
        match(query, documents)
        if number >= WARM_UPS:
            times.append((time.perf_counter() - start) * 1000)
    times.sort()
    return {"median_ms": round(statistics.median(times), 1), "p95_ms": round(times[math.ceil(0.95 * RUNS) - 1], 1)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--chunks", type=int, nargs="+", default=CHUNKS)
    rows = []
    for chunks in parser.parse_args().chunks:
        for text, accents in (("ASCII", False), ("with accents", True)):
            documents = corpus(chunks, accents=accents)
            for name, query in QUERIES.items():
                rows.append({
                    "chunks": chunks, "text": text, "query": name,
                    "now": measure(build_lexical_candidates, query, documents),
                    "split_at_spaces": measure(split_at_spaces, query, documents),
                })
                print(rows[-1], file=sys.stderr)
    print(json.dumps({
        "python": platform.python_version(), "machine": f"{platform.system()} {platform.machine()}",
        "sqlite": sqlite3.sqlite_version, "words_per_chunk": WORDS_PER_CHUNK, "warm_ups": WARM_UPS, "runs": RUNS,
        "results": rows,
    }, indent=1))


if __name__ == "__main__":
    main()
