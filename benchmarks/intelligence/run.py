"""Paired replay of a simulated class, small PR review: the fixed budget against the candidate.

No model is called. The knowledge, the reviews and what each review needs are
made up from a seed, so this shows what the budget does to a context and that
the records and the comparison work. It cannot show what a review costs or
whether it would succeed: the tokens are NCP's own estimate of the context,
and "success" only means that everything the review needed was in it.

    python benchmarks/intelligence/run.py [--backend sqlite|pgvector] [--output results.json]

pgvector needs NCP_PGVECTOR_DSN and NCP_REDIS_URL, and makes and drops a schema of its own.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

from ncp.config import load_config
from ncp.intelligence.evaluate import compare, unused
from ncp.intelligence.tracing import ledger_for
from ncp.mcp.server import make_handlers
from ncp.stores.sqlite import SQLiteStore
from ncp.types import SubconsciousChunk

# Enough that at least 30 of them succeed: before that the candidate cuts nothing.
TRAIN, HELD_OUT = 90, 30
TASK_CLASS = "pr_review.small"
TOPICS = ("retry", "cache", "schema", "login", "upload", "invoice", "search", "export")
CONFIG = """
[intelligence]
enabled = true
workspace_id = "bench"
project_id = "small-pr-review"
candidate_enabled = true
min_samples = 30
"""


@contextmanager
def open_store(backend: str, folder: Path) -> Iterator[Any]:
    if backend == "sqlite":
        yield SQLiteStore(folder / "ncp.db")
        return
    import psycopg
    import redis

    from ncp.stores.pgvector import PgvectorStore

    dsn, url, schema = os.environ["NCP_PGVECTOR_DSN"], os.environ["NCP_REDIS_URL"], f"ncp_bench_{uuid4().hex[:8]}"
    try:
        yield PgvectorStore(dsn, schema=schema, table_prefix="t_", redis_url=url, redis_stream=f"ncp:bench:{schema}",
                            config=load_config(cwd=folder))
    finally:
        with psycopg.connect(dsn, autocommit=True) as connection:
            connection.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        client = redis.Redis.from_url(url)
        for key in client.scan_iter(f"*{schema}*"):
            client.delete(key)
        client.close()


def prepare(store: Any, case: str, rng: random.Random) -> list[str]:
    """One pull request: the policy, eight notes about its files, and which one to three of those the review needs."""
    topic = rng.choice(TOPICS)
    needed = set(rng.sample(range(8), rng.choice((1, 1, 2, 3))))

    def write(name: str, text: str) -> None:
        store.write(SubconsciousChunk(
            chunk_id=f"{case}-{name}", layer="semantic", src="tool_result", pipeline_id=case, content=text,
            base_trust=0.8, created_at=1_700_000_000.0))

    write("policy", "Nobody approves their own change, and every claim names the line it rests on.")
    for n in range(8):
        # A needed note says more about the topic, so it tends to rank higher. That is all retrieval can tell.
        about = [topic, "patch"] * (3 if n in needed else rng.choice((0, 1, 1, 2)))
        words = about + [f"{rng.choice(('line', 'call', 'test'))}{rng.randrange(1000)}" for _ in range(rng.randint(25, 60))]
        rng.shuffle(words)
        write(f"note{n}", " ".join(words))
    return [topic, *(f"{case}-note{n}" for n in sorted(needed))]


def review(handlers: Any, case: str, topic: str, needed: list[str], variant: str, evaluation: dict[str, Any] | None) -> None:
    shown = handlers["ncp_get_context"]({
        "agent_id": "reviewer", "role": "review", "task": f"{topic}_patch", "slot": "review", "intent": "review",
        "pipeline_id": case, "session_id": f"{case}-{variant}", "k": 9, "diversity_limit": 9, "max_tokens": 840,
        "trace": {"task_id": case, "run_id": variant, "task_class": TASK_CLASS, "variant": variant,
                  "required_ids": [f"{case}-policy"]}})
    record = shown["retrieval"]
    assert record["payload"]["variant"] == variant
    given = {item["item_id"] for item in record["payload"]["items"]}
    used = sorted({*needed, f"{case}-policy"} & given)
    answer = handlers["ncp_intelligence_report"]({"pipeline_id": case, "record": {
        **record, "kind": "outcome", "record_id": f"outcome-{case}-{variant}", "payload": {
            "retrieval_ids": [record["record_id"]], "task_class": TASK_CLASS, "variant": variant, "attempt_id": "1",
            "result": "success" if set(needed) <= given else "failure", "used_ids": used, "verified_ids": None,
            "retries": 0, "corrections": 0, "elapsed_ms": 0, "cache_state": "cold", "provider": "simulated",
            "usage": {"mode": "estimated", "estimate_method": "chars_div4", "input_tokens": record["payload"]["context_tokens"], "output_tokens": 0},
            "evaluation": evaluation}}})
    assert answer == {"status": "accepted"}, answer


def run(backend: str, seed: int) -> dict[str, Any]:
    rng = random.Random(seed)
    with tempfile.TemporaryDirectory() as name:
        folder = Path(name)
        (folder / ".ncp").mkdir()
        (folder / ".ncp" / "config.toml").write_text(CONFIG)
        config = load_config(cwd=folder)
        with open_store(backend, folder) as store:
            handlers = make_handlers(store, config=config)
            for n in range(TRAIN):  # Ordinary work, from which the candidate learns.
                topic, *needed = prepare(store, f"train{n}", rng)
                review(handlers, f"train{n}", topic, needed, "fixed", None)
            for n in range(HELD_OUT):
                case = f"held{n}"
                topic, *needed = prepare(store, case, rng)
                order = ["fixed", "candidate"] if n % 2 == 0 else ["candidate", "fixed"]
                for position, variant in enumerate(order, 1):
                    review(handlers, case, topic, needed, variant, {"case_id": case, "order": position, "split": "holdout"})
        records = ledger_for(config).records()
    [comparison] = compare(records)
    return {"backend": backend, "seed": seed, "unused": unused(records), "comparison": comparison}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--backend", choices=("sqlite", "pgvector"), default="sqlite")
    parser.add_argument("--seed", type=int, action="append", help="may be repeated (default: 1, 2, 3)")
    parser.add_argument("--output", type=Path)
    options = parser.parse_args()
    report = {
        "simulated": True, "tokens": "NCP's estimate of the context alone", "train": TRAIN, "held_out": HELD_OUT,
        "runs": [run(options.backend, seed) for seed in options.seed or (1, 2, 3)]}
    text = json.dumps(report, indent=2) + "\n"
    if options.output:
        options.output.write_text(text)
    print(text, end="")


if __name__ == "__main__":
    main()
