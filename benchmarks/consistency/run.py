#!/usr/bin/env python3
"""Consistency overlay benchmark on synthetic data.

    python -m benchmarks.consistency.run --output benchmarks/consistency/results.json

For 100, 1,000 and 10,000 registered dependencies: validation time, time to
record a change that affects every contract on one source, notification lag,
outbox backlog while delivery is budgeted, and lost or duplicated warnings
when senders crash. SQLite by default; ``--backend pgvector`` needs
NCP_PGVECTOR_DSN and NCP_REDIS_URL. Timings depend on the machine and are
reported, not gated. The exit status is 1 if a warning was lost or a
duplicate took effect.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import sqlite3
import sys
import tempfile
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

from ncp.consistency import (
    Assumption, Consistency, DeliveryPolicy, Scope, Sidecar, StaticDirectory, WalkLimits,
)
from ncp.consistency.notify import WhisperTransport
from ncp.consistency.sources import Sources
from ncp.principals import CAP_VERIFY, Principal
from ncp.stores.sqlite import SQLiteStore
from ncp.types import SubconsciousChunk

SIZES = (100, 1_000, 10_000)
PER_CONTRACT = 10  # dependencies per contract
ROUNDS = 3
BATCH = 50  # warnings per delivery pass
DAY = 86400.0


class _Crash(BaseException):
    """Stands for the process dying."""


class _CrashingTransport:
    """Delivers, then dies before the sender can record it, for every n-th warning, once each."""

    def __init__(self, inner: WhisperTransport, every: int) -> None:
        self.inner = inner
        self.every = every
        self.sends: list[tuple[str, float]] = []
        self._crashed: set[str] = set()

    def send(self, whisper: Any) -> None:
        self.inner.send(whisper)
        self.sends.append((whisper.whisper_id, time.perf_counter()))
        if len(self.sends) % self.every == 0 and whisper.whisper_id not in self._crashed:
            self._crashed.add(whisper.whisper_id)
            raise _Crash


@contextmanager
def _store(backend: str, folder: Path, size: int) -> Iterator[Any]:
    room = {"max_working_chunks": size * 4 + 1000, "gc_threshold": size * 4}
    if backend == "sqlite":
        yield SQLiteStore(folder / "ncp.db", **room)
        return
    import psycopg

    from ncp.stores.pgvector import PgvectorStore

    dsn, schema = os.environ["NCP_PGVECTOR_DSN"], f"ncp_bench_{uuid4().hex[:8]}"
    try:
        yield PgvectorStore(dsn, schema=schema, table_prefix="b_", redis_url=os.environ["NCP_REDIS_URL"],
                            redis_stream=f"ncp:bench:{schema}", **room)
    finally:
        with psycopg.connect(dsn, autocommit=True) as connection:
            connection.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        import redis

        client = redis.Redis.from_url(os.environ["NCP_REDIS_URL"])
        for key in client.scan_iter(f"*{schema}*"):
            client.delete(key)
        client.close()


def _percentiles(seconds: list[float]) -> dict[str, float]:
    """Nearest-rank percentiles in milliseconds."""
    ordered = sorted(seconds)

    def rank(p: float) -> float:
        return round(1000 * ordered[max(0, -(-len(ordered) * int(p * 100) // 100) - 1)], 3)

    return {"p50_ms": rank(0.50), "p95_ms": rank(0.95), "max_ms": round(1000 * ordered[-1], 3), "n": len(ordered)}


def _timed(action: Callable[[], Any]) -> tuple[float, Any]:
    started = time.perf_counter()
    result = action()
    return time.perf_counter() - started, result


def run_size(backend: str, size: int, *, samples: int) -> dict[str, Any]:
    """One measurement with ``size`` contract dependencies in one pipeline."""
    contracts = size // PER_CONTRACT
    with tempfile.TemporaryDirectory(prefix="ncp-consistency-bench-") as name:
        folder = Path(name)
        with _store(backend, folder, size) as store:
            directory = StaticDirectory()
            owners = [f"owner{i:05d}" for i in range(contracts)]  # one warning each per change
            for owner in owners:
                directory.grant("bench", Principal(owner, owner, None, frozenset()))
            directory.grant("bench", Principal("ops", "ops", None, frozenset({CAP_VERIFY})))
            state = Sidecar(folder / "state.db")
            transport = _CrashingTransport(WhisperTransport(Sources(store)), every=7)
            policy = DeliveryPolicy(ttl_seconds=DAY, budget=10**6, claim_seconds=0.001, backoff_seconds=0.001)

            def as_(principal: str) -> Consistency:
                return Consistency(state, store=store, directory=directory, scope=Scope("bench", "p", principal),
                                   transport=transport, delivery=policy, limits=WalkLimits(max_nodes=1000))

            def write(chunk_id: str, content: str, **fields: Any) -> None:
                store.write(SubconsciousChunk(chunk_id=chunk_id, layer="semantic", content=content,
                                              src="tool_result", pipeline_id="p", **fields), allow_duplicate=True)

            # Every contract relies on the shared source and on sources of its own.
            write("shared", "revision 0 of the shared source")
            made: list[tuple[Consistency, str]] = []
            registering = []
            for index in range(contracts):
                keys = [f"src-{index}-{k}" for k in range(PER_CONTRACT - 1)]
                for key in keys:
                    write(key, f"synthetic value for {key}")
                guarded = as_(owners[index])
                took, contract = _timed(lambda g=guarded, k=keys: g.register(
                    "task", [Assumption(s, s) for s in ("shared", *k)], time.time() + DAY))
                registering.append(took)
                made.append((guarded, contract.contract_id))
            validating = []
            for index in range(samples):
                guarded, contract_id = made[index * len(made) // samples % len(made)]
                took, result = _timed(lambda g=guarded, c=contract_id: g.validate(c, 1))
                assert result.valid
                validating.append(took)

            # Each change affects every contract, so every owner is warned.
            ops = as_("ops")
            recording, lags, backlog, warnings = [], [], [], 0
            current = "shared"
            for number in range(1, ROUNDS + 1):
                old = ops.source("shared").revision
                following = f"shared-{number}"
                write(following, f"revision {number} of the shared source", supersedes=current)
                store.supersede(current, following)
                current = following
                new = ops.source("shared").revision
                assert old and new
                first_send = len(transport.sends)
                changed_at = time.perf_counter()
                took, impact = _timed(lambda n=number, o=old, w=new: ops.ingest(f"c{n}", "shared", o, w))
                assert len(impact.impacted_contracts) == contracts and not impact.incomplete
                recording.append(took)
                backlog.append(ops.notifier.backlog(ops.scope))
                warnings += backlog[-1]
                for _ in range(10_000):
                    try:
                        ops.deliver_due(limit=BATCH)
                    except _Crash:
                        time.sleep(0.002)  # let the dead sender's claim lapse
                    if ops.notifier.backlog(ops.scope) == 0:
                        break
                seen: set[str] = set()
                for whisper_id, at in transport.sends[first_send:]:
                    if whisper_id not in seen:
                        seen.add(whisper_id)
                        lags.append(at - changed_at)

            # What the receivers end up with: every send arrives, repeats included.
            with state.read() as connection:
                recipients = {r["whisper_id"]: r["recipient"] for r in connection.execute(
                    "SELECT whisper_id, recipient FROM outbox")}
            effective: dict[str, int] = {}
            for whisper_id, _ in transport.sends:
                whisper = store.get_whisper(whisper_id)
                if whisper is not None and as_(recipients[whisper_id]).receive(whisper):
                    effective[whisper_id] = effective.get(whisper_id, 0) + 1

            drained = ops.notifier.backlog(ops.scope)
            # Backlog under a tight budget, over maintenance-sized passes.
            flood = _backlog_under_budget(state, store, directory, current)
            return {
                "backend": backend, "dependencies": size, "contracts": contracts,
                "register": _percentiles(registering), "validate": _percentiles(validating),
                "record_change_affecting_all_contracts": _percentiles(recording),
                "notification_lag": _percentiles(lags),
                "outbox_backlog_after_change": max(backlog), "outbox_backlog_after_delivery": drained,
                "delivery": {
                    "warnings": warnings, "sends": len(transport.sends),
                    "crashes_after_send": len(transport.sends) - warnings,
                    "lost": warnings - len(effective),
                    "duplicates_with_effect": sum(count - 1 for count in effective.values()),
                },
                "budgeted_backlog": flood,
                "sidecar_bytes": state.path.stat().st_size,
            }


def _backlog_under_budget(state: Sidecar, store: Any, directory: StaticDirectory, current: str) -> dict[str, Any]:
    """One more change, delivered one maintenance pass at a time."""
    ops = Consistency(state, store=store, directory=directory, scope=Scope("bench", "p", "ops"),
                      delivery=DeliveryPolicy(ttl_seconds=DAY, budget=10**6))
    old = ops.source("shared").revision
    store.write(SubconsciousChunk(chunk_id="shared-last", layer="semantic", content="last revision",
                                  src="tool_result", pipeline_id="p", supersedes=current), allow_duplicate=True)
    store.supersede(current, "shared-last")
    new = ops.source("shared").revision
    assert old and new
    ops.ingest("last", "shared", old, new)
    queued = ops.notifier.backlog(ops.scope)
    remaining = []
    for _ in range(4):
        ops.deliver_due(limit=BATCH)
        remaining.append(ops.notifier.backlog(ops.scope))
    return {"queued": queued, "limit_per_pass": BATCH, "remaining_by_pass": remaining}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--backend", choices=["sqlite", "pgvector"], action="append")
    parser.add_argument("--size", type=int, action="append", help="Dependencies; repeatable.")
    parser.add_argument("--samples", type=int, default=200, help="Validations timed per size.")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    results = []
    for backend in args.backend or ["sqlite"]:
        for size in args.size or SIZES:
            if size < PER_CONTRACT:
                parser.error(f"--size must be at least {PER_CONTRACT}")
            results.append(run_size(backend, size, samples=args.samples))
            print(json.dumps(results[-1]), file=sys.stderr)
    report = {
        "benchmark": "consistency", "data": "synthetic",
        "environment": {"python": platform.python_version(), "sqlite": sqlite3.sqlite_version,
                        "system": f"{platform.system()} {platform.machine()}", "cpus": os.cpu_count()},
        "results": results,
    }
    text = json.dumps(report, indent=2) + "\n"
    if args.output:
        args.output.write_text(text, encoding="utf-8")
    else:
        print(text, end="")
    bad = any(r["delivery"]["lost"] or r["delivery"]["duplicates_with_effect"] for r in results)
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
