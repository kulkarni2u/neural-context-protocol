"""``python -m ncp.intelligence``: what the records of this project say, as JSON. Reads only."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from pathlib import Path

from ncp.config import load_config
from ncp.intelligence.evaluate import Limits, compare, unused
from ncp.intelligence.ledger import Caller
from ncp.intelligence.tracing import ledger_for


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ncp.intelligence", description=__doc__)
    parser.add_argument("--project", type=Path, default=Path.cwd(), help="folder of the project (default: this one)")
    parser.add_argument("--principal", default="local", help="whose records (default: those without principals)")
    parser.add_argument("--min-pairs", type=int, default=30, help="pairs a verdict needs (default: 30)")
    parser.add_argument("--min-saving", type=float, help="limit agreed with the owner, e.g. 0.1")
    parser.add_argument("--max-success-drop", type=float, help="limit agreed with the owner, e.g. 0.02")
    parser.add_argument("--max-p95-ms", type=float, help="limit agreed with the owner: the candidate's p95 in milliseconds")
    options = parser.parse_args(argv)
    given = [options.min_saving, options.max_success_drop, options.max_p95_ms]
    if None in given and any(limit is not None for limit in given):
        parser.error("--min-saving, --max-success-drop and --max-p95-ms belong together")
    try:
        limits = None if None in given else Limits(*given)
    except ValueError as exc:
        parser.error(str(exc))
    config = load_config(cwd=options.project)
    settings = config.intelligence
    if not settings.workspace_id or not settings.project_id:
        parser.error("[intelligence] names no workspace_id and project_id")
    ledger = ledger_for(config)
    records = ledger.records(caller=Caller(options.principal, settings.workspace_id, settings.project_id))
    print(json.dumps({
        "records": len(records), "quarantined": ledger.quarantined(),
        "unused": unused(records, min_samples=settings.min_samples),
        "comparison": compare(records, min_pairs=options.min_pairs, limits=limits),
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
