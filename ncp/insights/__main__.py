"""CLI entry point for ``python -m ncp.insights``."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import sys

from ncp.insights.demo import run_demo
from ncp.insights.report import load_case_and_report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m ncp.insights",
        description="Read-only NCP evidence, evaluation, portability, and context debt insights.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    demo_p = sub.add_parser("demo", help="Run the offline Kafka 250->500 partitions demo.")
    demo_p.add_argument("--seed", type=int, default=42, help="Deterministic seed (default: 42).")
    demo_p.add_argument(
        "--format",
        choices=("json", "text"),
        default="json",
        help="Output format rendered from the same InsightsReport object.",
    )

    rep_p = sub.add_parser("report", help="Run all six analyses on an input case JSON file.")
    rep_p.add_argument("--input", required=True, help="Path to input JSON case file.")
    rep_p.add_argument("--seed", type=int, default=None, help="Optional seed override.")
    rep_p.add_argument(
        "--format",
        choices=("json", "text"),
        default="json",
        help="Output format rendered from the same InsightsReport object.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.command == "demo":
        report = run_demo(seed=args.seed)
    elif args.command == "report":
        report = load_case_and_report(args.input, seed=args.seed)
    else:  # pragma: no cover
        parser.error(f"Unknown command {args.command!r}")
        return 2

    if args.format == "json":
        sys.stdout.write(report.to_json() + "\n")
    else:
        sys.stdout.write(report.to_text() + "\n")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
