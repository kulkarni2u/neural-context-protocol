#!/usr/bin/env python3
"""Fail if a live-backend test run did not really run live tests.

    python -m pytest --junitxml=report.xml <suites>
    python scripts/check_live_tests.py report.xml <suite>:<text>[,<text>...] ...

A live test skips itself when its database settings are missing, and pytest
then still succeeds. For each suite this requires that nothing was skipped and
that, for each text, at least one passed test has it in its name.
"""

from __future__ import annotations

import sys
import xml.etree.ElementTree as ElementTree


def problems(report: str, wanted: list[str]) -> list[str]:
    found: list[str] = []
    cases = list(ElementTree.parse(report).getroot().iter("testcase"))
    for item in wanted:
        suite, _, texts = item.partition(":")
        prefix = suite.removesuffix(".py").strip("/").replace("/", ".")
        mine = [c for c in cases if (c.get("classname", "") + ".").startswith(prefix + ".")]
        passed = [c.get("name", "") for c in mine if not {"skipped", "failure", "error"} & {child.tag for child in c}]
        print(f"{suite}: {len(mine)} collected, {len(passed)} passed")
        if not mine:
            found.append(f"{suite}: no tests ran")
        for case in mine:
            for skipped in case.iter("skipped"):
                found.append(f"{suite}: {case.get('name')} skipped: {skipped.get('message')}")
        for text in filter(None, texts.split(",")):
            count = sum(text in name for name in passed)
            print(f"  {text}: {count} passed")
            if not count:
                found.append(f"{suite}: no passed test named like {text!r}")
    return found


if __name__ == "__main__":
    if len(sys.argv) < 3:
        raise SystemExit(__doc__)
    errors = problems(sys.argv[1], sys.argv[2:])
    for error in errors:
        print(error, file=sys.stderr)
    raise SystemExit(1 if errors else 0)
