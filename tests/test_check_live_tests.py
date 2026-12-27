from __future__ import annotations

import importlib.util
from pathlib import Path

_PATH = Path(__file__).resolve().parents[1] / "scripts" / "check_live_tests.py"
_SPEC = importlib.util.spec_from_file_location("check_live_tests", _PATH)
assert _SPEC is not None and _SPEC.loader is not None
_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)


def _report(tmp_path: Path, *cases: str) -> str:
    path = tmp_path / "report.xml"
    path.write_text(f"<testsuites><testsuite>{''.join(cases)}</testsuite></testsuites>", encoding="utf-8")
    return str(path)


def test_skips_and_missing_kinds_are_problems(tmp_path: Path) -> None:
    report = _report(
        tmp_path,
        '<testcase classname="tests.a.test_x" name="t[sqlite]"/>',
        '<testcase classname="tests.a.test_x" name="t[live]"><skipped message="no database"/></testcase>',
        '<testcase classname="tests.ab.test_y" name="t[live]"/>',
    )
    assert _MODULE.problems(report, ["tests/a:sqlite"]) == ["tests/a: t[live] skipped: no database"]
    assert _MODULE.problems(report, ["tests/a/test_x.py:live"])[-1].endswith("named like 'live'")
    assert _MODULE.problems(report, ["tests/none.py"]) == ["tests/none.py: no tests ran"]
    assert _MODULE.problems(report, ["tests/ab:live"]) == []
