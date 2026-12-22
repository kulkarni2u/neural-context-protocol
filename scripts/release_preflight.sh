#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DIST_DIR="$ROOT_DIR/dist"
WORK_DIR="$(mktemp -d)"
VENV_DIR="$WORK_DIR/venv"
SMOKE_DIR="$WORK_DIR/smoke-project"

if [[ -x "$ROOT_DIR/.venv/bin/python" ]]; then
  HOST_PYTHON="$ROOT_DIR/.venv/bin/python"
else
  HOST_PYTHON="python3"
fi

cleanup() {
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

cd "$ROOT_DIR"

echo "==> Checking version parity and changelog header"
"$HOST_PYTHON" - <<'PY'
import ast
import json
import re
import sys
import tomllib
from pathlib import Path

pyproject_version = tomllib.loads(Path("pyproject.toml").read_text())["project"]["version"]

version_py_tree = ast.parse(Path("ncp/version.py").read_text())
version_py_value = None
for node in version_py_tree.body:
    if isinstance(node, ast.Assign):
        for target in node.targets:
            if isinstance(target, ast.Name) and target.id == "__version__":
                version_py_value = ast.literal_eval(node.value)

plugin_version = json.loads(Path("claude-plugin/.claude-plugin/plugin.json").read_text())["version"]

versions = {
    "pyproject.toml": pyproject_version,
    "ncp/version.py": version_py_value,
    "claude-plugin/.claude-plugin/plugin.json": plugin_version,
}
if len(set(versions.values())) != 1:
    print(f"Version mismatch: {versions}", file=sys.stderr)
    raise SystemExit(1)

changelog = Path("CHANGELOG.md").read_text()
pattern = re.compile(rf"^## \[{re.escape(pyproject_version)}\] - \d{{4}}-\d{{2}}-\d{{2}}\s*$", re.MULTILINE)
if not pattern.search(changelog):
    print(
        f"CHANGELOG.md is missing a dated release heading for [{pyproject_version}] "
        f"(expected '## [{pyproject_version}] - YYYY-MM-DD').",
        file=sys.stderr,
    )
    raise SystemExit(1)

print(f"Version parity OK: {pyproject_version}")
PY

echo "==> Running ruff lint"
"$HOST_PYTHON" -m ruff check .

echo "==> Running full test suite"
"$HOST_PYTHON" -m pytest -p no:cacheprovider tests

if [[ "${NCP_PREFLIGHT_BENCHMARKS:-0}" == "1" ]]; then
  echo "==> Running CI benchmark gates"
  "$HOST_PYTHON" benchmarks/coding_pipeline/run.py --turns 40 | "$HOST_PYTHON" -c "import json,sys; summary=json.load(sys.stdin)['summary']; assert summary['pass'], summary; print('coding gate OK', summary['reduction_factor'])"
  "$HOST_PYTHON" benchmarks/needle/run.py --turns 24 --needles 6 --budget 4 | "$HOST_PYTHON" -c "import json,sys; summary=json.load(sys.stdin)['summary']; assert summary['ncp_beats_sliding_window'], summary; print('needle gate OK')"
  "$HOST_PYTHON" benchmarks/memo_reuse/run.py | "$HOST_PYTHON" -c "import json,sys; summary=json.load(sys.stdin)['summary']; assert summary['pass'], summary; print('memo reuse gate OK', summary['cost_per_verified_success_reduction'])"
  "$HOST_PYTHON" benchmarks/harness_overhead/run.py | "$HOST_PYTHON" -c "import json,sys; summary=json.load(sys.stdin)['summary']; assert summary['pass'], summary; print('harness overhead gate OK')"
  "$HOST_PYTHON" benchmarks/refine_loop/run.py | "$HOST_PYTHON" -c "import json,sys; summary=json.load(sys.stdin)['summary']; assert summary['pass'], summary; print('refine loop gate OK')"
  "$HOST_PYTHON" benchmarks/conflict_trust/run.py --k 1 --summary-only | "$HOST_PYTHON" -c "import json,sys; summary=json.load(sys.stdin)['summary']; assert summary['control_all_bounded_arms_find_answer'] and summary['ncp_beats_plain_rag_on_resolvable'], summary; print('conflict/trust gate OK', summary['ncp_top1_minus_plain_rag_top1'])"
else
  echo "==> Skipping benchmark gates (set NCP_PREFLIGHT_BENCHMARKS=1 to run them)"
fi

echo "==> Building wheel and sdist"
rm -rf "$DIST_DIR"
"$HOST_PYTHON" -m build

echo "==> Creating clean virtual environment"
"$HOST_PYTHON" -m venv "$VENV_DIR"
source "$VENV_DIR/bin/activate"
python -m pip install --upgrade pip >/dev/null

mkdir -p "$SMOKE_DIR"

echo "==> Smoke testing wheel install"
python -m pip install "$DIST_DIR"/neural_context_protocol-*.whl >/dev/null
ncp init --store sqlite --cwd "$SMOKE_DIR" >/dev/null
ncp status --cwd "$SMOKE_DIR" >/dev/null
python -m pip uninstall -y neural-context-protocol >/dev/null
rm -rf "$SMOKE_DIR"
mkdir -p "$SMOKE_DIR"

echo "==> Smoke testing sdist install"
python -m pip install "$DIST_DIR"/neural_context_protocol-*.tar.gz >/dev/null
ncp init --store sqlite --cwd "$SMOKE_DIR" >/dev/null
ncp status --cwd "$SMOKE_DIR" >/dev/null

echo "Release preflight passed."
