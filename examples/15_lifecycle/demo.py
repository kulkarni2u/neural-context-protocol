"""A fact goes from one harness to another, across a restart. No model, no network, no key. About five seconds.

    python examples/15_lifecycle/demo.py [--first python|node]

Everything happens in a temporary directory that is removed at the end.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
NCP = [sys.executable, "-m", "ncp.cli"]
RULE = "Round money half to even, once, on the invoice total."
HARNESSES = {"python": [sys.executable, str(HERE / "python_harness.py")], "node": ["node", str(HERE / "node_harness.mjs")]}


def command(arguments: list[str], *, cwd: Path, given: object = None, **env: str) -> str:
    done = subprocess.run(arguments, cwd=cwd, input=None if given is None else json.dumps(given), text=True,
                          stdout=subprocess.PIPE, env={**os.environ, "NCP_COMMAND": " ".join(NCP), **env}, timeout=60)
    if done.returncode:
        raise SystemExit(f"{' '.join(arguments[:6])} failed: {done.stdout}")
    return done.stdout


def git(root: Path, *arguments: str) -> str:
    return command(["git", "-c", "user.name=demo", "-c", "user.email=demo@example.invalid", "-c", "commit.gpgsign=false",
                    *arguments], cwd=root, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_SYSTEM=os.devnull).strip()


def repository(root: Path) -> str:
    """A repository with a rounding function and its test. Returns the merged revision."""
    for name, text in {
        "billing/rounding.py": "from decimal import ROUND_HALF_EVEN\n\n\ndef round_total(total):\n    ...\n",
        "tests/test_rounding.py": "def test_half_even():\n    ...\n",
        "web/login.py": "TITLE = 'Log in'\n",
        ".gitignore": ".ncp/\n",
    }.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text)
    git(root, "init", "-q", "-b", "main")
    git(root, "add", "-A")
    git(root, "commit", "-q", "-m", "PAY-101 round totals half to even")
    return git(root, "rev-parse", "HEAD")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--first", choices=sorted(HARNESSES), default="python", help="Who finds the rule.")
    first = parser.parse_args().first
    second = "node" if first == "python" else "python"

    with tempfile.TemporaryDirectory(prefix="ncp-lifecycle-") as folder:
        root = Path(folder) / "payments"
        root.mkdir()
        revision = repository(root)
        (root / ".ncp").mkdir()
        (root / ".ncp" / "config.toml").write_text("[embedding]\nenabled = false  # words are enough, and stay offline\n")
        # Once per repository.
        setup = json.loads(command([*NCP, "lifecycle", "setup", "--repository", "payments", "--harness", "python",
                                    "--harness", "node"], cwd=root))
        reviewer = setup["tokens"]["reviewer"]

        def work(harness: str, task_id: str, text: str, **more: object) -> dict:
            """An ordinary task, in a process of its own."""
            return json.loads(command(HARNESSES[harness], cwd=root, given={
                "project": str(root), "principal": harness, "repository": "payments", "revision": revision,
                "task_id": task_id, "text": text, "max_tokens": 500, **more}))

        def review(*arguments: str) -> object:
            return json.loads(command([*NCP, "lifecycle", "review", *arguments], cwd=root, NCP_REVIEWER_TOKEN=reviewer))

        print(f"1. {first} works on PAY-101 and records what it found.")
        done = work(first, "PAY-101", "Round invoice totals the way the bank does", findings=[{
            "text": RULE, "paths": ["billing/rounding.py"], "symbols": ["round_total"],
            "evidence": [{"kind": "test", "ref": "tests/test_rounding.py::test_half_even"}]}])
        [finding] = done["completed"]["findings"]
        assert RULE not in done["sent"][0]

        print("2. A reviewer checks it against the merged revision.")
        fact = review("publish", finding["candidate_id"], "--revision", revision, "--as-written")
        evidence = fact["evidence_ids"][0]

        print(f"3. {second} opens PAY-204: another process, another harness, another ticket.")
        related = work(second, "PAY-204", "Fix rounding of the invoice total in the export")
        [request] = related["sent"]
        content = json.loads(request)["messages"][-1]["content"]
        print("\n   its first request to the model, tools: " + str(json.loads(request)["tools"]))
        print("\n".join(f"   | {line}" for line in content.splitlines()) + "\n")
        assert content.count(RULE) == 1 and evidence in content and json.loads(request)["tools"] == []
        assert related["delivered_ids"] == [fact["item_id"]]

        print(f"4. {second} opens PAY-300, which is about something else.")
        other = work(second, "PAY-300", "Give the login page a new title", paths=["web/login.py"])
        assert RULE not in other["sent"][0] and other["receipt"]["items"] == []
        print(f"   {other['receipt']['status']}: {other['receipt']['reason']}\n")
        print(f"The rule {fact['item_id']} with evidence {evidence} reached {second} once, and PAY-300 not at all.")


if __name__ == "__main__":
    main()
