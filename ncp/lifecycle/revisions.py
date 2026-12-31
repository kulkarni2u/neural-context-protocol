"""Whether the files a fact rests on are the same in two revisions.

Git answers it if the project is a checkout that has both commits: equal files
are equal, whatever happened in between. Otherwise the changes that were
reported (``on_repository_change``) are followed from one revision to the
other. If neither can tell, the answer is None, and the fact is not shown.
"""

from __future__ import annotations

import os
import re
import subprocess
import threading
from collections import OrderedDict
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path

_SHA = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})\Z")
_MAX_KNOWN = 512
# (old, new) -> what differs, or None if that is not known.
Edges = Mapping[tuple[str, str], frozenset[str] | None]


def touches(path: str, other: str) -> bool:
    """Whether two paths are the same, or one is a folder the other is in."""
    return path == other or path.startswith(other + "/") or other.startswith(path + "/")


def any_touches(paths: Iterable[str], others: Iterable[str]) -> bool:
    others = list(others)
    exact = set(others)
    return any(path in exact or any(touches(path, other) for other in others) for path in paths)


class Git:
    """Read-only questions to the git repository of the project, if there is one. Never the network."""

    def __init__(self, root: Path, *, timeout: float) -> None:
        self._root = root
        self._timeout = timeout
        self._differences: OrderedDict[tuple[str, str], frozenset[str]] = OrderedDict()
        self._lock = threading.Lock()

    def _run(self, *arguments: str) -> bytes | None:
        kept = {name: value for name, value in os.environ.items() if not name.startswith("GIT_")}
        try:
            done = subprocess.run(
                ["git", "-C", str(self._root), "-c", "core.fsmonitor=false", *arguments],
                stdin=subprocess.DEVNULL, capture_output=True, timeout=self._timeout, check=False,
                env={**kept, "LC_ALL": "C", "GIT_OPTIONAL_LOCKS": "0", "GIT_TERMINAL_PROMPT": "0",
                     "GIT_NO_LAZY_FETCH": "1"})
        except (OSError, subprocess.TimeoutExpired):
            return None
        return done.stdout if done.returncode == 0 else None

    def head(self) -> str | None:
        """The commit that is checked out, or None if this is no git repository."""
        out = self._run("rev-parse", "--verify", "-q", "HEAD^{commit}")
        return None if out is None else out.decode("ascii", "replace").strip()

    def has(self, revision: str) -> bool:
        return _SHA.match(revision) is not None and self._run("cat-file", "-e", f"{revision}^{{commit}}") is not None

    def differs(self, old: str, new: str) -> frozenset[str] | None:
        """The paths that are not the same in both, or None if git cannot tell."""
        if _SHA.match(old) is None or _SHA.match(new) is None:
            return None
        key = (min(old, new), max(old, new))
        with self._lock:
            if key in self._differences:
                self._differences.move_to_end(key)
                return self._differences[key]
        out = self._run("diff-tree", "-r", "-z", "--name-only", "--no-renames", "--no-ext-diff",
                        "--end-of-options", *key)
        if out is None:
            return None
        found = frozenset(os.fsdecode(name) for name in out.split(b"\0") if name)
        with self._lock:
            self._differences[key] = found  # commits do not change, so this never gets old
            while len(self._differences) > _MAX_KNOWN:
                self._differences.popitem(last=False)
        return found

    def has_path(self, revision: str, path: str) -> bool:
        """Whether there is a file or a folder of that name in the revision."""
        return _SHA.match(revision) is not None and self._run("cat-file", "-e", f"{revision}:{path}") is not None

    def read(self, revision: str, path: str) -> bytes | None:
        """The file as it was in that revision."""
        return self._run("cat-file", "blob", f"{revision}:{path}") if _SHA.match(revision) else None


def unchanged(old: str, new: str, paths: Sequence[str], *, git: Git, edges: Edges) -> bool | None:
    """Whether ``paths`` are the same in ``old`` and ``new``. None if nobody can tell."""
    if old == new:
        return True
    differs = git.differs(old, new)
    if differs is not None:
        return not any_touches(paths, differs)
    # Being equal is transitive and has no direction, so one unbroken chain of reported changes is enough.
    beside: dict[str, set[str]] = {}
    broken = False
    for (left, right), changed in edges.items():
        if changed is not None and not any_touches(paths, changed):
            beside.setdefault(left, set()).add(right)
            beside.setdefault(right, set()).add(left)
        elif changed is not None and {left, right} == {old, new}:
            broken = True
    seen, frontier = {old}, [old]
    while frontier:
        for revision in beside.get(frontier.pop(), ()):
            if revision == new:
                return True
            if revision not in seen:
                seen.add(revision)
                frontier.append(revision)
    return False if broken else None
