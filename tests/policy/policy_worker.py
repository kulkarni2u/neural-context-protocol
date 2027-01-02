"""One call in a process of its own: ``policy_worker.py ROOT NOW WHO METHOD JSON [ENDING]``.

It says ``ready``, waits for a line, and prints the answer. ENDING ``before_commit`` or ``after_commit`` ends the process
there, without an answer.
"""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from ncp.config import load_config
from ncp.policy import PolicyRefused, PolicyService
from ncp.stores.factory import create_store


def main(root: str, now: str, who: str, method: str, given: str, ending: str = "") -> None:
    config = load_config(cwd=Path(root))
    store = create_store(config)
    transaction = store.policy_transaction

    @contextmanager
    def cut(*scope: str) -> Iterator[Any]:
        with transaction(*scope) as tables:
            yield tables
            if ending == "before_commit":
                os._exit(9)
        if ending == "after_commit":
            os._exit(9)

    store.policy_transaction = cut  # type: ignore[method-assign]
    session = PolicyService(config, store, clock=lambda: float(now)).connect(who)
    print("ready", flush=True)
    sys.stdin.readline()
    told = json.loads(given)
    try:
        answer = getattr(session, method)(*told["args"], **told["named"])
    except PolicyRefused as exc:
        answer = {"refused": exc.code}
    print(json.dumps(answer), flush=True)


if __name__ == "__main__":
    main(*sys.argv[1:])
