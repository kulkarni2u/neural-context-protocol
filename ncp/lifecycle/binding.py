"""Which repository a project, its store and its ledger belong to.

Three places have to agree: the configuration (``[lifecycle] repository_id``),
the ledger, and a mark in the store itself. With the mark, a second repository
that is pointed at the same store is noticed, and so is a store that was copied
or exchanged. A folder name, a branch or an issue key proves none of this.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ncp.config import NCPConfig, find_project_root
from ncp.consistency.state import dumps
from ncp.integration.binding import expected_binding
from ncp.lifecycle.errors import LifecycleError
from ncp.lifecycle.ledger import Ledger, new_id

# In the table the stores keep for records of this kind (see ``ncp.consistency.witness``).
MARK = "lifecycle-repository"


@dataclass(frozen=True, slots=True)
class Binding:
    repository_id: str
    ledger_id: str


def bind_repository(ledger: Ledger, config: NCPConfig, store: Any, *, by: str, replace: bool = False) -> bool:
    """Bind the three to each other. True if something was written; repeating it changes nothing.

    ``replace`` is for a project or store that has moved. It never takes over a
    store that is marked as another repository's.
    """
    wanted = config.lifecycle.repository_id
    here = expected_binding(store, config.project_root)
    with ledger.reading() as connection:
        row = connection.execute("SELECT * FROM repository").fetchone()
    if row is not None:
        if row["repository_id"] != wanted:
            raise LifecycleError("ambiguous_binding", "the ledger belongs to another repository")
        if (row["project"], row["store"]) != (here["project"], here["store"]) and not replace:
            raise LifecycleError("ambiguous_binding", "the project or the store has moved; bind it with --replace")
    ledger_id = new_id("ldg") if row is None else row["ledger_id"]
    wrote = _mark(store, {"repository_id": wanted, "ledger_id": ledger_id}, replace=replace)
    if row is not None and (row["project"], row["store"]) == (here["project"], here["store"]):
        return wrote
    with ledger.writing() as connection:
        connection.execute("INSERT OR REPLACE INTO repository VALUES (1,?,?,?,?,?,?)",
                           (wanted, ledger_id, here["project"], here["store"], by, time.time()))
    return True


def _mark(store: Any, mark: dict[str, str], *, replace: bool) -> bool:
    if not hasattr(store, "swap_sidecar_witness"):
        raise LifecycleError("capability_unavailable", "this store cannot be marked with its repository")
    raw = store.get_sidecar_witness(MARK)
    found = None if raw is None else json.loads(raw)
    if found == mark:
        return False
    if found is not None and found["repository_id"] != mark["repository_id"]:
        raise LifecycleError("ambiguous_binding", "the store belongs to another repository")
    if found is not None and not replace:
        raise LifecycleError("ambiguous_binding", "the store is used with another ledger already")
    if not store.swap_sidecar_witness(MARK, raw, dumps(mark)):
        raise LifecycleError("ambiguous_binding", "the store was bound by somebody else at the same time")
    return True


def require_binding(ledger: Ledger, config: NCPConfig, store: Any) -> Binding:
    """The binding, if all places still agree."""
    with ledger.reading() as connection:
        row = connection.execute("SELECT * FROM repository").fetchone()
    if row is None:
        raise LifecycleError("repository_unbound")
    here = expected_binding(store, config.project_root)
    raw = store.get_sidecar_witness(MARK)
    agreed = (
        row["repository_id"] == config.lifecycle.repository_id
        and (row["project"], row["store"]) == (here["project"], here["store"])
        and raw is not None
        and json.loads(raw) == {"repository_id": row["repository_id"], "ledger_id": row["ledger_id"]}
    )
    if not agreed:
        raise LifecycleError("ambiguous_binding")
    return Binding(row["repository_id"], row["ledger_id"])


def require_workspace(config: NCPConfig, workspace: str) -> None:
    """A workspace the host names has to be this project, not one that merely has its name."""
    if os.path.realpath(find_project_root(Path(workspace))) != os.path.realpath(config.project_root):
        raise LifecycleError("ambiguous_binding", "the workspace belongs to another project")
