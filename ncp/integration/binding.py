"""Which project and store a sidecar belongs to.

A sidecar that belongs to another store holds nothing that matters here, so
reading through it would silently lift every hold. A reviewer therefore binds
the file once, and every protected read compares the binding.

The binding is a row in the sidecar's append-only audit table, under a
namespace of its own. That needs no schema change, so a package without this
module can still open the file after a rollback.
"""

from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path
from typing import Any

from ncp.consistency.access import PrincipalDirectory, Scope, authorize
from ncp.consistency.errors import InvalidInput, TransitionRefused
from ncp.consistency.state import Sidecar, digest

_NAMESPACE = "ncp.integration.binding"
_KIND = "sidecar_binding"
_ENTITY = "store"


def store_identity(store: Any) -> str:
    """A fingerprint of where a store keeps its data. Equal for the sync and async pgvector stores.

    It is built from the location only: no credentials, and nothing that can
    be read back. The same database under another host name or path is a
    different identity, which fails closed. A DSN that leaves the host or the
    database to the environment is refused: two of those would look alike.
    """
    dsn = getattr(store, "dsn", None)
    if isinstance(dsn, str):
        from psycopg.conninfo import conninfo_to_dict

        info = conninfo_to_dict(dsn)
        host = [str(info[name]) for name in ("host", "hostaddr") if info.get(name)]
        if not host or not info.get("dbname"):
            raise InvalidInput("protected reads need a PostgreSQL DSN that names host and dbname")
        return digest(
            "pgvector", *host, str(info.get("port") or "5432"), str(info["dbname"]), str(store.schema),
            str(store.table_prefix),
        )
    path = getattr(store, "path", None)
    if isinstance(path, (str, Path)):
        return digest("sqlite", os.path.realpath(path))
    raise InvalidInput(f"cannot identify a {type(store).__name__}; protected reads need a SQLite or pgvector store")


def expected_binding(store: Any, project: str | Path) -> dict[str, str]:
    return {"project": digest("project", os.path.realpath(project)), "store": store_identity(store)}


def read_binding(connection: sqlite3.Connection, principal_scope: str) -> dict[str, str] | None:
    """The latest binding recorded for this principal scope."""
    row = connection.execute(
        "SELECT detail_json FROM audit WHERE principal_scope=? AND pipeline_id=? AND entity_kind=?"
        " AND entity_id=? ORDER BY seq DESC LIMIT 1",
        (principal_scope, _NAMESPACE, _KIND, _ENTITY),
    ).fetchone()
    return None if row is None else json.loads(row["detail_json"])


def bind_sidecar(
    state: Sidecar, *, store: Any, project: str | Path, directory: PrincipalDirectory, scope: Scope,
    replace: bool = False,
) -> bool:
    """Bind ``state`` to ``store`` and ``project``. True if a row was written.

    Needs a reviewer. Repeating it changes nothing. Pointing a bound sidecar
    somewhere else needs ``replace=True``: only right after the project or
    the store itself has moved, because existing holds name its chunks.
    """
    authorize(directory, scope, reviewer=True)
    wanted: dict[str, Any] = expected_binding(store, project)
    with state.read() as connection:
        current = read_binding(connection, scope.principal_scope)
    if current == wanted:
        return False
    if current is not None and not replace:
        raise TransitionRefused("the sidecar is bound to another project or store")
    with state.transaction() as connection:
        state.audit(
            connection, Scope(scope.principal_scope, _NAMESPACE, scope.principal), "sidecar_bound", _KIND, _ENTITY,
            from_state=None if current is None else "bound", to_state="bound", **wanted,
        )
    return True
