"""Memory that follows a repository across harnesses and tasks (experimental, opt-in with ``[lifecycle]``).

``docs/lifecycle/README.md`` is the contract, ``schema/v1.json`` its JSON Schema.
Importing this opens no file and starts no thread.
"""

from ncp.lifecycle.adapters import Context, MessagesAdapter
from ncp.lifecycle.binding import Binding, bind_repository
from ncp.lifecycle.contract import VERSION, build_schema, published
from ncp.lifecycle.errors import ERROR_CODES, LifecycleError
from ncp.lifecycle.ledger import Ledger
from ncp.lifecycle.sdk import RepositoryMemory
from ncp.lifecycle.service import LifecycleService

__all__ = [
    "ERROR_CODES", "VERSION", "Binding", "Context", "Ledger", "LifecycleError", "LifecycleService", "MessagesAdapter",
    "RepositoryMemory", "bind_repository", "build_schema", "published",
]
