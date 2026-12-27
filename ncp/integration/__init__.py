"""One read policy for consistency holds and insights (experimental, opt-in).

``ncp.consistency`` records which chunks are held back; ``ncp.insights`` and
context assembly read the NCP store. This package is the single place that
decides what a read may return. See ``docs/integration/README.md``.

Importing it opens no file and starts no thread, timer or worker.
"""

from ncp.integration.binding import bind_sidecar, store_identity
from ncp.integration.visibility import (
    AsyncReadGuard, AsyncVisibility, Boundary, ReadGuard, Resolution, TaskValidation, Visibility,
    VisibilityUnavailable, VisibleRecord,
)

__all__ = [
    "AsyncReadGuard", "AsyncVisibility", "Boundary", "ReadGuard", "Resolution", "TaskValidation", "Visibility",
    "VisibilityUnavailable", "VisibleRecord", "bind_sidecar", "store_identity",
]
