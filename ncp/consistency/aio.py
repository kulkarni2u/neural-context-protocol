"""The async adapter.

``AsyncConsistency`` has the methods of :class:`~ncp.consistency.Consistency`,
awaitable. Each call runs the synchronous rules in a worker thread. With an
``AsyncPgvectorStore`` the store calls come back to the event loop that owns
its connection pool; with a synchronous store they stay in the thread.
"""

from __future__ import annotations

import threading
from collections.abc import Awaitable, Callable
from functools import partial, wraps
from pathlib import Path
from typing import Any

import anyio
import anyio.to_thread

from ncp.consistency.access import PrincipalDirectory, Scope
from ncp.consistency.maintenance import Lease, StopToken, WorkerReport
from ncp.consistency.sources import AsyncStoreBridge
from ncp.consistency.wrapper import Consistency


class AsyncConsistency:
    """``await guarded.validate(...)`` instead of ``guarded.validate(...)``."""

    def __init__(self, guarded: Consistency) -> None:
        """Wrap an existing object. Prefer :meth:`open`, which also adapts the store."""
        self._guarded = guarded

    @classmethod
    async def open(
        cls, path: str | Path, *, store: Any, directory: PrincipalDirectory, scope: Scope, **kwargs: Any
    ) -> AsyncConsistency:
        """Like ``Consistency.open``. An async-native store must already be open."""
        # Only async-native stores define async_ methods of their own for these reads.
        adapted = AsyncStoreBridge(store) if hasattr(store, "async_get_chunk_records_by_ids") else store
        return cls(await anyio.to_thread.run_sync(
            partial(Consistency.open, path, store=adapted, directory=directory, scope=scope, **kwargs)
        ))

    @property
    def scope(self) -> Scope:
        return self._guarded.scope

    def __getattr__(self, name: str) -> Callable[..., Awaitable[Any]]:
        method = getattr(Consistency, name, None)
        if name.startswith("_") or name == "open" or not callable(method):
            raise AttributeError(f"AsyncConsistency has no method {name!r}")
        bound = getattr(self._guarded, name)

        @wraps(bound)
        async def call(*args: Any, **kwargs: Any) -> Any:
            return await anyio.to_thread.run_sync(partial(bound, *args, **kwargs))

        return call

    async def worker(
        self, interval: float, lease: Lease, stop_token: StopToken | None = None, **kwargs: Any
    ) -> WorkerReport:
        """Run maintenance passes until ``stop_token`` is set or this task is cancelled.

        On cancellation the current unit is finished and the lease released
        before the cancellation goes on.
        """
        cancelled = threading.Event()
        stop = _EitherEvent(cancelled, stop_token) if stop_token is not None else cancelled

        async def watch() -> None:
            try:
                await anyio.sleep_forever()
            finally:
                cancelled.set()

        async with anyio.create_task_group() as group:
            group.start_soon(watch)
            with anyio.CancelScope(shield=True):
                report = await anyio.to_thread.run_sync(
                    partial(self._guarded.worker, interval, lease, stop, **kwargs)
                )
            group.cancel_scope.cancel()
        return report


class _EitherEvent:
    """Set when either event is. Looks at the second one a few times a second."""

    def __init__(self, first: threading.Event, second: StopToken) -> None:
        self._first = first
        self._second = second

    def is_set(self) -> bool:
        return self._first.is_set() or self._second.is_set()

    def wait(self, timeout: float | None = None) -> bool:
        left = float("inf") if timeout is None else timeout
        while left > 0 and not self.is_set():
            step = min(left, 0.2)
            self._first.wait(step)
            left -= step
        return self.is_set()
