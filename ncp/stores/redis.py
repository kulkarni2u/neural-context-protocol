"""Future Redis-backed ephemeral store helpers for NCP R2."""

from __future__ import annotations

from pathlib import Path


class RedisStore:
    """Placeholder for the R2 Redis store.

    Redis is intended for ephemeral coordination concerns such as whisper fanout,
    rate-limit state, and hot-path caches. It is not the durable source of truth.
    """

    def __init__(self, url: str, *, stream: str = "ncp:whispers") -> None:
        self.url = url
        self.stream = stream
        raise NotImplementedError(
            "RedisStore is a placeholder for a future Redis-backed fast-path store. "
            "Use RedisCoordination / AsyncRedisCoordination with PgvectorStore or "
            "AsyncPgvectorStore for Redis whisper coordination, or keep store.type=sqlite."
        )


def infra_hint(project_root: str | Path) -> str:
    root = Path(project_root)
    return (
        f"Start local Redis with {root / 'scripts' / 'infra_up.sh'} and set NCP_REDIS_URL "
        "when the Redis-backed fast-path lands."
    )
