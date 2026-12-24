"""Redis-backed ephemeral coordination helpers for the 0.2.0 rollout."""

from __future__ import annotations

from collections.abc import Callable, Sequence
import time
from typing import Any

import anyio

from ncp.stores.base import NCPStoreUnavailableError
from ncp.types import (
    CONFIDENCE_EXEMPT_WHISPER_TYPES,
    Whisper,
    resolve_whisper_thread,
    whisper_delivery_rank,
)


def _is_superseded_progress(payload: dict[str, str], newer: Whisper) -> bool:
    """True when a stored whisper hash is an older progress report on ``newer``'s thread."""

    if not payload:
        return False
    return (
        payload.get("whisper_type") == "progress"
        and payload.get("from_agent") == newer.from_agent
        and payload.get("target") == newer.target
        and (payload.get("thread_id") or None) == newer.thread_id
        and (payload.get("task_id") or None) == newer.task_id
        and (payload.get("pipeline_id") or None) == newer.pipeline_id
    )


def _delivery_ttl_seconds(payload: dict[str, str], *, now: float) -> int:
    """TTL for a broadcast's delivery hash: the payload's remaining life + 5s.

    Matches the payload key's own ``EXPIRE ttl_seconds + 5`` so the receipts
    disappear with the whisper instead of living forever.
    """
    try:
        expires_at = float(payload.get("expires_at") or 0.0)
    except ValueError:
        expires_at = 0.0
    if expires_at <= 0.0:
        try:
            expires_at = float(payload["created_at"]) + int(payload.get("ttl_seconds", 1800))
        except (KeyError, ValueError):
            expires_at = now + 1800
    return max(1, int(expires_at - now) + 5)


def _may_consume(payload: dict[str, str], agent_id: str | None) -> bool:
    """Whether ``agent_id`` may delete this targeted whisper.

    ``None`` is the unattributed library path and stays unchecked; an
    attributed ack must come from the whisper's target or its sender.
    """
    if agent_id is None:
        return True
    return agent_id in (payload.get("target"), payload.get("from_agent"))


def _default_redis_factory(url: str) -> Any:
    try:
        import redis
    except ModuleNotFoundError as exc:  # pragma: no cover - depends on optional extra
        raise NCPStoreUnavailableError(
            "Redis coordination requires the redis client. Install it with: pip install 'neural-context-protocol[redis]'"
        ) from exc
    return redis.from_url(url, decode_responses=True)


class RedisCoordination:
    """Ephemeral Redis coordination for whispers and fetch-session state."""

    def __init__(
        self,
        url: str,
        *,
        stream: str = "ncp:whispers",
        client_factory: Callable[[str], Any] | None = None,
    ) -> None:
        self.url = url
        self.stream = stream
        self._client_factory = client_factory or _default_redis_factory
        self._client: Any | None = None

    @property
    def whisper_index_prefix(self) -> str:
        return f"{self.stream}:target"

    @property
    def whisper_payload_prefix(self) -> str:
        return f"{self.stream}:payload"

    @property
    def fetch_prefix(self) -> str:
        return f"{self.stream}:fetch"

    @property
    def whisper_delivery_prefix(self) -> str:
        return f"{self.stream}:delivered"

    def get_whisper(self, whisper_id: str) -> Whisper | None:
        client = self._client_or_raise()
        return self._load_whisper(client, whisper_id)

    def emit_whisper(self, whisper: Whisper) -> None:
        client = self._client_or_raise()
        whisper = Whisper.model_validate(whisper.model_dump())
        parent = (
            self._load_whisper(client, whisper.in_reply_to)
            if whisper.thread_id is None and whisper.in_reply_to is not None
            else None
        )
        whisper = resolve_whisper_thread(whisper, parent)
        if whisper.whisper_type == "progress":
            self._coalesce_progress(client, whisper)
        payload_key = self._payload_key(whisper.whisper_id)
        index_key = self._target_index_key(whisper.target)
        expires_at = whisper.created_at + whisper.ttl_seconds
        client.hset(
            payload_key,
            mapping={
                "whisper_id": whisper.whisper_id,
                "pipeline_id": whisper.pipeline_id or "",
                "from_agent": whisper.from_agent,
                "target": whisper.target,
                "whisper_type": whisper.whisper_type,
                "payload": whisper.payload,
                "confidence": str(whisper.confidence),
                "ref": whisper.ref or "",
                "created_at": str(whisper.created_at),
                "ttl_seconds": str(whisper.ttl_seconds),
                "expires_at": str(expires_at),
                "dissent_target": whisper.dissent_target or "",
                "in_reply_to": whisper.in_reply_to or "",
                "thread_id": whisper.thread_id or "",
                "task_id": whisper.task_id or "",
            },
        )
        client.expire(payload_key, whisper.ttl_seconds + 5)
        self._prune_index(client, whisper.target)
        client.zadd(index_key, {whisper.whisper_id: whisper.created_at})

    def _prune_index(self, client: Any, target: str) -> None:
        """Drop index entries whose payload has expired (and their receipts).

        Run on emit so a target that never peeks still has its index zset
        trimmed whenever anyone writes to it, instead of growing forever.
        """
        index_key = self._target_index_key(target)
        indexed_ids = [str(whisper_id) for whisper_id in client.zrange(index_key, 0, -1)]
        payloads = self._hgetall_many(client, [self._payload_key(whisper_id) for whisper_id in indexed_ids])
        for whisper_id, payload in zip(indexed_ids, payloads, strict=True):
            if payload:
                continue
            client.zrem(index_key, whisper_id)
            if target == "*":
                client.delete(self._delivery_key(whisper_id))

    def peek_whispers(
        self,
        *,
        agent_id: str,
        pipeline_id: str | None = None,
        max_items: int = 3,
        min_confidence: float = 0.60,
        task_ids: Sequence[str] | None = None,
        whisper_types: Sequence[str] | None = None,
    ) -> list[Whisper]:
        client = self._client_or_raise()
        wanted_tasks = None if task_ids is None else set(task_ids)
        wanted_types = None if whisper_types is None else set(whisper_types)
        if (wanted_tasks is not None and not wanted_tasks) or (wanted_types is not None and not wanted_types):
            return []
        loaded: dict[str, Whisper] = {}
        for target in (agent_id, "*"):
            indexed_ids = list(client.zrange(self._target_index_key(target), 0, -1))
            if target == "*":
                delivered = self._hgetall_many(client, [self._delivery_key(whisper_id) for whisper_id in indexed_ids])
                indexed_ids = [
                    whisper_id
                    for whisper_id, delivered_payload in zip(indexed_ids, delivered, strict=True)
                    if agent_id not in delivered_payload
                ]
            payloads = self._hgetall_many(client, [self._payload_key(whisper_id) for whisper_id in indexed_ids])
            for whisper_id, payload in zip(indexed_ids, payloads, strict=True):
                if whisper_id in loaded:
                    continue
                whisper = self._whisper_from_payload(payload)
                if whisper is None:
                    client.zrem(self._target_index_key(target), whisper_id)
                    continue
                if pipeline_id is None:
                    if whisper.pipeline_id is not None:
                        continue
                elif whisper.pipeline_id != pipeline_id:
                    continue
                if whisper.whisper_type not in CONFIDENCE_EXEMPT_WHISPER_TYPES and whisper.confidence < min_confidence:
                    continue
                if wanted_tasks is not None and whisper.task_id not in wanted_tasks:
                    continue
                if wanted_types is not None and whisper.whisper_type not in wanted_types:
                    continue
                loaded[whisper_id] = whisper

        ordered = sorted(
            loaded.values(),
            key=lambda whisper: (whisper_delivery_rank(whisper.whisper_type), whisper.created_at),
        )
        return ordered[:max_items]

    def scan_whispers(self, *, whisper_type: str | None = None) -> list[Whisper]:
        """Every queued whisper regardless of target, newest first. Read-only.

        Never acknowledges, drops or rewrites anything (unlike ``peek_whispers``
        this does not even prune dangling index entries). Used by the overview
        for newest-``result`` and activity facts; expired payloads are already
        gone from Redis, so callers only need to apply their own ``ttl_seconds``
        check when they want to be strict.
        """
        client = self._client_or_raise()
        ids = self._iter_whisper_ids(client)
        found: list[Whisper] = []
        for payload in self._hgetall_many(client, [self._payload_key(i) for i in ids]):
            whisper = self._whisper_from_payload(payload)
            if whisper is not None and (whisper_type is None or whisper.whisper_type == whisper_type):
                found.append(whisper)
        found.sort(key=lambda w: (-w.created_at, w.whisper_id))
        return found

    def acknowledge_whispers(self, whisper_ids: list[str], *, agent_id: str | None = None) -> int:
        if not whisper_ids:
            return 0
        client = self._client_or_raise()
        deleted = 0
        for whisper_id in whisper_ids:
            payload = client.hgetall(self._payload_key(whisper_id))
            if payload:
                target = payload.get("target", "")
                if target == "*":
                    if agent_id is None:
                        # Cannot attribute a broadcast acknowledgement to a specific
                        # recipient; skip rather than deleting it for every recipient.
                        continue
                    now = time.time()
                    delivery_key = self._delivery_key(whisper_id)
                    client.hset(delivery_key, mapping={agent_id: str(now)})
                    client.expire(delivery_key, _delivery_ttl_seconds(payload, now=now))
                    deleted += 1
                    continue
                if not _may_consume(payload, agent_id):
                    # Only the target (or the sender) may delete a targeted whisper.
                    continue
                if target:
                    client.zrem(self._target_index_key(target), whisper_id)
            deleted += int(bool(client.delete(self._payload_key(whisper_id))))
        return deleted

    def whisper_stats(self, *, pipeline_id: str | None = None) -> dict[str, float | int | dict[str, int] | None]:
        client = self._client_or_raise()
        count = 0
        latest: float | None = None
        by_type: dict[str, int] = {}
        whisper_ids = self._iter_whisper_ids(client)[:1000]
        payloads = self._hgetall_many(client, [self._payload_key(whisper_id) for whisper_id in whisper_ids])
        for payload in payloads:
            whisper = self._whisper_from_payload(payload)
            if whisper is None:
                continue
            if pipeline_id is not None and whisper.pipeline_id != pipeline_id:
                continue
            count += 1
            latest = whisper.created_at if latest is None else max(latest, whisper.created_at)
            by_type[whisper.whisper_type] = by_type.get(whisper.whisper_type, 0) + 1
        return {"count": count, "last_activity_at": latest, "by_type": by_type}

    def drain_whispers(
        self,
        *,
        agent_id: str,
        pipeline_id: str | None = None,
        max_items: int = 3,
        min_confidence: float = 0.60,
    ) -> list[Whisper]:
        whispers = self.peek_whispers(
            agent_id=agent_id,
            pipeline_id=pipeline_id,
            max_items=max_items,
            min_confidence=min_confidence,
        )
        self.acknowledge_whispers([whisper.whisper_id for whisper in whispers], agent_id=agent_id)
        return whispers

    def reset_fetch_session(self, session_id: str, *, pipeline_id: str | None = None, ttl_seconds: int = 3600) -> None:
        client = self._client_or_raise()
        client.hset(
            self._fetch_key(session_id),
            mapping={"fetch_count": "0", "pipeline_id": pipeline_id or ""},
        )
        client.expire(self._fetch_key(session_id), ttl_seconds)

    def claim_fetch_slot(
        self,
        session_id: str,
        *,
        pipeline_id: str | None = None,
        max_fetches: int = 3,
        ttl_seconds: int = 3600,
    ) -> tuple[int, str | None]:
        client = self._client_or_raise()
        key = self._fetch_key(session_id)
        # HINCRBY is a single atomic Redis command (Redis serializes commands
        # from concurrent clients), so this claim can't race the way a
        # hgetall-then-hset read-modify-write could: two concurrent callers
        # for the same session_id can no longer both observe a stale
        # pre-increment count and both slip past the max_fetches check.
        updated = int(client.hincrby(key, "fetch_count", 1))
        if updated > max_fetches:
            # Revert the over-limit claim so fetch_count doesn't keep
            # climbing past max_fetches on repeated rejected attempts.
            client.hincrby(key, "fetch_count", -1)
            raise ValueError(f"ncp_fetch limit reached: max {max_fetches} per session")
        if pipeline_id is not None:
            client.hset(key, mapping={"pipeline_id": pipeline_id})
            resolved_pipeline: str | None = pipeline_id
        else:
            # hsetnx: never replace a pipeline_id another caller just stored.
            client.hsetnx(key, "pipeline_id", "")
            resolved_pipeline = client.hgetall(key).get("pipeline_id") or None
        client.expire(key, ttl_seconds)
        return updated, resolved_pipeline

    def fetch_budget_remaining(self, session_id: str, *, max_fetches: int = 3) -> int:
        """Report the real remaining fetch budget without consuming a slot."""
        client = self._client_or_raise()
        payload = client.hgetall(self._fetch_key(session_id))
        current = int(payload.get("fetch_count", "0") or 0)
        return max(0, max_fetches - current)

    def _payload_key(self, whisper_id: str) -> str:
        return f"{self.whisper_payload_prefix}:{whisper_id}"

    def _target_index_key(self, target: str) -> str:
        return f"{self.whisper_index_prefix}:{target}"

    def _fetch_key(self, session_id: str) -> str:
        return f"{self.fetch_prefix}:{session_id}"

    def _delivery_key(self, whisper_id: str) -> str:
        return f"{self.whisper_delivery_prefix}:{whisper_id}"

    def _is_delivered(self, client: Any, whisper_id: str, agent_id: str) -> bool:
        return agent_id in client.hgetall(self._delivery_key(whisper_id))

    def _coalesce_progress(self, client: Any, whisper: Whisper) -> None:
        """Drop still-queued older progress whispers on the same thread.

        Best-effort (read-then-delete, not a single atomic step): two
        concurrent progress emits may both survive, which costs one extra
        queue entry and nothing else.
        """

        index_key = self._target_index_key(whisper.target)
        indexed_ids = [str(whisper_id) for whisper_id in client.zrange(index_key, 0, -1)]
        payloads = self._hgetall_many(client, [self._payload_key(whisper_id) for whisper_id in indexed_ids])
        for whisper_id, payload in zip(indexed_ids, payloads, strict=True):
            if whisper_id != whisper.whisper_id and _is_superseded_progress(payload, whisper):
                client.zrem(index_key, whisper_id)
                client.delete(self._payload_key(whisper_id))

    def _load_whisper(self, client: Any, whisper_id: str) -> Whisper | None:
        payload = client.hgetall(self._payload_key(whisper_id))
        return self._whisper_from_payload(payload)

    def _hgetall_many(self, client: Any, keys: list[str]) -> list[dict[str, str]]:
        if not keys:
            return []
        if hasattr(client, "pipeline"):
            pipe = client.pipeline()
            for key in keys:
                pipe.hgetall(key)
            return [dict(payload) for payload in pipe.execute()]
        return [dict(client.hgetall(key)) for key in keys]

    def _whisper_from_payload(self, payload: dict[str, str]) -> Whisper | None:
        if not payload:
            return None
        whisper = Whisper(
            whisper_id=str(payload["whisper_id"]),
            pipeline_id=str(payload.get("pipeline_id") or "") or None,
            from_agent=str(payload["from_agent"]),
            target=str(payload["target"]),
            whisper_type=str(payload["whisper_type"]),
            payload=str(payload["payload"]),
            confidence=float(payload["confidence"]),
            ref=str(payload.get("ref") or "") or None,
            created_at=float(payload["created_at"]),
            ttl_seconds=int(payload.get("ttl_seconds", 1800)),
            dissent_target=str(payload.get("dissent_target") or "") or None,
            in_reply_to=str(payload.get("in_reply_to") or "") or None,
            thread_id=str(payload.get("thread_id") or "") or None,
            task_id=str(payload.get("task_id") or "") or None,
        )
        return whisper

    def _iter_whisper_ids(self, client: Any) -> list[str]:
        pattern = f"{self.whisper_payload_prefix}:*"
        if hasattr(client, "scan_iter"):
            return [str(key).split(":")[-1] for key in client.scan_iter(match=pattern)]
        if hasattr(client, "keys"):
            return [str(key).split(":")[-1] for key in client.keys(pattern)]
        hashes = getattr(client, "hashes", None)
        if isinstance(hashes, dict):
            return [
                str(key).split(":")[-1]
                for key in hashes
                if str(key).startswith(f"{self.whisper_payload_prefix}:")
            ]
        return []

    def _client_or_raise(self, *, attempts: int = 2, delay_seconds: float = 0.1) -> Any:
        if self._client is not None:
            return self._client
        last_exc: Exception | None = None
        for attempt in range(attempts):
            try:
                self._client = self._client_factory(self.url)
                return self._client
            except NCPStoreUnavailableError:
                raise
            except Exception as exc:  # pragma: no cover - depends on runtime client
                last_exc = exc
                if attempt < attempts - 1:
                    time.sleep(delay_seconds)
        raise NCPStoreUnavailableError(
            f"Redis coordination unavailable at {self.url} after {attempts} attempts: {last_exc}"
        ) from last_exc


# ---------------------------------------------------------------------------
# Async Redis coordination — uses redis.asyncio for native async whispers
# ---------------------------------------------------------------------------

def _default_async_redis_factory(url: str) -> Any:
    try:
        import redis.asyncio as aioredis  # type: ignore[import]
    except (ModuleNotFoundError, ImportError) as exc:  # pragma: no cover
        raise NCPStoreUnavailableError(
            "AsyncRedisCoordination requires the redis client. "
            "Install it with: pip install 'neural-context-protocol[redis]'"
        ) from exc
    return aioredis.from_url(url, decode_responses=True)


class AsyncRedisCoordination:
    """Async Redis coordination for whispers using redis.asyncio — no thread shim."""

    def __init__(
        self,
        url: str,
        *,
        stream: str = "ncp:whispers",
        client_factory: Callable[[str], Any] | None = None,
    ) -> None:
        self.url = url
        self.stream = stream
        self._client_factory = client_factory or _default_async_redis_factory
        self._client: Any | None = None

    @property
    def whisper_index_prefix(self) -> str:
        return f"{self.stream}:target"

    @property
    def whisper_payload_prefix(self) -> str:
        return f"{self.stream}:payload"

    @property
    def fetch_prefix(self) -> str:
        return f"{self.stream}:fetch"

    @property
    def whisper_delivery_prefix(self) -> str:
        return f"{self.stream}:delivered"

    def _payload_key(self, whisper_id: str) -> str:
        return f"{self.whisper_payload_prefix}:{whisper_id}"

    def _target_index_key(self, target: str) -> str:
        return f"{self.whisper_index_prefix}:{target}"

    def _delivery_key(self, whisper_id: str) -> str:
        return f"{self.whisper_delivery_prefix}:{whisper_id}"

    async def _aclient_or_raise(self, *, attempts: int = 2, delay_seconds: float = 0.1) -> Any:
        if self._client is not None:
            return self._client
        last_exc: Exception | None = None
        for attempt in range(attempts):
            try:
                self._client = self._client_factory(self.url)
                return self._client
            except NCPStoreUnavailableError:
                raise
            except Exception as exc:  # pragma: no cover - depends on runtime client
                last_exc = exc
                if attempt < attempts - 1:
                    await anyio.sleep(delay_seconds)
        raise NCPStoreUnavailableError(
            f"Redis coordination unavailable at {self.url} after {attempts} attempts: {last_exc}"
        ) from last_exc

    async def get_whisper(self, whisper_id: str) -> Whisper | None:
        client = await self._aclient_or_raise()
        return await self._async_load_whisper(client, whisper_id)

    async def emit_whisper(self, whisper: Whisper) -> None:
        client = await self._aclient_or_raise()
        whisper = Whisper.model_validate(whisper.model_dump())
        parent = (
            await self._async_load_whisper(client, whisper.in_reply_to)
            if whisper.thread_id is None and whisper.in_reply_to is not None
            else None
        )
        whisper = resolve_whisper_thread(whisper, parent)
        if whisper.whisper_type == "progress":
            await self._async_coalesce_progress(client, whisper)
        payload_key = self._payload_key(whisper.whisper_id)
        index_key = self._target_index_key(whisper.target)
        expires_at = whisper.created_at + whisper.ttl_seconds
        await client.hset(
            payload_key,
            mapping={
                "whisper_id": whisper.whisper_id,
                "pipeline_id": whisper.pipeline_id or "",
                "from_agent": whisper.from_agent,
                "target": whisper.target,
                "whisper_type": whisper.whisper_type,
                "payload": whisper.payload,
                "confidence": str(whisper.confidence),
                "ref": whisper.ref or "",
                "created_at": str(whisper.created_at),
                "ttl_seconds": str(whisper.ttl_seconds),
                "expires_at": str(expires_at),
                "dissent_target": whisper.dissent_target or "",
                "in_reply_to": whisper.in_reply_to or "",
                "thread_id": whisper.thread_id or "",
                "task_id": whisper.task_id or "",
            },
        )
        await client.expire(payload_key, whisper.ttl_seconds + 5)
        await self._async_prune_index(client, whisper.target)
        await client.zadd(index_key, {whisper.whisper_id: whisper.created_at})

    async def _async_prune_index(self, client: Any, target: str) -> None:
        """Async counterpart of ``RedisCoordination._prune_index``."""
        index_key = self._target_index_key(target)
        for raw_id in await client.zrange(index_key, 0, -1):
            whisper_id = str(raw_id)
            if await client.hgetall(self._payload_key(whisper_id)):
                continue
            await client.zrem(index_key, whisper_id)
            if target == "*":
                await client.delete(self._delivery_key(whisper_id))

    async def drain_whispers(
        self,
        *,
        agent_id: str,
        pipeline_id: str | None = None,
        max_items: int = 3,
        min_confidence: float = 0.60,
    ) -> list[Whisper]:
        whispers = await self._async_peek_whispers(
            agent_id=agent_id,
            pipeline_id=pipeline_id,
            max_items=max_items,
            min_confidence=min_confidence,
        )
        await self._async_acknowledge_whispers([w.whisper_id for w in whispers], agent_id=agent_id)
        return whispers

    async def peek_whispers(
        self,
        *,
        agent_id: str,
        pipeline_id: str | None = None,
        max_items: int = 3,
        min_confidence: float = 0.60,
        task_ids: Sequence[str] | None = None,
        whisper_types: Sequence[str] | None = None,
    ) -> list[Whisper]:
        """Return deliverable whispers for ``agent_id`` without acknowledging them.

        Async mirror of ``RedisCoordination.peek_whispers``: same target,
        delivery, pipeline, confidence, task_ids and whisper_types filtering
        and the same ordering.
        """
        return await self._async_peek_whispers(
            agent_id=agent_id,
            pipeline_id=pipeline_id,
            max_items=max_items,
            min_confidence=min_confidence,
            task_ids=task_ids,
            whisper_types=whisper_types,
        )

    async def scan_whispers(self, *, whisper_type: str | None = None) -> list[Whisper]:
        """Async mirror of ``RedisCoordination.scan_whispers`` (read-only, newest first)."""
        client = await self._aclient_or_raise()
        found: list[Whisper] = []
        for whisper_id in await self._async_iter_whisper_ids(client):
            whisper = await self._async_load_whisper(client, whisper_id)
            if whisper is not None and (whisper_type is None or whisper.whisper_type == whisper_type):
                found.append(whisper)
        found.sort(key=lambda w: (-w.created_at, w.whisper_id))
        return found

    async def _async_peek_whispers(
        self,
        *,
        agent_id: str,
        pipeline_id: str | None,
        max_items: int,
        min_confidence: float,
        task_ids: Sequence[str] | None = None,
        whisper_types: Sequence[str] | None = None,
    ) -> list[Whisper]:
        wanted_tasks = None if task_ids is None else set(task_ids)
        wanted_types = None if whisper_types is None else set(whisper_types)
        if (wanted_tasks is not None and not wanted_tasks) or (wanted_types is not None and not wanted_types):
            return []
        client = await self._aclient_or_raise()
        loaded: dict[str, Whisper] = {}
        for target in (agent_id, "*"):
            for whisper_id in await client.zrange(self._target_index_key(target), 0, -1):
                if whisper_id in loaded:
                    continue
                if target == "*" and await self._async_is_delivered(client, whisper_id, agent_id):
                    continue
                whisper = await self._async_load_whisper(client, whisper_id)
                if whisper is None:
                    await client.zrem(self._target_index_key(target), whisper_id)
                    continue
                if pipeline_id is None:
                    if whisper.pipeline_id is not None:
                        continue
                elif whisper.pipeline_id != pipeline_id:
                    continue
                if whisper.whisper_type not in CONFIDENCE_EXEMPT_WHISPER_TYPES and whisper.confidence < min_confidence:
                    continue
                if wanted_tasks is not None and whisper.task_id not in wanted_tasks:
                    continue
                if wanted_types is not None and whisper.whisper_type not in wanted_types:
                    continue
                loaded[whisper_id] = whisper
        ordered = sorted(
            loaded.values(),
            key=lambda w: (whisper_delivery_rank(w.whisper_type), w.created_at),
        )
        return ordered[:max_items]

    async def acknowledge_whispers(self, whisper_ids: Sequence[str], *, agent_id: str | None = None) -> int:
        if not whisper_ids:
            return 0
        client = await self._aclient_or_raise()
        deleted = 0
        for whisper_id in whisper_ids:
            payload = await client.hgetall(self._payload_key(whisper_id))
            if payload:
                target = payload.get("target", "")
                if target == "*":
                    if agent_id is None:
                        # Same as the sync path: an unattributed broadcast ack
                        # must not delete the whisper for every recipient.
                        continue
                    now = time.time()
                    delivery_key = self._delivery_key(whisper_id)
                    await client.hset(delivery_key, mapping={agent_id: str(now)})
                    await client.expire(delivery_key, _delivery_ttl_seconds(payload, now=now))
                    deleted += 1
                    continue
                if not _may_consume(payload, agent_id):
                    continue
                if target:
                    await client.zrem(self._target_index_key(target), whisper_id)
            deleted += int(bool(await client.delete(self._payload_key(whisper_id))))
        return deleted

    async def _async_acknowledge_whispers(self, whisper_ids: Sequence[str], *, agent_id: str | None = None) -> int:
        return await self.acknowledge_whispers(whisper_ids, agent_id=agent_id)

    async def _async_coalesce_progress(self, client: Any, whisper: Whisper) -> None:
        """Async counterpart of ``RedisCoordination._coalesce_progress``."""

        index_key = self._target_index_key(whisper.target)
        for raw_id in await client.zrange(index_key, 0, -1):
            whisper_id = str(raw_id)
            if whisper_id == whisper.whisper_id:
                continue
            payload = await client.hgetall(self._payload_key(whisper_id))
            if _is_superseded_progress(payload, whisper):
                await client.zrem(index_key, whisper_id)
                await client.delete(self._payload_key(whisper_id))

    async def _async_is_delivered(self, client: Any, whisper_id: str, agent_id: str) -> bool:
        return agent_id in await client.hgetall(self._delivery_key(whisper_id))

    async def _async_load_whisper(self, client: Any, whisper_id: str) -> Whisper | None:
        payload = await client.hgetall(self._payload_key(whisper_id))
        if not payload:
            return None
        return Whisper(
            whisper_id=str(payload["whisper_id"]),
            pipeline_id=str(payload.get("pipeline_id") or "") or None,
            from_agent=str(payload["from_agent"]),
            target=str(payload["target"]),
            whisper_type=str(payload["whisper_type"]),
            payload=str(payload["payload"]),
            confidence=float(payload["confidence"]),
            ref=str(payload.get("ref") or "") or None,
            created_at=float(payload["created_at"]),
            ttl_seconds=int(payload.get("ttl_seconds", 1800)),
            dissent_target=str(payload.get("dissent_target") or "") or None,
            in_reply_to=str(payload.get("in_reply_to") or "") or None,
            thread_id=str(payload.get("thread_id") or "") or None,
            task_id=str(payload.get("task_id") or "") or None,
        )

    async def _async_iter_whisper_ids(self, client: Any) -> list[str]:
        pattern = f"{self.whisper_payload_prefix}:*"
        if hasattr(client, "scan_iter"):
            return [
                str(key).split(":")[-1]
                async for key in client.scan_iter(match=pattern)
            ]
        if hasattr(client, "keys"):
            return [str(key).split(":")[-1] for key in await client.keys(pattern)]
        hashes = getattr(client, "hashes", None)
        if isinstance(hashes, dict):
            return [
                str(key).split(":")[-1]
                for key in hashes
                if str(key).startswith(f"{self.whisper_payload_prefix}:")
            ]
        return []

    async def async_whisper_stats(
        self,
        *,
        pipeline_id: str | None = None,
    ) -> dict[str, float | int | dict[str, int] | None]:
        client = await self._aclient_or_raise()
        count = 0
        latest: float | None = None
        by_type: dict[str, int] = {}
        for whisper_id in await self._async_iter_whisper_ids(client):
            whisper = await self._async_load_whisper(client, whisper_id)
            if whisper is None:
                continue
            if pipeline_id is not None and whisper.pipeline_id != pipeline_id:
                continue
            count += 1
            latest = whisper.created_at if latest is None else max(latest, whisper.created_at)
            by_type[whisper.whisper_type] = by_type.get(whisper.whisper_type, 0) + 1
        return {"count": count, "last_activity_at": latest, "by_type": by_type}
