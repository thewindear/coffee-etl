"""Redis Streams consumer-group TaskSource with XREADGROUP and XACK."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from typing import Any, Protocol, cast

from coffee_etl.core.contracts import PayloadRef, TaskEnvelope


class RedisStreamClientLike(Protocol):
    """Minimal async Redis client protocol for Streams consumption and testing."""

    async def xgroup_create(
        self,
        name: str,
        groupname: str,
        id: str = "$",
        mkstream: bool = False,
    ) -> Any: ...

    async def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: Mapping[str, str],
        count: int | None = None,
        block: int | None = None,
    ) -> Sequence[Any]: ...

    async def xack(self, name: str, groupname: str, *ids: str) -> int: ...

    async def aclose(self) -> None: ...


def _default_redis_decoder(
    stream: str,
    message_id: str,
    fields: Mapping[Any, Any],
) -> TaskEnvelope:
    raw_val = fields.get(b"payload") or fields.get("payload")
    if raw_val is None:
        # Fallback to first field value or JSON-like stringification
        first = next(iter(fields.values()), b"")
        raw_bytes = first if isinstance(first, bytes) else str(first).encode("utf-8")
    else:
        raw_bytes = raw_val if isinstance(raw_val, bytes) else str(raw_val).encode("utf-8")

    uri = f"redis://{stream}/{message_id}"
    return TaskEnvelope(
        envelope_id=f"{stream}:{message_id}",
        raw_ref=uri,
        payload_ref=PayloadRef(
            scheme="inline",
            uri=uri,
            inline_bytes=raw_bytes,
            size_bytes=len(raw_bytes),
        ),
    )


class RedisStreamSource:
    """Consumer-group TaskSource backed by Redis Streams (`XREADGROUP` / `XACK`)."""

    def __init__(
        self,
        *,
        stream: str,
        group: str,
        consumer_name: str,
        url: str = "redis://localhost:6379/0",
        client: RedisStreamClientLike | None = None,
        decoder: Callable[[str, str, Mapping[Any, Any]], TaskEnvelope] | None = None,
        count: int = 100,
        block_ms: int = 1000,
        max_empty_polls: int | None = None,
    ) -> None:
        self._stream = stream
        self._group = group
        self._consumer_name = consumer_name
        self._url = url
        self._client = client
        self._owns_client = client is None
        self._decoder = decoder or _default_redis_decoder
        self._count = count
        self._block_ms = block_ms
        self._max_empty_polls = max_empty_polls
        self._closed = False

    def _ensure_client(self) -> RedisStreamClientLike:
        if self._client is not None:
            return self._client
        try:
            import redis.asyncio as aioredis  # type: ignore[import-untyped]
        except ImportError as exc:
            raise ImportError(
                "redis is required for RedisStreamSource. "
                "Install with `pip install coffee-etl[redis]`."
            ) from exc
        self._client = cast(RedisStreamClientLike, cast(Any, aioredis).from_url(self._url))
        return self._client

    async def fetch(self) -> AsyncIterator[TaskEnvelope]:
        client = self._ensure_client()
        try:
            await client.xgroup_create(self._stream, self._group, id="0", mkstream=True)
        except Exception as exc:
            if "BUSYGROUP" not in str(exc):
                raise

        empty_polls = 0
        while not self._closed:
            batches = await client.xreadgroup(
                self._group,
                self._consumer_name,
                streams={self._stream: ">"},
                count=self._count,
                block=self._block_ms,
            )
            if not batches:
                empty_polls += 1
                if self._max_empty_polls is not None and empty_polls >= self._max_empty_polls:
                    break
                continue

            empty_polls = 0
            for stream_key, entries in batches:
                stream_name = (
                    stream_key.decode("utf-8")
                    if isinstance(stream_key, bytes)
                    else str(stream_key)
                )
                for raw_id, fields in entries:
                    msg_id = raw_id.decode("utf-8") if isinstance(raw_id, bytes) else str(raw_id)
                    envelope = self._decoder(stream_name, msg_id, fields)
                    meta = dict(envelope.meta)
                    meta["redis"] = {
                        "stream": stream_name,
                        "group": self._group,
                        "message_id": msg_id,
                    }
                    yield envelope.model_copy(update={"meta": meta})

    async def ack(self, envelope: TaskEnvelope) -> None:
        redis_raw = envelope.meta.get("redis")
        if not isinstance(redis_raw, dict) or self._client is None:
            return
        redis_meta = cast(dict[str, Any], redis_raw)
        await self._client.xack(
            str(redis_meta["stream"]),
            str(redis_meta["group"]),
            str(redis_meta["message_id"]),
        )

    async def nack(self, envelope: TaskEnvelope, *, requeue: bool = True) -> None:
        # Leave unacknowledged in Redis PEL for claiming/replay.
        _ = (envelope, requeue)

    async def close(self) -> None:
        self._closed = True
        if self._client is not None and self._owns_client:
            await self._client.aclose()
