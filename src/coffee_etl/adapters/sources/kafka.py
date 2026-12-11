"""Kafka TaskSource with disabled auto-commit and contiguous watermark tracking."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from typing import Any, Protocol, cast

from coffee_etl.adapters.sources.offset_tracker import PartitionOffsetTracker
from coffee_etl.core.contracts import PayloadRef, TaskEnvelope


class KafkaConsumerLike(Protocol):
    """Minimal async Kafka consumer protocol for dependency injection and testing."""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def commit(self, offsets: Mapping[Any, Any] | None = None) -> None: ...

    def __aiter__(self) -> AsyncIterator[Any]: ...


def _default_kafka_decoder(msg: Any) -> TaskEnvelope:
    value = msg.value if msg.value is not None else b""
    raw_bytes = value if isinstance(value, bytes) else str(value).encode("utf-8")
    uri = f"kafka://{msg.topic}/{msg.partition}/{msg.offset}"
    return TaskEnvelope(
        envelope_id=f"{msg.topic}:{msg.partition}:{msg.offset}",
        raw_ref=uri,
        payload_ref=PayloadRef(
            scheme="inline",
            uri=uri,
            inline_bytes=raw_bytes,
            size_bytes=len(raw_bytes),
        ),
    )


class KafkaSource:
    """Stateless-worker Kafka TaskSource committing only contiguous completed offsets."""

    def __init__(
        self,
        *,
        topics: Sequence[str] = (),
        bootstrap_servers: str | Sequence[str] = "localhost:9092",
        group_id: str = "coffee-etl",
        consumer: KafkaConsumerLike | None = None,
        decoder: Callable[[Any], TaskEnvelope] | None = None,
        auto_offset_reset: str = "earliest",
        **consumer_kwargs: Any,
    ) -> None:
        self._topics = tuple(topics)
        self._bootstrap_servers = bootstrap_servers
        self._group_id = group_id
        self._consumer = consumer
        self._decoder = decoder or _default_kafka_decoder
        self._auto_offset_reset = auto_offset_reset
        self._consumer_kwargs = consumer_kwargs
        self._tracker = PartitionOffsetTracker()
        self._commit_lock = asyncio.Lock()
        self._started = False
        self._closed = False
        self._use_aiokafka_tp = consumer is None

    def _ensure_consumer(self) -> KafkaConsumerLike:
        if self._consumer is not None:
            return self._consumer
        try:
            from aiokafka import AIOKafkaConsumer  # type: ignore[import-untyped]
        except ImportError as exc:
            raise ImportError(
                "aiokafka is required for KafkaSource. "
                "Install with `pip install coffee-etl[kafka]`."
            ) from exc

        kwargs = dict(self._consumer_kwargs)
        kwargs["enable_auto_commit"] = False  # Always disabled for At-Least-Once safety
        self._consumer = cast(
            KafkaConsumerLike,
            AIOKafkaConsumer(
                *self._topics,
                bootstrap_servers=self._bootstrap_servers,
                group_id=self._group_id,
                auto_offset_reset=self._auto_offset_reset,
                **kwargs,
            ),
        )
        return self._consumer

    async def fetch(self) -> AsyncIterator[TaskEnvelope]:
        consumer = self._ensure_consumer()
        if not self._started:
            await consumer.start()
            self._started = True

        async for msg in consumer:
            if self._closed:
                break
            topic = str(msg.topic)
            partition = int(msg.partition)
            offset = int(msg.offset)
            self._tracker.track(topic, partition, offset)

            envelope = self._decoder(msg)
            meta = dict(envelope.meta)
            meta["kafka"] = {"topic": topic, "partition": partition, "offset": offset}
            yield envelope.model_copy(update={"meta": meta})

    async def ack(self, envelope: TaskEnvelope) -> None:
        kafka_raw = envelope.meta.get("kafka")
        if not isinstance(kafka_raw, dict):
            return
        kafka_meta = cast(dict[str, Any], kafka_raw)
        topic = str(kafka_meta["topic"])
        partition = int(kafka_meta["partition"])
        offset = int(kafka_meta["offset"])

        async with self._commit_lock:
            next_offset = self._tracker.mark_done(topic, partition, offset)
            if next_offset is None or self._consumer is None:
                return
            tp_key: Any = (topic, partition)
            if self._use_aiokafka_tp:
                from aiokafka import TopicPartition  # type: ignore[import-untyped]

                tp_key = cast(Any, TopicPartition)(topic, partition)
            await self._consumer.commit({tp_key: next_offset})

    async def nack(self, envelope: TaskEnvelope, *, requeue: bool = True) -> None:
        # Intentionally do not commit offset so partition replays from last contiguous watermark.
        _ = (envelope, requeue)

    async def close(self) -> None:
        self._closed = True
        if self._consumer is not None and self._started:
            await self._consumer.stop()
            self._started = False
