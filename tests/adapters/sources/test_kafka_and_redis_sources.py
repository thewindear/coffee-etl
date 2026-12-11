"""Unit tests for KafkaSource and RedisStreamSource using protocol-level fake clients."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from coffee_etl.adapters.sources.kafka import KafkaSource
from coffee_etl.adapters.sources.redis_stream import RedisStreamSource
from coffee_etl.core.protocols import TaskSource


@dataclass
class _FakeKafkaMessage:
    topic: str
    partition: int
    offset: int
    value: bytes


class _FakeKafkaConsumer:
    def __init__(self, messages: list[_FakeKafkaMessage]) -> None:
        self._messages = messages
        self.started = False
        self.stopped = False
        self.commits: list[dict[Any, int]] = []

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def commit(self, offsets: Mapping[Any, Any] | None = None) -> None:
        if offsets is not None:
            self.commits.append({k: int(v) for k, v in offsets.items()})

    async def __aiter__(self) -> AsyncIterator[_FakeKafkaMessage]:
        for msg in self._messages:
            yield msg


class _FakeRedisClient:
    def __init__(self, batches: list[list[Any]]) -> None:
        self._batches = list(batches)
        self.groups_created: list[tuple[str, str]] = []
        self.acked: list[tuple[str, str, tuple[str, ...]]] = []
        self.closed = False

    async def xgroup_create(
        self, name: str, groupname: str, id: str = "$", mkstream: bool = False
    ) -> None:
        self.groups_created.append((name, groupname))

    async def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: Mapping[str, str],
        count: int | None = None,
        block: int | None = None,
    ) -> Sequence[Any]:
        if self._batches:
            return self._batches.pop(0)
        return []

    async def xack(self, name: str, groupname: str, *ids: str) -> int:
        self.acked.append((name, groupname, ids))
        return len(ids)

    async def aclose(self) -> None:
        self.closed = True


async def test_kafka_source_commits_only_contiguous_watermarks() -> None:
    consumer = _FakeKafkaConsumer(
        [
            _FakeKafkaMessage("orders", 0, 100, b"a"),
            _FakeKafkaMessage("orders", 0, 101, b"b"),
            _FakeKafkaMessage("orders", 0, 102, b"c"),
        ]
    )
    source = KafkaSource(topics=("orders",), consumer=consumer)
    assert isinstance(source, TaskSource)

    envelopes = [env async for env in source.fetch()]
    assert len(envelopes) == 3

    # Ack 102 first (out-of-order) -> must NOT commit
    await source.ack(envelopes[2])
    assert consumer.commits == []

    # Ack 100 -> commits 101
    await source.ack(envelopes[0])
    assert consumer.commits == [{("orders", 0): 101}]

    # Ack 101 -> advances past 102 and commits 103
    await source.ack(envelopes[1])
    assert consumer.commits[-1] == {("orders", 0): 103}

    await source.close()
    assert consumer.stopped is True


async def test_redis_stream_source_reads_and_xacks() -> None:
    client = _FakeRedisClient(
        batches=[
            [
                (
                    b"etl:items",
                    [
                        (b"1-0", {b"payload": b'{"id": 1}'}),
                        (b"2-0", {b"payload": b'{"id": 2}'}),
                    ],
                )
            ]
        ]
    )
    source = RedisStreamSource(
        stream="etl:items",
        group="workers",
        consumer_name="w1",
        client=client,
        max_empty_polls=1,
    )
    assert isinstance(source, TaskSource)

    envelopes = [env async for env in source.fetch()]
    assert len(envelopes) == 2
    assert client.groups_created == [("etl:items", "workers")]

    await source.ack(envelopes[0])
    await source.nack(envelopes[1], requeue=True)
    assert client.acked == [("etl:items", "workers", ("1-0",))]
