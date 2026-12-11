"""Unit tests for the 5-stage async Engine."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator, Sequence

from pydantic import BaseModel

from coffee_etl.core.contracts import (
    AuditScope,
    AuditSeverity,
    PayloadRef,
    Stage,
    TableModel,
    TaskEnvelope,
)
from coffee_etl.core.exceptions import PermanentError, TransientError
from coffee_etl.etl.runner import RetryPolicy
from coffee_etl.testing.memory import (
    MemoryAuditSink,
    MemoryErrorSink,
    MemoryResolver,
    MemorySink,
    MemorySource,
)
from coffee_etl.worker.engine import Engine, EngineConfig
from coffee_etl.worker.shutdown import ShutdownState


class Product(TableModel):
    __table_name__ = "products"
    id: str


class Sku(TableModel):
    __table_name__ = "skus"
    sku_id: str
    product_id: str


def _make_env(eid: str, data: bytes) -> TaskEnvelope:
    return TaskEnvelope(
        envelope_id=eid,
        trace_id=f"trace-{eid}",
        payload_ref=PayloadRef(scheme="inline", uri=f"mem://{eid}", inline_bytes=data),
    )


async def test_engine_fanout_waits_for_all_tables_before_ack() -> None:
    env = _make_env("e1", b"p1")
    source = MemorySource([env])
    resolver = MemoryResolver()
    sink = MemorySink()

    # batch_size=2 means products(1 row) and skus(2 rows): skus flushes immediately,
    # products flushes at shutdown/interval; ack must happen only after BOTH succeed.
    def transform(raw: bytes, _: TaskEnvelope) -> Iterator[BaseModel]:
        pid = raw.decode()
        yield Product(id=pid)
        yield Sku(sku_id=f"{pid}-a", product_id=pid)
        yield Sku(sku_id=f"{pid}-b", product_id=pid)

    engine = Engine(
        source=source,
        resolver=resolver,
        sink=sink,
        transform=transform,
        config=EngineConfig(batch_size=2, flush_interval_ms=20, install_signals=False),
    )
    await engine.run()

    assert len(sink.rows_by_table["products"]) == 1
    assert len(sink.rows_by_table["skus"]) == 2
    assert source.acked_ids == ["e1"]
    assert source.closed is True
    assert sink.closed is True
    assert resolver.closed is True


async def test_engine_zero_rows_and_pre_validate_short_circuit_ack() -> None:
    env_filtered = _make_env("filtered", b"CAPTCHA")
    env_empty = _make_env("empty", b"EMPTY")
    source = MemorySource([env_filtered, env_empty])
    resolver = MemoryResolver()
    sink = MemorySink()
    transform_calls: list[str] = []

    def pre_validate(raw: bytes, _: TaskEnvelope) -> bool:
        return raw != b"CAPTCHA"

    def transform(raw: bytes, env: TaskEnvelope) -> None:
        transform_calls.append(env.envelope_id)
        return None

    engine = Engine(
        source=source,
        resolver=resolver,
        sink=sink,
        pre_validate=pre_validate,
        transform=transform,
        config=EngineConfig(batch_size=10, flush_interval_ms=20, install_signals=False),
    )
    await engine.run()

    assert transform_calls == ["empty"]
    assert sink.rows_by_table == {}
    assert set(source.acked_ids) == {"filtered", "empty"}


async def test_engine_retries_transient_error_and_succeeds() -> None:
    ref = PayloadRef(scheme="oss", uri="oss://b/item1")
    env = TaskEnvelope(envelope_id="e1", trace_id="t1", payload_ref=ref)
    source = MemorySource([env])
    resolver = MemoryResolver(
        payloads={"oss://b/item1": b"ok"},
        faults={"oss://b/item1": [TransientError("503"), TransientError("timeout")]},
    )
    sink = MemorySink()
    error_sink = MemoryErrorSink()

    engine = Engine(
        source=source,
        resolver=resolver,
        sink=sink,
        error_sink=error_sink,
        transform=lambda raw, _: Product(id=raw.decode()),
        config=EngineConfig(
            retry_policy=RetryPolicy(max_attempts=3, base_delay_sec=0.005),
            flush_interval_ms=20,
            install_signals=False,
        ),
    )
    await engine.run()

    assert len(sink.rows_by_table["products"]) == 1
    assert error_sink.errors == []
    assert source.acked_ids == ["e1"]


async def test_engine_isolates_permanent_error_and_acks_after_error_sink() -> None:
    env = _make_env("bad1", b"corrupt")
    source = MemorySource([env])
    resolver = MemoryResolver()
    sink = MemorySink()
    audit_sink = MemoryAuditSink()
    error_sink = MemoryErrorSink()

    def bad_transform(_: bytes, __: TaskEnvelope) -> BaseModel:
        raise PermanentError("bad html", stage=Stage.MAP, code="BAD_HTML")

    engine = Engine(
        source=source,
        resolver=resolver,
        sink=sink,
        audit_sink=audit_sink,
        error_sink=error_sink,
        transform=bad_transform,
        config=EngineConfig(flush_interval_ms=20, install_signals=False),
    )
    await engine.run()

    assert len(error_sink.errors) == 1
    assert error_sink.errors[0].stage == Stage.MAP
    assert len(audit_sink.events) == 1
    assert audit_sink.events[0].scope == AuditScope.RECORD
    assert audit_sink.events[0].severity == AuditSeverity.ERROR
    assert source.acked_ids == ["bad1"]


async def test_engine_does_not_ack_when_error_sink_fails() -> None:
    env = _make_env("bad2", b"corrupt")
    source = MemorySource([env])
    resolver = MemoryResolver()
    sink = MemorySink()
    error_sink = MemoryErrorSink(fail_on_write=RuntimeError("disk full"))

    def bad_transform(_: bytes, __: TaskEnvelope) -> BaseModel:
        raise PermanentError("bad json", stage=Stage.MAP)

    engine = Engine(
        source=source,
        resolver=resolver,
        sink=sink,
        error_sink=error_sink,
        transform=bad_transform,
        config=EngineConfig(flush_interval_ms=20, install_signals=False),
    )
    await engine.run()

    assert source.acked_ids == []


async def test_engine_graceful_shutdown_drains_inflight_and_flushes() -> None:
    envelopes = [_make_env(f"e{i}", f"p{i}".encode()) for i in range(5)]

    class SlowSource(MemorySource):
        async def fetch(self) -> AsyncIterator[TaskEnvelope]:
            for idx, item in enumerate(self._envelopes):
                if idx == 2:
                    await asyncio.sleep(0.05)
                yield item

    source = SlowSource(envelopes)
    resolver = MemoryResolver()
    sink = MemorySink()

    async def slow_transform(raw: bytes, _: TaskEnvelope) -> BaseModel:
        await asyncio.sleep(0.02)
        return Product(id=raw.decode())

    engine = Engine(
        source=source,
        resolver=resolver,
        sink=sink,
        transform=slow_transform,
        config=EngineConfig(
            batch_size=100,
            flush_interval_ms=500,
            drain_timeout_sec=2.0,
            install_signals=False,
        ),
    )

    async def trigger_stop() -> None:
        await asyncio.sleep(0.025)
        engine.request_shutdown()

    stop_task = asyncio.create_task(trigger_stop())
    await engine.run()
    await stop_task

    assert engine.shutdown_coordinator.state == ShutdownState.STOPPED
    # At least the first 2 envelopes were fetched before stop and must be drained & acked.
    assert len(sink.rows_by_table.get("products", [])) >= 2
    assert len(source.acked_ids) == len(sink.rows_by_table.get("products", []))


async def test_engine_batch_write_failure_routes_to_error_sink() -> None:
    env = _make_env("e1", b"p1")
    source = MemorySource([env])
    resolver = MemoryResolver()
    error_sink = MemoryErrorSink()

    def failing_write(_: str, __: Sequence[BaseModel]) -> None:
        raise PermanentError("constraint violation", stage=Stage.LOAD, code="UNIQUE_ERR")

    sink = MemorySink(on_write=failing_write)
    engine = Engine(
        source=source,
        resolver=resolver,
        sink=sink,
        error_sink=error_sink,
        transform=lambda raw, _: Product(id=raw.decode()),
        config=EngineConfig(flush_interval_ms=20, install_signals=False),
    )
    await engine.run()

    assert len(error_sink.errors) == 1
    assert error_sink.errors[0].stage == Stage.LOAD
    assert source.acked_ids == ["e1"]
