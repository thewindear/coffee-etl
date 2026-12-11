"""Tests for Engine observability integration."""

from __future__ import annotations

import asyncio
import random
from datetime import UTC, datetime

from coffee_etl.core.backpressure import ByteSemaphore
from coffee_etl.core.contracts import (
    AuditSeverity,
    PayloadRef,
    TableModel,
    TaskEnvelope,
)
from coffee_etl.observability import PipelineStats, SuccessLogMode
from coffee_etl.testing.memory import (
    MemoryAuditSink,
    MemoryErrorSink,
    MemoryResolver,
    MemorySink,
    MemorySource,
)
from coffee_etl.transform.context import FieldContext
from coffee_etl.worker.engine import Engine, EngineConfig


class OrderRow(TableModel):
    __table_name__ = "orders"
    id: int


class OrderItemRow(TableModel):
    __table_name__ = "order_items"
    order_id: int


def _make_env(env_id: str, payload: bytes, *, dt: datetime | None = None) -> TaskEnvelope:
    return TaskEnvelope(
        envelope_id=env_id,
        trace_id=f"trace-{env_id}",
        payload_ref=PayloadRef(
            scheme="inline",
            uri=f"mem://{env_id}",
            inline_bytes=payload,
            size_bytes=len(payload),
        ),
        received_at=dt or datetime(2026, 12, 11, 10, 0, tzinfo=UTC),
    )


async def test_fanout_single_settlement_clean_degraded_filtered_failed() -> None:
    dt = datetime(2026, 12, 11, 12, 0, tzinfo=UTC)
    envelopes = [
        _make_env("clean", b"clean", dt=dt),
        _make_env("degraded", b"degraded", dt=dt),
        _make_env("filtered_pre", b"skip", dt=dt),
        _make_env("filtered_empty", b"empty", dt=dt),
        _make_env("fail", b"fail", dt=dt),
    ]
    stats = PipelineStats()
    audit_sink = MemoryAuditSink()

    def pre_validate(raw: bytes, _env: TaskEnvelope) -> bool:
        return raw != b"skip"

    def transform(raw: bytes, _env: TaskEnvelope, ctx: FieldContext) -> list[TableModel]:
        if raw == b"empty":
            return []
        if raw == b"fail":
            raise ValueError("boom")
        if raw == b"degraded":
            ctx.opt_int("field_a", "not_a_number", default=0)
        # Fan-out: 1 envelope -> 2 models across 2 tables
        return [OrderRow(id=1), OrderItemRow(order_id=1)]

    engine = Engine(
        source=MemorySource(envelopes),
        resolver=MemoryResolver(),
        sink=MemorySink(),
        transform=transform,
        pre_validate=pre_validate,
        audit_sink=audit_sink,
        error_sink=MemoryErrorSink(),
        stats=stats,
        config=EngineConfig(
            pipeline_name="orders",
            batch_size=10,
            flush_interval_ms=10,
            install_signals=False,
        ),
    )
    await engine.run()

    daily = stats.get("orders", dt.date())
    assert daily is not None
    assert daily.fetched == 5
    assert daily.clean_success == 1
    assert daily.degraded_success == 1
    assert daily.filtered == 2
    assert daily.failed == 1
    assert dict(daily.written_rows_by_table) == {"orders": 2, "order_items": 2}


async def test_shared_byte_semaphore_and_stats_across_engines() -> None:
    dt = datetime(2026, 12, 11, 8, 0, tzinfo=UTC)
    shared_sem = ByteSemaphore(100)
    shared_stats = PipelineStats()

    def transform(_raw: bytes, _env: TaskEnvelope, _ctx: FieldContext) -> OrderRow:
        return OrderRow(id=1)

    e1 = Engine(
        source=MemorySource([_make_env("a1", b"12345", dt=dt)]),
        resolver=MemoryResolver(),
        sink=MemorySink(),
        transform=transform,
        byte_semaphore=shared_sem,
        stats=shared_stats,
        config=EngineConfig(
            pipeline_name="p1",
            batch_size=10,
            flush_interval_ms=10,
            install_signals=False,
        ),
    )
    e2 = Engine(
        source=MemorySource([_make_env("b1", b"12345", dt=dt), _make_env("b2", b"12345", dt=dt)]),
        resolver=MemoryResolver(),
        sink=MemorySink(),
        transform=transform,
        byte_semaphore=shared_sem,
        stats=shared_stats,
        config=EngineConfig(
            pipeline_name="p2",
            batch_size=10,
            flush_interval_ms=10,
            install_signals=False,
        ),
    )

    assert e1.byte_semaphore is shared_sem
    assert e2.byte_semaphore is shared_sem

    await asyncio.gather(e1.run(), e2.run())

    s1 = shared_stats.get("p1", dt.date())
    s2 = shared_stats.get("p2", dt.date())
    assert s1 is not None and s1.clean_success == 1
    assert s2 is not None and s2.clean_success == 2


async def test_success_log_mode_off_all_sample() -> None:
    dt = datetime(2026, 12, 11, 9, 0, tzinfo=UTC)

    def transform(_raw: bytes, _env: TaskEnvelope, _ctx: FieldContext) -> OrderRow:
        return OrderRow(id=1)

    # OFF mode
    audit_off = MemoryAuditSink()
    e_off = Engine(
        source=MemorySource([_make_env("1", b"ok", dt=dt)]),
        resolver=MemoryResolver(),
        sink=MemorySink(),
        transform=transform,
        audit_sink=audit_off,
        config=EngineConfig(
            pipeline_name="p",
            batch_size=10,
            flush_interval_ms=10,
            install_signals=False,
            success_log_mode=SuccessLogMode.OFF,
        ),
    )
    await e_off.run()
    assert audit_off.events == []

    # ALL mode
    audit_all = MemoryAuditSink()
    e_all = Engine(
        source=MemorySource([_make_env("1", b"ok", dt=dt), _make_env("2", b"ok", dt=dt)]),
        resolver=MemoryResolver(),
        sink=MemorySink(),
        transform=transform,
        audit_sink=audit_all,
        config=EngineConfig(
            pipeline_name="p",
            batch_size=10,
            flush_interval_ms=10,
            install_signals=False,
            success_log_mode=SuccessLogMode.ALL,
        ),
    )
    await e_all.run()
    assert len(audit_all.events) == 2
    assert all(
        ev.issue_code == "PIPELINE_SUCCESS" and ev.severity == AuditSeverity.INFO
        for ev in audit_all.events
    )

    # SAMPLE mode
    audit_sample = MemoryAuditSink()
    e_sample = Engine(
        source=MemorySource([_make_env(str(i), b"ok", dt=dt) for i in range(20)]),
        resolver=MemoryResolver(),
        sink=MemorySink(),
        transform=transform,
        audit_sink=audit_sample,
        success_rng=random.Random(7),
        config=EngineConfig(
            pipeline_name="p",
            batch_size=10,
            flush_interval_ms=10,
            install_signals=False,
            success_log_mode=SuccessLogMode.SAMPLE,
            success_sample_rate=0.5,
        ),
    )
    await e_sample.run()
    assert 0 < len(audit_sample.events) < 20
