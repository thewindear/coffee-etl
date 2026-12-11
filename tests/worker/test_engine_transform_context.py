"""Tests for Engine integration with 3-argument FieldContext transform."""

from __future__ import annotations

from decimal import Decimal

from coffee_etl import (
    AuditScope,
    AuditSeverity,
    FieldContext,
    PayloadRef,
    TableModel,
    TaskEnvelope,
)
from coffee_etl.testing import (
    MemoryAuditSink,
    MemoryErrorSink,
    MemoryResolver,
    MemorySink,
    MemorySource,
)
from coffee_etl.worker import Engine, EngineConfig


class Item(TableModel):
    __table_name__ = "items"
    biz_id: str
    title: str
    price: Decimal


async def test_engine_injects_field_context_and_flushes_field_audit_events() -> None:
    env_ok = TaskEnvelope(
        envelope_id="e1",
        trace_id="tr-1",
        payload_ref=PayloadRef(scheme="inline", uri="mem://1", inline_bytes=b"ok"),
    )
    env_bad = TaskEnvelope(
        envelope_id="e2",
        trace_id="tr-2",
        payload_ref=PayloadRef(scheme="inline", uri="mem://2", inline_bytes=b"bad"),
    )
    source = MemorySource([env_ok, env_bad])
    resolver = MemoryResolver()
    sink = MemorySink()
    audit_sink = MemoryAuditSink()
    error_sink = MemoryErrorSink()

    def transform(raw: bytes, _: TaskEnvelope, ctx: FieldContext) -> Item:
        if raw == b"bad":
            ctx.req_str("biz_id", None)
        item_ctx = ctx.with_record(target_table="items", biz_key="sku-1")
        title = item_ctx.opt_str("title", None, default="Untitled") or "Untitled"
        price = item_ctx.opt_decimal("price", "¥2000", max_val=Decimal("1000")) or Decimal("0")
        return Item(biz_id="sku-1", title=title, price=price)

    engine = Engine(
        source=source,
        resolver=resolver,
        sink=sink,
        audit_sink=audit_sink,
        error_sink=error_sink,
        transform=transform,
        config=EngineConfig(pipeline_name="ctx_test", flush_interval_ms=20, install_signals=False),
    )
    await engine.run()

    assert len(sink.rows_by_table["items"]) == 1
    assert len(error_sink.errors) == 1
    assert set(source.acked_ids) == {"e1", "e2"}

    field_events = [ev for ev in audit_sink.events if ev.scope == AuditScope.FIELD]
    record_events = [ev for ev in audit_sink.events if ev.scope == AuditScope.RECORD]
    assert len(record_events) == 1
    assert len(field_events) == 3  # DEFAULT_USED + VALUE_CLAMPED (e1), MISSING_REQUIRED_FIELD (e2)
    assert any(
        ev.severity == AuditSeverity.WARNING and ev.issue_code == "VALUE_CLAMPED"
        for ev in field_events
    )
    assert any(
        ev.severity == AuditSeverity.ERROR and ev.issue_code == "MISSING_REQUIRED_FIELD"
        for ev in field_events
    )
