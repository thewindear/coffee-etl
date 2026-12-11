"""End-to-end integration test using zero-middleware memory test doubles."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator

from pydantic import BaseModel

from coffee_etl import (
    AuditScope,
    AuditSeverity,
    PayloadRef,
    PermanentError,
    RetryPolicy,
    Stage,
    TableModel,
    TaskEnvelope,
    TransientError,
)
from coffee_etl.testing import (
    MemoryAuditSink,
    MemoryErrorSink,
    MemoryResolver,
    MemorySink,
    MemorySource,
)
from coffee_etl.worker import Engine, EngineConfig, ShutdownState


class Item(TableModel):
    __table_name__ = "items"
    id: str
    title: str


class ItemTag(TableModel):
    __table_name__ = "item_tags"
    item_id: str
    tag: str


async def test_e2e_mixed_pipeline_with_backpressure_fanout_retries_and_errors() -> None:
    envelopes = [
        TaskEnvelope(
            envelope_id="ok-1",
            trace_id="tr-1",
            payload_ref=PayloadRef(scheme="oss", uri="oss://bucket/1.json", size_bytes=120),
        ),
        TaskEnvelope(
            envelope_id="ok-2",
            trace_id="tr-2",
            payload_ref=PayloadRef(scheme="oss", uri="oss://bucket/2.json", size_bytes=120),
        ),
        TaskEnvelope(
            envelope_id="captcha-3",
            trace_id="tr-3",
            payload_ref=PayloadRef(scheme="oss", uri="oss://bucket/3.json", size_bytes=80),
        ),
        TaskEnvelope(
            envelope_id="retry-4",
            trace_id="tr-4",
            payload_ref=PayloadRef(scheme="oss", uri="oss://bucket/4.json", size_bytes=120),
        ),
        TaskEnvelope(
            envelope_id="poison-5",
            trace_id="tr-5",
            payload_ref=PayloadRef(scheme="oss", uri="oss://bucket/5.json", size_bytes=80),
        ),
    ]

    payloads = {
        "oss://bucket/1.json": json.dumps(
            {"id": "1", "title": "Coffee", "tags": ["arabica", "roast"]}
        ).encode(),
        "oss://bucket/2.json": json.dumps(
            {"id": "2", "title": "Espresso", "tags": ["dark"]}
        ).encode(),
        "oss://bucket/3.json": b"CAPTCHA_CHALLENGE",
        "oss://bucket/4.json": json.dumps(
            {"id": "4", "title": "Latte", "tags": ["milk", "hot"]}
        ).encode(),
        "oss://bucket/5.json": b"{invalid-json",
    }

    source = MemorySource(envelopes)
    resolver = MemoryResolver(
        payloads=payloads,
        faults={"oss://bucket/4.json": [TransientError("OSS 503", stage=Stage.FETCH)]},
    )
    sink = MemorySink()
    audit_sink = MemoryAuditSink()
    error_sink = MemoryErrorSink()

    def pre_validate(raw: bytes, _: TaskEnvelope) -> bool:
        return b"CAPTCHA_CHALLENGE" not in raw

    async def transform(raw: bytes, _: TaskEnvelope) -> AsyncIterator[BaseModel]:
        await asyncio.sleep(0.005)
        try:
            data = json.loads(raw.decode())
        except Exception as exc:
            raise PermanentError(
                "Invalid JSON payload",
                stage=Stage.MAP,
                code="JSON_DECODE",
            ) from exc

        yield Item(id=data["id"], title=data["title"])
        for tag in data.get("tags", []):
            yield ItemTag(item_id=data["id"], tag=tag)

    engine = Engine(
        source=source,
        resolver=resolver,
        sink=sink,
        audit_sink=audit_sink,
        error_sink=error_sink,
        pre_validate=pre_validate,
        transform=transform,
        config=EngineConfig(
            pipeline_name="e2e_items",
            max_memory_bytes=200,  # Forces ByteSemaphore backpressure across 5 items
            batch_size=2,
            flush_interval_ms=20,
            retry_policy=RetryPolicy(max_attempts=3, base_delay_sec=0.005),
            install_signals=False,
        ),
    )

    await engine.run()

    assert engine.shutdown_coordinator.state == ShutdownState.STOPPED
    assert len(sink.rows_by_table["items"]) == 3
    assert len(sink.rows_by_table["item_tags"]) == 5

    # poison-5 isolated to ErrorSink + AuditEvent
    assert len(error_sink.errors) == 1
    assert error_sink.errors[0].envelope.envelope_id == "poison-5"
    assert error_sink.errors[0].stage == Stage.MAP

    assert len(audit_sink.events) == 1
    assert audit_sink.events[0].scope == AuditScope.RECORD
    assert audit_sink.events[0].severity == AuditSeverity.ERROR
    assert audit_sink.events[0].issue_code == "JSON_DECODE"

    # Every envelope (3 normal + 1 filtered + 1 isolated in ErrorSink) must be acked once.
    assert set(source.acked_ids) == {"ok-1", "ok-2", "captcha-3", "retry-4", "poison-5"}
    assert len(source.acked_ids) == 5
