"""Unit tests for in-memory protocol test doubles."""

from __future__ import annotations

import pytest
from pydantic import BaseModel

from coffee_etl.core.contracts import (
    AuditEvent,
    AuditScope,
    AuditSeverity,
    PayloadRef,
    Stage,
    TaskEnvelope,
)
from coffee_etl.core.exceptions import PermanentError, TransientError
from coffee_etl.core.protocols import AuditSink, ErrorSink, PayloadResolver, Sink, TaskSource
from coffee_etl.testing.memory import (
    MemoryAuditSink,
    MemoryErrorSink,
    MemoryResolver,
    MemorySink,
    MemorySource,
)


class _Row(BaseModel):
    id: int


async def test_memory_doubles_satisfy_core_protocols() -> None:
    env = TaskEnvelope(payload_ref=PayloadRef(scheme="inline", uri="mem://1", inline_bytes=b"hi"))
    source = MemorySource([env])
    resolver = MemoryResolver({"mem://2": b"hello"})
    sink = MemorySink()
    audit_sink = MemoryAuditSink()
    error_sink = MemoryErrorSink()

    assert isinstance(source, TaskSource)
    assert isinstance(resolver, PayloadResolver)
    assert isinstance(sink, Sink)
    assert isinstance(audit_sink, AuditSink)
    assert isinstance(error_sink, ErrorSink)

    fetched = [item async for item in source.fetch()]
    assert fetched == [env]
    await source.ack(env)
    await source.nack(env, requeue=False)
    assert source.acked_ids == [env.envelope_id]
    assert source.nacked == [(env, False)]

    assert await resolver.resolve(env.payload_ref) == b"hi"
    assert await resolver.resolve(PayloadRef(scheme="mem", uri="mem://2")) == b"hello"

    await sink.write_batch("items", [_Row(id=1)])
    await sink.flush()
    assert len(sink.rows_by_table["items"]) == 1

    event = AuditEvent(
        trace_id="t1",
        raw_ref="mem://1",
        pipeline="p1",
        stage=Stage.CLEAN,
        scope=AuditScope.FIELD,
        severity=AuditSeverity.INFO,
        issue_code="DEFAULT_USED",
        message="used default",
        field_name="title",
    )
    await audit_sink.emit(event)
    assert audit_sink.events == [event]

    err = PermanentError("bad")
    await error_sink.write(env, Stage.MAP, err)
    assert len(error_sink.errors) == 1
    assert error_sink.errors[0].stage == Stage.MAP


async def test_memory_resolver_fault_injection() -> None:
    ref = PayloadRef(scheme="oss", uri="oss://b/k")
    resolver = MemoryResolver(
        payloads={"oss://b/k": b"ok"},
        faults={"oss://b/k": [TransientError("net glitch")]},
    )

    with pytest.raises(TransientError):
        await resolver.resolve(ref)

    assert await resolver.resolve(ref) == b"ok"
