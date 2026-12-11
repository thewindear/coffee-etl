"""Tests for StructlogAuditSink and LocalJsonlAuditSink."""

from __future__ import annotations

import io
import json
from datetime import date
from pathlib import Path

from coffee_etl.adapters.audit.local_jsonl import (
    LocalJsonlAuditSink,
    query_jsonl,
    stats_jsonl,
)
from coffee_etl.adapters.audit.structlog_sink import StructlogAuditSink
from coffee_etl.core.contracts import AuditEvent, AuditScope, AuditSeverity, Stage
from coffee_etl.observability.logging import configure_logging


async def test_structlog_audit_sink_redacts_and_routes() -> None:
    buf = io.StringIO()
    configure_logging(level="DEBUG", json_format=True, stream=buf)

    sink = StructlogAuditSink()
    ev = AuditEvent(
        trace_id="tr-1",
        raw_ref="mem://1",
        pipeline="orders",
        stage=Stage.CLEAN,
        scope=AuditScope.FIELD,
        severity=AuditSeverity.WARNING,
        issue_code="PHONE_FMT",
        message="Invalid phone 13812345678",
        field_name="phone",
        raw_snippet="alice@example.com",
    )
    await sink.emit(ev)
    await sink.flush()
    await sink.close()

    record = json.loads(buf.getvalue().strip())
    assert record["log_type"] == "audit"
    assert record["level"] == "warning"
    assert record["pipeline"] == "orders"
    assert record["issue_code"] == "PHONE_FMT"
    assert "138****5678" in record["event"]
    assert "13812345678" not in record["event"]
    assert record["raw_snippet"] == "a***@example.com"


async def test_local_jsonl_audit_sink_daily_rotation_and_query(tmp_path: Path) -> None:
    sink = LocalJsonlAuditSink(tmp_path, buffer_size=2)
    d1 = date(2026, 12, 10)
    d2 = date(2026, 12, 11)

    ev1 = AuditEvent(
        event_date=d1,
        trace_id="t1",
        raw_ref="r1",
        pipeline="orders",
        stage=Stage.CLEAN,
        scope=AuditScope.FIELD,
        severity=AuditSeverity.WARNING,
        issue_code="NULL_FALLBACK",
        message="fallback",
        field_name="price",
        raw_snippet="13900001111",
    )
    ev2 = AuditEvent(
        event_date=d2,
        trace_id="t2",
        raw_ref="r2",
        pipeline="users",
        stage=Stage.LOAD,
        scope=AuditScope.RECORD,
        severity=AuditSeverity.ERROR,
        issue_code="DB_ERR",
        message="write error",
    )
    ev3 = AuditEvent(
        event_date=d2,
        trace_id="t3",
        raw_ref="r3",
        pipeline="orders",
        stage=Stage.CLEAN,
        scope=AuditScope.RECORD,
        severity=AuditSeverity.INFO,
        issue_code="PIPELINE_SUCCESS",
        message="ok",
    )

    await sink.emit(ev1)
    await sink.emit(ev2)  # auto-flushes at buffer_size=2
    assert (tmp_path / "audit-2026-12-10.jsonl").is_file()
    assert (tmp_path / "audit-2026-12-11.jsonl").is_file()

    await sink.emit(ev3)
    await sink.close()

    all_d2 = query_jsonl(tmp_path, event_date=d2)
    assert len(all_d2) == 2

    only_orders_d1 = query_jsonl(tmp_path, event_date=d1, pipeline="orders")
    assert len(only_orders_d1) == 1
    assert only_orders_d1[0].raw_snippet == "139****1111"

    by_trace = query_jsonl(tmp_path, trace_id="t2")
    assert len(by_trace) == 1
    assert by_trace[0].issue_code == "DB_ERR"

    agg = stats_jsonl(tmp_path)
    assert agg == [
        {"event_date": "2026-12-10", "pipeline": "orders", "severity": "warning", "count": 1},
        {"event_date": "2026-12-11", "pipeline": "orders", "severity": "info", "count": 1},
        {"event_date": "2026-12-11", "pipeline": "users", "severity": "error", "count": 1},
    ]
