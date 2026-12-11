"""Tests for LocalSqliteAuditSink."""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import date
from pathlib import Path

from coffee_etl.adapters.audit.local_sqlite import (
    LocalSqliteAuditSink,
    query_sqlite,
    stats_sqlite,
)
from coffee_etl.core.contracts import AuditEvent, AuditScope, AuditSeverity, Stage


async def test_local_sqlite_concurrent_writes_and_queries(tmp_path: Path) -> None:
    db_file = tmp_path / "audit.db"
    sink = LocalSqliteAuditSink(db_file, batch_size=5)

    d1 = date(2026, 12, 10)
    d2 = date(2026, 12, 11)

    async def _emit_one(idx: int) -> None:
        ev = AuditEvent(
            event_date=d1 if idx % 2 == 0 else d2,
            trace_id=f"tr-{idx}",
            raw_ref=f"mem://{idx}",
            pipeline="orders" if idx < 6 else "users",
            stage=Stage.CLEAN,
            scope=AuditScope.FIELD,
            severity=AuditSeverity.WARNING if idx % 3 == 0 else AuditSeverity.ERROR,
            issue_code="CODE_A" if idx % 2 == 0 else "CODE_B",
            message=f"msg for phone 1380000{idx:04d}",
            field_name="phone",
            raw_snippet=f"1380000{idx:04d}",
            resolved_value={"idx": idx},
        )
        await sink.emit(ev)

    await asyncio.gather(*[_emit_one(i) for i in range(10)])
    await sink.flush()

    # Check WAL mode is enabled
    conn = sqlite3.connect(str(db_file))
    mode = conn.execute("PRAGMA journal_mode;").fetchone()[0]
    conn.close()
    assert str(mode).lower() == "wal"

    all_events = await sink.query(limit=50)
    assert len(all_events) == 10
    assert all(ev.raw_snippet is not None and "****" in ev.raw_snippet for ev in all_events)

    by_trace = await sink.query(trace_id="tr-4")
    assert len(by_trace) == 1
    assert by_trace[0].resolved_value == {"idx": 4}

    by_multi = await sink.query(
        event_date=d1,
        pipeline="orders",
        severity=AuditSeverity.WARNING,
        issue_code="CODE_A",
    )
    assert len(by_multi) == 1
    assert by_multi[0].trace_id == "tr-0"

    agg = await sink.stats(pipeline="orders")
    total_orders = sum(item["count"] for item in agg)
    assert total_orders == 6

    await sink.close()

    # Sync helpers for CLI
    assert len(query_sqlite(db_file, pipeline="users")) == 4
    assert sum(item["count"] for item in stats_sqlite(db_file)) == 10
