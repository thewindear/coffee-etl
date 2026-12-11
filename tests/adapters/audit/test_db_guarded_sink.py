"""Tests for DbGuardedAuditSink using aiosqlite."""

from __future__ import annotations

import random
from datetime import date
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine

from coffee_etl.adapters.audit import DbGuardedAuditSink
from coffee_etl.core.contracts import AuditEvent, AuditScope, AuditSeverity, Stage


def _make_event(
    idx: int,
    *,
    event_date: date = date(2026, 12, 11),
    snippet: str | None = None,
) -> AuditEvent:
    return AuditEvent(
        event_date=event_date,
        trace_id=f"t-{idx}",
        raw_ref=f"mem://{idx}",
        pipeline="orders",
        stage=Stage.CLEAN,
        scope=AuditScope.FIELD,
        severity=AuditSeverity.WARNING,
        issue_code="WARN_CODE",
        message=f"msg {idx}",
        field_name="phone",
        raw_snippet=snippet,
    )


async def test_db_guarded_rate_limit_batching_and_ttl(tmp_path: Path) -> None:
    db_url = f"sqlite+aiosqlite:///{tmp_path / 'guarded.db'}"
    engine = create_async_engine(db_url)
    sink = DbGuardedAuditSink(
        engine=engine,
        max_events_per_sec=10.0,
        burst_size=3,
        batch_size=2,
    )

    try:
        # Burst of 5 events: 3 accepted, 2 rate-limited/dropped
        for i in range(5):
            await sink.emit(_make_event(i, snippet="13812345678"))

        await sink.flush()
        assert sink.written_count == 3
        assert sink.dropped_count == 2

        # Verify PII was redacted in DB
        async with engine.connect() as conn:
            rows = (await conn.execute(select(sink.table))).fetchall()
            assert len(rows) == 3
            assert all(r.raw_snippet == "138****5678" for r in rows)

        # Insert historical events directly and test purge_expired
        old_sink = DbGuardedAuditSink(
            engine=engine,
            max_events_per_sec=100.0,
            burst_size=10,
            batch_size=10,
        )
        await old_sink.emit(_make_event(100, event_date=date(2026, 11, 1)))
        await old_sink.emit(_make_event(101, event_date=date(2026, 12, 10)))
        await old_sink.flush()

        deleted = await sink.purge_expired(retention_days=10, today=date(2026, 12, 11))
        assert deleted == 1

        async with engine.connect() as conn:
            remaining = (await conn.execute(select(sink.table))).fetchall()
            assert len(remaining) == 4
    finally:
        await sink.close()
        await engine.dispose()


async def test_db_guarded_sampling(tmp_path: Path) -> None:
    db_url = f"sqlite+aiosqlite:///{tmp_path / 'sampled.db'}"
    sink = DbGuardedAuditSink(
        url=db_url,
        sample_rate=0.5,
        max_events_per_sec=1000.0,
        burst_size=100,
        batch_size=50,
        rng=random.Random(42),
    )
    try:
        for i in range(20):
            await sink.emit(_make_event(i))
        await sink.flush()
        assert sink.written_count + sink.dropped_count == 20
        assert 0 < sink.written_count < 20
        assert sink.dropped_count > 0
    finally:
        await sink.close()
