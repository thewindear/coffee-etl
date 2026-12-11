"""Tier-3 AuditSink: SQLAlchemy Async Core sink with sampling, rate-limiting, batching, and TTL."""

from __future__ import annotations

import asyncio
import random
import time
from datetime import UTC, date, datetime, timedelta
from typing import Any

import orjson
from sqlalchemy import (
    Column,
    Date,
    DateTime,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    delete,
)
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from coffee_etl.core.contracts import AuditEvent
from coffee_etl.observability.redaction import RedactionConfig, redact_audit_event


def _build_audit_table(metadata: MetaData, table_name: str) -> Table:
    return Table(
        table_name,
        metadata,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("event_date", Date, nullable=False),
        Column("timestamp", DateTime(timezone=True), nullable=False),
        Column("trace_id", String(128), nullable=False),
        Column("raw_ref", String(512), nullable=False),
        Column("pipeline", String(128), nullable=False),
        Column("stage", String(32), nullable=False),
        Column("scope", String(32), nullable=False),
        Column("severity", String(32), nullable=False),
        Column("issue_code", String(128), nullable=False),
        Column("message", Text, nullable=False),
        Column("target_table", String(128), nullable=True),
        Column("biz_key", String(256), nullable=True),
        Column("field_name", String(128), nullable=True),
        Column("raw_snippet", String(256), nullable=True),
        Column("resolved_value_json", Text, nullable=True),
        Index(f"idx_{table_name}_date_pipeline", "event_date", "pipeline"),
        Index(f"idx_{table_name}_trace_id", "trace_id"),
    )


class DbGuardedAuditSink:
    """SQLAlchemy Async Core AuditSink protected by sampling, token-bucket rate limit, and TTL."""

    def __init__(
        self,
        *,
        engine: AsyncEngine | None = None,
        url: str | None = None,
        table_name: str = "coffee_etl_audit_events",
        sample_rate: float = 1.0,
        max_events_per_sec: float = 100.0,
        burst_size: int | None = None,
        batch_size: int = 100,
        auto_create_table: bool = True,
        redaction_config: RedactionConfig | None = None,
        rng: random.Random | None = None,
    ) -> None:
        if engine is None and url is None:
            raise ValueError("Either engine or url must be provided")
        if not 0.0 <= sample_rate <= 1.0:
            raise ValueError("sample_rate must be between 0.0 and 1.0")
        if max_events_per_sec <= 0:
            raise ValueError("max_events_per_sec must be > 0")
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")

        self._owns_engine = engine is None
        self._engine: AsyncEngine = (
            engine if engine is not None else create_async_engine(url or "")
        )
        self._metadata = MetaData()
        self._table = _build_audit_table(self._metadata, table_name)

        self._sample_rate = sample_rate
        self._rate = max_events_per_sec
        self._capacity = float(burst_size if burst_size is not None else max(1, int(self._rate)))
        self._tokens = self._capacity
        self._last_refill = time.monotonic()

        self._batch_size = batch_size
        self._auto_create_table = auto_create_table
        self._table_ensured = False
        self._redaction_config = redaction_config
        self._rng = rng or random.Random()

        self._buffer: list[AuditEvent] = []
        self._lock = asyncio.Lock()
        self._dropped_count = 0
        self._written_count = 0

    @property
    def table(self) -> Table:
        return self._table

    @property
    def dropped_count(self) -> int:
        return self._dropped_count

    @property
    def written_count(self) -> int:
        return self._written_count

    def _consume_token(self) -> bool:
        now = time.monotonic()
        elapsed = max(0.0, now - self._last_refill)
        self._last_refill = now
        self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
        if self._tokens >= 1.0:
            self._tokens -= 1.0
            return True
        return False

    async def ensure_table(self) -> None:
        """Create the audit table if it does not already exist."""
        if self._table_ensured:
            return
        async with self._engine.begin() as conn:
            await conn.run_sync(self._metadata.create_all)
        self._table_ensured = True

    async def emit(self, event: AuditEvent) -> None:
        """Apply sampling and token-bucket rate limit, then buffer redacted events."""
        if self._sample_rate < 1.0 and self._rng.random() > self._sample_rate:
            self._dropped_count += 1
            return

        should_flush = False
        async with self._lock:
            if not self._consume_token():
                self._dropped_count += 1
                return
            sanitized = redact_audit_event(event, config=self._redaction_config)
            self._buffer.append(sanitized)
            if len(self._buffer) >= self._batch_size:
                should_flush = True

        if should_flush:
            await self.flush()

    async def flush(self) -> None:
        """Write buffered audit events to the database in a single batch transaction."""
        async with self._lock:
            if not self._buffer:
                return
            batch = self._buffer
            self._buffer = []

            if self._auto_create_table and not self._table_ensured:
                await self.ensure_table()

            rows: list[dict[str, Any]] = [
                {
                    "event_date": ev.event_date,
                    "timestamp": ev.timestamp,
                    "trace_id": ev.trace_id,
                    "raw_ref": ev.raw_ref,
                    "pipeline": ev.pipeline,
                    "stage": ev.stage.value,
                    "scope": ev.scope.value,
                    "severity": ev.severity.value,
                    "issue_code": ev.issue_code,
                    "message": ev.message,
                    "target_table": ev.target_table,
                    "biz_key": ev.biz_key,
                    "field_name": ev.field_name,
                    "raw_snippet": ev.raw_snippet,
                    "resolved_value_json": (
                        orjson.dumps(ev.resolved_value, default=str).decode("utf-8")
                        if ev.resolved_value is not None
                        else None
                    ),
                }
                for ev in batch
            ]

            async with self._engine.begin() as conn:
                await conn.execute(self._table.insert(), rows)
            self._written_count += len(rows)

    async def purge_expired(
        self,
        retention_days: int = 30,
        *,
        today: date | None = None,
    ) -> int:
        """Delete audit records older than retention_days and return deleted row count."""
        if retention_days < 0:
            raise ValueError("retention_days must be >= 0")
        if self._auto_create_table and not self._table_ensured:
            await self.ensure_table()

        ref_date = today if today is not None else datetime.now(UTC).date()
        cutoff = ref_date - timedelta(days=retention_days)
        stmt = delete(self._table).where(self._table.c.event_date < cutoff)
        async with self._engine.begin() as conn:
            result = await conn.execute(stmt)
            return int(result.rowcount or 0)

    async def close(self) -> None:
        """Flush buffered events and dispose internally owned engine."""
        await self.flush()
        if self._owns_engine:
            await self._engine.dispose()
