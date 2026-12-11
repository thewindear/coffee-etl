"""Tier-2 AuditSink: WAL-mode SQLite local audit sink with indexed multi-dimensional queries."""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import date, datetime
from pathlib import Path
from typing import Any

import orjson

from coffee_etl.core.contracts import AuditEvent, AuditScope, AuditSeverity, Stage
from coffee_etl.observability.redaction import RedactionConfig, redact_audit_event

_DDL = """
CREATE TABLE IF NOT EXISTS audit_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_date TEXT NOT NULL,
    timestamp TEXT NOT NULL,
    trace_id TEXT NOT NULL,
    raw_ref TEXT NOT NULL,
    pipeline TEXT NOT NULL,
    stage TEXT NOT NULL,
    scope TEXT NOT NULL,
    severity TEXT NOT NULL,
    issue_code TEXT NOT NULL,
    message TEXT NOT NULL,
    target_table TEXT,
    biz_key TEXT,
    field_name TEXT,
    raw_snippet TEXT,
    resolved_value_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_audit_date_pipeline ON audit_events (event_date, pipeline);
CREATE INDEX IF NOT EXISTS idx_audit_severity ON audit_events (severity);
CREATE INDEX IF NOT EXISTS idx_audit_issue_code ON audit_events (issue_code);
CREATE INDEX IF NOT EXISTS idx_audit_trace_id ON audit_events (trace_id);
"""

_INSERT_SQL = """
INSERT INTO audit_events (
    event_date, timestamp, trace_id, raw_ref, pipeline, stage, scope,
    severity, issue_code, message, target_table, biz_key, field_name,
    raw_snippet, resolved_value_json
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


def _serialize_resolved(value: Any) -> str | None:
    if value is None:
        return None
    return orjson.dumps(value, default=str).decode("utf-8")


def _row_to_event(row: tuple[Any, ...]) -> AuditEvent:
    resolved_json = row[14]
    resolved_value = orjson.loads(resolved_json) if resolved_json is not None else None
    return AuditEvent(
        event_date=date.fromisoformat(row[0]),
        timestamp=datetime.fromisoformat(row[1]),
        trace_id=row[2],
        raw_ref=row[3],
        pipeline=row[4],
        stage=Stage(row[5]),
        scope=AuditScope(row[6]),
        severity=AuditSeverity(row[7]),
        issue_code=row[8],
        message=row[9],
        target_table=row[10],
        biz_key=row[11],
        field_name=row[12],
        raw_snippet=row[13],
        resolved_value=resolved_value,
    )


def _init_connection(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.executescript(_DDL)
    conn.commit()
    return conn


def _insert_batch_sync(conn: sqlite3.Connection, rows: list[tuple[Any, ...]]) -> None:
    with conn:
        conn.executemany(_INSERT_SQL, rows)


def _query_conn_sync(
    conn: sqlite3.Connection,
    *,
    event_date: date | None = None,
    pipeline: str | None = None,
    severity: AuditSeverity | str | None = None,
    issue_code: str | None = None,
    trace_id: str | None = None,
    limit: int = 100,
) -> list[AuditEvent]:
    if limit <= 0:
        return []
    clauses: list[str] = []
    params: list[Any] = []
    if event_date is not None:
        clauses.append("event_date = ?")
        params.append(event_date.isoformat())
    if pipeline is not None:
        clauses.append("pipeline = ?")
        params.append(pipeline)
    if severity is not None:
        sev = severity.value if isinstance(severity, AuditSeverity) else severity
        clauses.append("severity = ?")
        params.append(sev)
    if issue_code is not None:
        clauses.append("issue_code = ?")
        params.append(issue_code)
    if trace_id is not None:
        clauses.append("trace_id = ?")
        params.append(trace_id)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = (
        "SELECT event_date, timestamp, trace_id, raw_ref, pipeline, stage, scope, "
        "severity, issue_code, message, target_table, biz_key, field_name, "
        f"raw_snippet, resolved_value_json FROM audit_events {where_sql} "
        "ORDER BY id ASC LIMIT ?"
    )
    params.append(limit)
    cursor = conn.execute(sql, params)
    return [_row_to_event(r) for r in cursor.fetchall()]


def _stats_conn_sync(
    conn: sqlite3.Connection,
    *,
    event_date: date | None = None,
    pipeline: str | None = None,
) -> list[dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if event_date is not None:
        clauses.append("event_date = ?")
        params.append(event_date.isoformat())
    if pipeline is not None:
        clauses.append("pipeline = ?")
        params.append(pipeline)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = (
        "SELECT event_date, pipeline, severity, COUNT(*) AS cnt "
        f"FROM audit_events {where_sql} "
        "GROUP BY event_date, pipeline, severity "
        "ORDER BY event_date ASC, pipeline ASC, severity ASC"
    )
    cursor = conn.execute(sql, params)
    return [
        {
            "event_date": row[0],
            "pipeline": row[1],
            "severity": row[2],
            "count": row[3],
        }
        for row in cursor.fetchall()
    ]


def query_sqlite(
    db_path: Path | str,
    *,
    event_date: date | None = None,
    pipeline: str | None = None,
    severity: AuditSeverity | str | None = None,
    issue_code: str | None = None,
    trace_id: str | None = None,
    limit: int = 100,
) -> list[AuditEvent]:
    """Synchronously query AuditEvents from a LocalSqliteAuditSink database file."""
    path = Path(db_path)
    if not path.is_file():
        return []
    conn = sqlite3.connect(str(path))
    try:
        return _query_conn_sync(
            conn,
            event_date=event_date,
            pipeline=pipeline,
            severity=severity,
            issue_code=issue_code,
            trace_id=trace_id,
            limit=limit,
        )
    finally:
        conn.close()


def stats_sqlite(
    db_path: Path | str,
    *,
    event_date: date | None = None,
    pipeline: str | None = None,
) -> list[dict[str, Any]]:
    """Synchronously aggregate AuditEvent counts from a LocalSqliteAuditSink database."""
    path = Path(db_path)
    if not path.is_file():
        return []
    conn = sqlite3.connect(str(path))
    try:
        return _stats_conn_sync(conn, event_date=event_date, pipeline=pipeline)
    finally:
        conn.close()


class LocalSqliteAuditSink:
    """Non-blocking local SQLite AuditSink using WAL mode and asyncio.to_thread."""

    def __init__(
        self,
        db_path: Path | str,
        *,
        batch_size: int = 100,
        redaction_config: RedactionConfig | None = None,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        self._db_path = Path(db_path)
        self._batch_size = batch_size
        self._redaction_config = redaction_config
        self._buffer: list[AuditEvent] = []
        self._lock = asyncio.Lock()
        self._conn: sqlite3.Connection | None = None

    @property
    def db_path(self) -> Path:
        return self._db_path

    def _ensure_conn_sync(self) -> sqlite3.Connection:
        if self._conn is None:
            self._conn = _init_connection(self._db_path)
        return self._conn

    async def emit(self, event: AuditEvent) -> None:
        """Redact and buffer an AuditEvent, flushing in micro-batches."""
        sanitized = redact_audit_event(event, config=self._redaction_config)
        should_flush = False
        async with self._lock:
            self._buffer.append(sanitized)
            if len(self._buffer) >= self._batch_size:
                should_flush = True
        if should_flush:
            await self.flush()

    async def flush(self) -> None:
        """Commit buffered AuditEvents to SQLite in a worker thread."""
        async with self._lock:
            if not self._buffer:
                return
            batch = self._buffer
            self._buffer = []
            rows = [
                (
                    ev.event_date.isoformat(),
                    ev.timestamp.isoformat(),
                    ev.trace_id,
                    ev.raw_ref,
                    ev.pipeline,
                    ev.stage.value,
                    ev.scope.value,
                    ev.severity.value,
                    ev.issue_code,
                    ev.message,
                    ev.target_table,
                    ev.biz_key,
                    ev.field_name,
                    ev.raw_snippet,
                    _serialize_resolved(ev.resolved_value),
                )
                for ev in batch
            ]

            def _do_flush() -> None:
                conn = self._ensure_conn_sync()
                _insert_batch_sync(conn, rows)

            await asyncio.to_thread(_do_flush)

    async def query(
        self,
        *,
        event_date: date | None = None,
        pipeline: str | None = None,
        severity: AuditSeverity | str | None = None,
        issue_code: str | None = None,
        trace_id: str | None = None,
        limit: int = 100,
    ) -> list[AuditEvent]:
        """Flush pending events and query matching AuditEvents."""
        await self.flush()
        async with self._lock:
            def _do_query() -> list[AuditEvent]:
                conn = self._ensure_conn_sync()
                return _query_conn_sync(
                    conn,
                    event_date=event_date,
                    pipeline=pipeline,
                    severity=severity,
                    issue_code=issue_code,
                    trace_id=trace_id,
                    limit=limit,
                )

            return await asyncio.to_thread(_do_query)

    async def stats(
        self,
        *,
        event_date: date | None = None,
        pipeline: str | None = None,
    ) -> list[dict[str, Any]]:
        """Flush pending events and return aggregated counts by date/pipeline/severity."""
        await self.flush()
        async with self._lock:
            def _do_stats() -> list[dict[str, Any]]:
                conn = self._ensure_conn_sync()
                return _stats_conn_sync(conn, event_date=event_date, pipeline=pipeline)

            return await asyncio.to_thread(_do_stats)

    async def close(self) -> None:
        """Flush remaining events and close the SQLite connection."""
        await self.flush()
        async with self._lock:
            if self._conn is not None:
                conn = self._conn
                self._conn = None
                await asyncio.to_thread(conn.close)
