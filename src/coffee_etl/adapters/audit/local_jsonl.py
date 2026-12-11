"""Tier-2 AuditSink: daily-rotated local JSONL audit sink and query helpers."""

from __future__ import annotations

import asyncio
from collections import defaultdict
from datetime import date
from pathlib import Path
from typing import Any

import orjson

from coffee_etl.core.contracts import AuditEvent, AuditSeverity
from coffee_etl.observability.redaction import RedactionConfig, redact_audit_event


def _append_grouped_lines(
    directory: Path,
    grouped: dict[str, list[bytes]],
) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    for date_str, lines in grouped.items():
        file_path = directory / f"audit-{date_str}.jsonl"
        with file_path.open("ab") as fh:
            fh.writelines(lines)


class LocalJsonlAuditSink:
    """Persist redacted AuditEvents to daily-rotated JSONL files."""

    def __init__(
        self,
        directory: Path | str,
        *,
        buffer_size: int = 100,
        redaction_config: RedactionConfig | None = None,
    ) -> None:
        if buffer_size < 1:
            raise ValueError("buffer_size must be >= 1")
        self._directory = Path(directory)
        self._buffer_size = buffer_size
        self._redaction_config = redaction_config
        self._buffer: list[AuditEvent] = []
        self._lock = asyncio.Lock()

    @property
    def directory(self) -> Path:
        return self._directory

    def emit_sync(self, event: AuditEvent) -> None:
        """Synchronously redact and append an AuditEvent to the daily JSONL file."""
        sanitized = redact_audit_event(event, config=self._redaction_config)
        date_str = sanitized.event_date.isoformat()
        line = orjson.dumps(sanitized.model_dump(mode="json")) + b"\n"
        _append_grouped_lines(self._directory, {date_str: [line]})

    async def emit(self, event: AuditEvent) -> None:
        """Redact and buffer an AuditEvent, flushing when buffer_size is reached."""
        sanitized = redact_audit_event(event, config=self._redaction_config)
        should_flush = False
        async with self._lock:
            self._buffer.append(sanitized)
            if len(self._buffer) >= self._buffer_size:
                should_flush = True
        if should_flush:
            await self.flush()

    async def flush(self) -> None:
        """Flush buffered events to daily JSONL files without blocking the event loop."""
        async with self._lock:
            if not self._buffer:
                return
            batch = self._buffer
            self._buffer = []

            grouped: dict[str, list[bytes]] = defaultdict(list)
            for ev in batch:
                date_str = ev.event_date.isoformat()
                line = orjson.dumps(ev.model_dump(mode="json")) + b"\n"
                grouped[date_str].append(line)

            await asyncio.to_thread(_append_grouped_lines, self._directory, dict(grouped))

    async def close(self) -> None:
        """Flush remaining buffered events."""
        await self.flush()


def _resolve_jsonl_files(path: Path | str, event_date: date | None = None) -> list[Path]:
    target = Path(path)
    if not target.exists():
        return []
    if target.is_file():
        return [target]
    if event_date is not None:
        candidate = target / f"audit-{event_date.isoformat()}.jsonl"
        return [candidate] if candidate.is_file() else []
    return sorted(target.glob("audit-*.jsonl"))


def query_jsonl(
    path: Path | str,
    *,
    event_date: date | None = None,
    pipeline: str | None = None,
    severity: AuditSeverity | str | None = None,
    issue_code: str | None = None,
    trace_id: str | None = None,
    limit: int = 100,
) -> list[AuditEvent]:
    """Query AuditEvents from a JSONL file or directory of daily JSONL files."""
    if limit <= 0:
        return []
    sev_value = severity.value if isinstance(severity, AuditSeverity) else severity
    results: list[AuditEvent] = []

    for file_path in _resolve_jsonl_files(path, event_date=event_date):
        with file_path.open("rb") as fh:
            for raw_line in fh:
                stripped = raw_line.strip()
                if not stripped:
                    continue
                ev = AuditEvent.model_validate(orjson.loads(stripped))
                if event_date is not None and ev.event_date != event_date:
                    continue
                if pipeline is not None and ev.pipeline != pipeline:
                    continue
                if sev_value is not None and ev.severity.value != sev_value:
                    continue
                if issue_code is not None and ev.issue_code != issue_code:
                    continue
                if trace_id is not None and ev.trace_id != trace_id:
                    continue
                results.append(ev)
                if len(results) >= limit:
                    return results
    return results


def stats_jsonl(
    path: Path | str,
    *,
    event_date: date | None = None,
    pipeline: str | None = None,
) -> list[dict[str, Any]]:
    """Aggregate AuditEvent counts by (event_date, pipeline, severity) from JSONL files."""
    counts: dict[tuple[str, str, str], int] = defaultdict(int)
    for file_path in _resolve_jsonl_files(path, event_date=event_date):
        with file_path.open("rb") as fh:
            for raw_line in fh:
                stripped = raw_line.strip()
                if not stripped:
                    continue
                ev = AuditEvent.model_validate(orjson.loads(stripped))
                if event_date is not None and ev.event_date != event_date:
                    continue
                if pipeline is not None and ev.pipeline != pipeline:
                    continue
                counts[(ev.event_date.isoformat(), ev.pipeline, ev.severity.value)] += 1

    return [
        {
            "event_date": d_str,
            "pipeline": p_name,
            "severity": sev,
            "count": count,
        }
        for (d_str, p_name, sev), count in sorted(counts.items())
    ]
