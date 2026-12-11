"""Daily data quality statistics aggregator and success audit log mode."""

from __future__ import annotations

import threading
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from enum import StrEnum
from types import MappingProxyType


def _today_utc() -> date:
    return datetime.now(UTC).date()


class SuccessLogMode(StrEnum):
    """Controls emission of record-level INFO audit events on successful envelopes."""

    OFF = "off"
    SAMPLE = "sample"
    ALL = "all"


@dataclass(frozen=True)
class DailyPipelineStats:
    """Immutable snapshot of a pipeline's daily data quality metrics."""

    pipeline: str
    event_date: date
    fetched: int = 0
    clean_success: int = 0
    degraded_success: int = 0
    filtered: int = 0
    failed: int = 0
    written_rows_by_table: Mapping[str, int] = field(
        default_factory=lambda: MappingProxyType({})
    )


@dataclass
class _MutableDailyEntry:
    fetched: int = 0
    clean_success: int = 0
    degraded_success: int = 0
    filtered: int = 0
    failed: int = 0
    written_rows_by_table: dict[str, int] = field(default_factory=lambda: dict[str, int]())

    def to_snapshot(self, pipeline: str, event_date: date) -> DailyPipelineStats:
        return DailyPipelineStats(
            pipeline=pipeline,
            event_date=event_date,
            fetched=self.fetched,
            clean_success=self.clean_success,
            degraded_success=self.degraded_success,
            filtered=self.filtered,
            failed=self.failed,
            written_rows_by_table=MappingProxyType(dict(self.written_rows_by_table)),
        )


class PipelineStats:
    """Thread-safe aggregator for per-(pipeline, event_date) data quality metrics."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._entries: dict[tuple[str, date], _MutableDailyEntry] = {}

    def _get_or_create(self, pipeline: str, event_date: date | None) -> _MutableDailyEntry:
        d = event_date if event_date is not None else _today_utc()
        key = (pipeline, d)
        entry = self._entries.get(key)
        if entry is None:
            entry = _MutableDailyEntry()
            self._entries[key] = entry
        return entry

    def record_fetched(
        self,
        pipeline: str,
        event_date: date | None = None,
        count: int = 1,
    ) -> None:
        """Increment fetched envelope count."""
        with self._lock:
            self._get_or_create(pipeline, event_date).fetched += count

    def record_clean_success(
        self,
        pipeline: str,
        event_date: date | None = None,
        written_rows_by_table: Mapping[str, int] | None = None,
    ) -> None:
        """Record a clean success (no field-level warnings/errors) and table row counts."""
        with self._lock:
            entry = self._get_or_create(pipeline, event_date)
            entry.clean_success += 1
            if written_rows_by_table:
                for table, count in written_rows_by_table.items():
                    entry.written_rows_by_table[table] = (
                        entry.written_rows_by_table.get(table, 0) + count
                    )

    def record_degraded_success(
        self,
        pipeline: str,
        event_date: date | None = None,
        written_rows_by_table: Mapping[str, int] | None = None,
    ) -> None:
        """Record a degraded success (field-level warnings/errors) and table row counts."""
        with self._lock:
            entry = self._get_or_create(pipeline, event_date)
            entry.degraded_success += 1
            if written_rows_by_table:
                for table, count in written_rows_by_table.items():
                    entry.written_rows_by_table[table] = (
                        entry.written_rows_by_table.get(table, 0) + count
                    )

    def record_filtered(
        self,
        pipeline: str,
        event_date: date | None = None,
        count: int = 1,
    ) -> None:
        """Increment filtered (pre-validated out or empty transform) count."""
        with self._lock:
            self._get_or_create(pipeline, event_date).filtered += count

    def record_failed(
        self,
        pipeline: str,
        event_date: date | None = None,
        count: int = 1,
    ) -> None:
        """Increment failed envelope count."""
        with self._lock:
            self._get_or_create(pipeline, event_date).failed += count

    def get(self, pipeline: str, event_date: date) -> DailyPipelineStats | None:
        """Return an immutable snapshot for a specific (pipeline, event_date), if present."""
        with self._lock:
            entry = self._entries.get((pipeline, event_date))
            if entry is None:
                return None
            return entry.to_snapshot(pipeline, event_date)

    def snapshot(self) -> tuple[DailyPipelineStats, ...]:
        """Export an immutable sorted tuple of all daily pipeline stats."""
        with self._lock:
            return tuple(
                self._entries[key].to_snapshot(key[0], key[1])
                for key in sorted(self._entries.keys())
            )

    def reset(self) -> None:
        """Clear all recorded statistics."""
        with self._lock:
            self._entries.clear()
