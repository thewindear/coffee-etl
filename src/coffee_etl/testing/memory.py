"""In-memory implementations of core protocols for zero-middleware testing."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Iterable, Sequence
from dataclasses import dataclass

from pydantic import BaseModel

from coffee_etl.core.contracts import AuditEvent, PayloadRef, Stage, TaskEnvelope
from coffee_etl.core.exceptions import PermanentError


@dataclass(frozen=True)
class ErrorRecord:
    """Recorded error entry inside MemoryErrorSink."""

    envelope: TaskEnvelope
    stage: Stage
    error: Exception


class MemorySource:
    """In-memory TaskSource yielding pre-seeded envelopes."""

    def __init__(
        self,
        envelopes: Iterable[TaskEnvelope] = (),
        *,
        fetch_delay_sec: float = 0.0,
    ) -> None:
        self._envelopes = list(envelopes)
        self._fetch_delay_sec = fetch_delay_sec
        self.acked: list[TaskEnvelope] = []
        self.nacked: list[tuple[TaskEnvelope, bool]] = []
        self.closed: bool = False

    @property
    def acked_ids(self) -> list[str]:
        return [env.envelope_id for env in self.acked]

    async def fetch(self) -> AsyncIterator[TaskEnvelope]:
        for env in self._envelopes:
            if self._fetch_delay_sec > 0:
                await asyncio.sleep(self._fetch_delay_sec)
            yield env

    async def ack(self, envelope: TaskEnvelope) -> None:
        self.acked.append(envelope)

    async def nack(self, envelope: TaskEnvelope, *, requeue: bool = True) -> None:
        self.nacked.append((envelope, requeue))

    async def close(self) -> None:
        self.closed = True


class MemoryResolver:
    """In-memory PayloadResolver supporting inline bytes, URI map, and fault injection."""

    def __init__(
        self,
        payloads: dict[str, bytes] | None = None,
        *,
        faults: dict[str, list[Exception] | Callable[[PayloadRef], bytes]] | None = None,
    ) -> None:
        self._payloads: dict[str, bytes] = dict(payloads or {})
        self._faults: dict[str, list[Exception] | Callable[[PayloadRef], bytes]] = dict(
            faults or {}
        )
        self.resolved_uris: list[str] = []
        self.closed: bool = False

    def register(self, uri: str, content: bytes) -> None:
        self._payloads[uri] = content

    async def resolve(self, ref: PayloadRef) -> bytes | AsyncIterator[bytes]:
        self.resolved_uris.append(ref.uri)
        fault = self._faults.get(ref.uri)
        if fault is not None:
            if callable(fault):
                return fault(ref)
            if fault:
                raise fault.pop(0)

        if ref.inline_bytes is not None:
            return ref.inline_bytes
        if ref.uri in self._payloads:
            return self._payloads[ref.uri]
        raise PermanentError(
            f"Payload not found for uri={ref.uri}",
            stage=Stage.FETCH,
            code="PAYLOAD_NOT_FOUND",
        )

    async def close(self) -> None:
        self.closed = True


class MemorySink:
    """In-memory Sink recording all written batches per table."""

    def __init__(
        self,
        *,
        on_write: Callable[[str, Sequence[BaseModel]], None] | None = None,
    ) -> None:
        self._on_write = on_write
        self.written_batches: list[tuple[str, list[BaseModel]]] = []
        self.rows_by_table: dict[str, list[BaseModel]] = {}
        self.flushed_count: int = 0
        self.closed: bool = False

    async def write_batch(self, table: str, rows: Sequence[BaseModel]) -> None:
        batch = list(rows)
        if self._on_write is not None:
            self._on_write(table, batch)
        self.written_batches.append((table, batch))
        self.rows_by_table.setdefault(table, []).extend(batch)

    async def flush(self) -> None:
        self.flushed_count += 1

    async def close(self) -> None:
        self.closed = True


class MemoryAuditSink:
    """In-memory AuditSink capturing emitted AuditEvents."""

    def __init__(self) -> None:
        self.events: list[AuditEvent] = []
        self.flushed_count: int = 0
        self.closed: bool = False

    def emit_sync(self, event: AuditEvent) -> None:
        """Synchronously capture an emitted AuditEvent."""
        self.events.append(event)

    async def emit(self, event: AuditEvent) -> None:
        self.emit_sync(event)

    async def flush(self) -> None:
        self.flushed_count += 1

    async def close(self) -> None:
        self.closed = True


class MemoryErrorSink:
    """In-memory ErrorSink capturing failed envelopes and supporting failure injection."""

    def __init__(self, *, fail_on_write: Exception | None = None) -> None:
        self._fail_on_write = fail_on_write
        self.errors: list[ErrorRecord] = []
        self.flushed_count: int = 0
        self.closed: bool = False

    async def write(self, envelope: TaskEnvelope, stage: Stage, error: Exception) -> None:
        if self._fail_on_write is not None:
            raise self._fail_on_write
        self.errors.append(ErrorRecord(envelope=envelope, stage=stage, error=error))

    async def flush(self) -> None:
        self.flushed_count += 1

    async def close(self) -> None:
        self.closed = True
