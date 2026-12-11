"""Orthogonal async protocols for sources, resolvers, sinks, and auditing."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from typing import Protocol, runtime_checkable

from pydantic import BaseModel

from coffee_etl.core.contracts import AuditEvent, PayloadRef, Stage, TaskEnvelope


@runtime_checkable
class TaskSource(Protocol):
    """Produces lightweight task envelopes and handles ack/nack acknowledgements."""

    def fetch(self) -> AsyncIterator[TaskEnvelope]: ...

    async def ack(self, envelope: TaskEnvelope) -> None: ...

    async def nack(self, envelope: TaskEnvelope, *, requeue: bool = True) -> None: ...

    async def close(self) -> None: ...


@runtime_checkable
class PayloadResolver(Protocol):
    """Lazily resolves a PayloadRef into raw bytes or a byte stream."""

    async def resolve(self, ref: PayloadRef) -> bytes | AsyncIterator[bytes]: ...

    async def close(self) -> None: ...


@runtime_checkable
class Sink(Protocol):
    """Persists batches of validated target Pydantic models by table name."""

    async def write_batch(self, table: str, rows: Sequence[BaseModel]) -> None: ...

    async def flush(self) -> None: ...

    async def close(self) -> None: ...


@runtime_checkable
class AuditSink(Protocol):
    """Receives structured record-level and field-level AuditEvents."""

    async def emit(self, event: AuditEvent) -> None: ...

    async def flush(self) -> None: ...

    async def close(self) -> None: ...


@runtime_checkable
class ErrorSink(Protocol):
    """Handles permanently failed envelopes (or retry-exhausted transient failures)."""

    async def write(self, envelope: TaskEnvelope, stage: Stage, error: Exception) -> None: ...

    async def flush(self) -> None: ...

    async def close(self) -> None: ...
