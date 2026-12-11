"""Bounded push-mode TaskSource for embedding Engine inside host scheduler workers."""

from __future__ import annotations

import asyncio
import inspect
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable

from coffee_etl.core.contracts import TaskEnvelope

AckCallback = Callable[[TaskEnvelope], None | Awaitable[None]]
NackCallback = Callable[[TaskEnvelope, bool], None | Awaitable[None]]


class PushSource:
    """Bounded queue-backed TaskSource driven by external `submit()` calls."""

    def __init__(
        self,
        *,
        maxsize: int = 1024,
        on_ack: AckCallback | None = None,
        on_nack: NackCallback | None = None,
    ) -> None:
        if maxsize <= 0:
            raise ValueError("maxsize must be positive")
        self._maxsize = maxsize
        self._buffer: deque[TaskEnvelope] = deque()
        self._condition = asyncio.Condition()
        self._on_ack = on_ack
        self._on_nack = on_nack
        self._closed = False

    @property
    def qsize(self) -> int:
        return len(self._buffer)

    async def submit(self, envelope: TaskEnvelope) -> None:
        """Submit an envelope into the bounded buffer (applies backpressure when full)."""
        async with self._condition:
            await self._condition.wait_for(
                lambda: self._closed or len(self._buffer) < self._maxsize
            )
            if self._closed:
                raise RuntimeError("PushSource is already closed")
            self._buffer.append(envelope)
            self._condition.notify_all()

    async def finish(self) -> None:
        """Signal no more items will be submitted so `fetch()` drains buffered items and exits."""
        async with self._condition:
            self._closed = True
            self._condition.notify_all()

    async def fetch(self) -> AsyncIterator[TaskEnvelope]:
        while True:
            async with self._condition:
                await self._condition.wait_for(
                    lambda: bool(self._buffer) or self._closed
                )
                if not self._buffer and self._closed:
                    return
                item = self._buffer.popleft()
                self._condition.notify_all()
            yield item

    async def ack(self, envelope: TaskEnvelope) -> None:
        if self._on_ack is not None:
            res = self._on_ack(envelope)
            if inspect.isawaitable(res):
                await res

    async def nack(self, envelope: TaskEnvelope, *, requeue: bool = True) -> None:
        if self._on_nack is not None:
            res = self._on_nack(envelope, requeue)
            if inspect.isawaitable(res):
                await res

    async def close(self) -> None:
        await self.finish()
