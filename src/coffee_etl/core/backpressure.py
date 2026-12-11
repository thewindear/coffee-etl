"""Byte-budget async backpressure semaphore."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager


class ByteSemaphore:
    """Async semaphore bounding in-flight work by memory bytes rather than item count.

    When idle (`active_count == 0`), a single payload larger than `max_bytes` is still
    admitted exclusively to prevent permanent deadlock.
    """

    def __init__(self, max_bytes: int) -> None:
        if max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        self._max_bytes = max_bytes
        self._used_bytes = 0
        self._active_count = 0
        self._condition = asyncio.Condition()

    @property
    def max_bytes(self) -> int:
        return self._max_bytes

    @property
    def used_bytes(self) -> int:
        return self._used_bytes

    @property
    def active_count(self) -> int:
        return self._active_count

    async def acquire(self, size_bytes: int) -> int:
        """Acquire `size_bytes` budget, waiting until capacity is available."""
        effective = max(size_bytes, 1)
        async with self._condition:
            await self._condition.wait_for(
                lambda: (self._used_bytes + effective <= self._max_bytes)
                or (self._active_count == 0)
            )
            self._used_bytes += effective
            self._active_count += 1
            return effective

    async def release(self, size_bytes: int) -> None:
        """Return `size_bytes` budget and wake waiting coroutines."""
        effective = max(size_bytes, 1)
        async with self._condition:
            self._used_bytes = max(0, self._used_bytes - effective)
            self._active_count = max(0, self._active_count - 1)
            self._condition.notify_all()

    @asynccontextmanager
    async def claim(self, size_bytes: int) -> AsyncGenerator[int]:
        """Acquire and reliably release byte budget around an async block."""
        effective = await self.acquire(size_bytes)
        try:
            yield effective
        finally:
            await self.release(effective)
