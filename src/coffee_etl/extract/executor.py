"""Bounded thread-pool executor for non-blocking C-extension parsing."""

from __future__ import annotations

import asyncio
import functools
import os
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import ParamSpec, TypeVar

P = ParamSpec("P")
T = TypeVar("T")


class ParseExecutor:
    """Bounded thread pool offloading CPU-bound C-extension parsing from asyncio loop."""

    def __init__(self, max_workers: int | None = None) -> None:
        workers = max_workers if max_workers is not None else min(32, (os.cpu_count() or 2) * 2)
        if workers <= 0:
            raise ValueError("max_workers must be positive")
        self._max_workers = workers
        self._pool = ThreadPoolExecutor(
            max_workers=workers,
            thread_name_prefix="coffee-parse",
        )
        self._closed = False

    @property
    def max_workers(self) -> int:
        return self._max_workers

    async def run(self, fn: Callable[P, T], *args: P.args, **kwargs: P.kwargs) -> T:
        """Execute a synchronous callable in the bounded parse thread pool."""
        if self._closed:
            raise RuntimeError("ParseExecutor is already closed")
        loop = asyncio.get_running_loop()
        call = functools.partial(fn, *args, **kwargs) if kwargs else functools.partial(fn, *args)
        return await loop.run_in_executor(self._pool, call)

    def close(self, *, wait: bool = True) -> None:
        """Shutdown the underlying thread pool."""
        if not self._closed:
            self._closed = True
            self._pool.shutdown(wait=wait)

    async def __aenter__(self) -> ParseExecutor:
        return self

    async def __aexit__(self, *_: object) -> None:
        self.close(wait=True)
