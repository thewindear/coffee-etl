"""Graceful shutdown coordinator for SIGTERM/SIGINT draining."""

from __future__ import annotations

import asyncio
import contextlib
import signal
from collections.abc import Awaitable, Callable
from enum import StrEnum


class ShutdownState(StrEnum):
    """Lifecycle states for graceful worker shutdown."""

    RUNNING = "running"
    DRAINING = "draining"
    FLUSHING = "flushing"
    STOPPED = "stopped"


class ShutdownCoordinator:
    """Coordinates stop signals, in-flight draining, and flush transitions."""

    def __init__(self, drain_timeout: float = 30.0) -> None:
        if drain_timeout < 0:
            raise ValueError("drain_timeout must be non-negative")
        self._drain_timeout = drain_timeout
        self._state = ShutdownState.RUNNING
        self._stop_event = asyncio.Event()
        self._installed_signals: list[signal.Signals] = []
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def state(self) -> ShutdownState:
        return self._state

    @property
    def drain_timeout(self) -> float:
        return self._drain_timeout

    @property
    def is_stopping(self) -> bool:
        return self._state != ShutdownState.RUNNING

    def request_shutdown(self) -> None:
        """Idempotently transition from RUNNING to DRAINING."""
        if self._state == ShutdownState.RUNNING:
            self._state = ShutdownState.DRAINING
        self._stop_event.set()

    async def wait_for_stop(self) -> None:
        """Block until shutdown is requested."""
        await self._stop_event.wait()

    def install_signal_handlers(
        self,
        loop: asyncio.AbstractEventLoop | None = None,
        signals: tuple[signal.Signals, ...] = (signal.SIGTERM, signal.SIGINT),
    ) -> None:
        """Attach signal handlers to trigger graceful shutdown."""
        target_loop = loop or asyncio.get_running_loop()
        self._loop = target_loop
        for sig in signals:
            with contextlib.suppress(NotImplementedError, RuntimeError):
                target_loop.add_signal_handler(sig, self.request_shutdown)
                self._installed_signals.append(sig)

    def remove_signal_handlers(self) -> None:
        """Detach previously registered signal handlers."""
        if self._loop is None:
            return
        for sig in self._installed_signals:
            with contextlib.suppress(NotImplementedError, RuntimeError):
                self._loop.remove_signal_handler(sig)
        self._installed_signals.clear()

    async def drain(
        self,
        inflight_waiter: Callable[[], Awaitable[None]],
        *,
        on_timeout: Callable[[], Awaitable[None] | None] | None = None,
    ) -> bool:
        """Wait for in-flight tasks up to drain_timeout.

        Returns True if drained cleanly, False if drain_timeout expired.
        """
        self.request_shutdown()
        try:
            await asyncio.wait_for(inflight_waiter(), timeout=self._drain_timeout)
            return True
        except TimeoutError:
            if on_timeout is not None:
                res = on_timeout()
                if res is not None:
                    await res
            return False

    def enter_flushing(self) -> None:
        """Transition state to FLUSHING before final batch flushes."""
        self._state = ShutdownState.FLUSHING

    def mark_stopped(self) -> None:
        """Transition state to STOPPED after all resources are closed."""
        self._state = ShutdownState.STOPPED
