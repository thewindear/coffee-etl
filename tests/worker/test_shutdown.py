"""Unit tests for ShutdownCoordinator."""

from __future__ import annotations

import asyncio
import signal

import pytest

from coffee_etl.worker.shutdown import ShutdownCoordinator, ShutdownState


async def test_shutdown_coordinator_clean_drain() -> None:
    coord = ShutdownCoordinator(drain_timeout=1.0)
    assert coord.state == ShutdownState.RUNNING
    assert not coord.is_stopping

    coord.request_shutdown()
    coord.request_shutdown()  # Idempotent
    assert coord.state == ShutdownState.DRAINING
    assert coord.is_stopping

    drained_flag = False

    async def waiter() -> None:
        nonlocal drained_flag
        await asyncio.sleep(0.01)
        drained_flag = True

    ok = await coord.drain(waiter)
    assert ok is True
    assert drained_flag is True

    coord.enter_flushing()
    assert coord.state == ShutdownState.FLUSHING

    coord.mark_stopped()
    assert coord.state == ShutdownState.STOPPED


async def test_shutdown_coordinator_drain_timeout_invokes_callback() -> None:
    coord = ShutdownCoordinator(drain_timeout=0.02)
    timed_out = False

    async def stuck_waiter() -> None:
        await asyncio.sleep(1.0)

    def on_timeout() -> None:
        nonlocal timed_out
        timed_out = True

    ok = await coord.drain(stuck_waiter, on_timeout=on_timeout)
    assert ok is False
    assert timed_out is True


async def test_shutdown_coordinator_signal_handlers_install_and_remove() -> None:
    coord = ShutdownCoordinator(drain_timeout=1.0)
    coord.install_signal_handlers(signals=(signal.SIGUSR1,))
    try:
        signal.raise_signal(signal.SIGUSR1)
        await asyncio.wait_for(coord.wait_for_stop(), timeout=0.5)
        assert coord.state == ShutdownState.DRAINING
    finally:
        coord.remove_signal_handlers()


def test_shutdown_coordinator_rejects_negative_timeout() -> None:
    with pytest.raises(ValueError):
        ShutdownCoordinator(drain_timeout=-1.0)
