"""Unit tests for ByteSemaphore backpressure."""

from __future__ import annotations

import asyncio

import pytest

from coffee_etl.core.backpressure import ByteSemaphore


async def test_byte_semaphore_blocks_when_budget_exceeded() -> None:
    sem = ByteSemaphore(max_bytes=100)
    acquired: list[str] = []

    async def worker(name: str, size: int, hold_sec: float) -> None:
        async with sem.claim(size):
            acquired.append(f"enter:{name}")
            await asyncio.sleep(hold_sec)
            acquired.append(f"exit:{name}")

    t1 = asyncio.create_task(worker("a", 70, 0.05))
    await asyncio.sleep(0.01)
    assert sem.used_bytes == 70
    assert sem.active_count == 1

    # 70 + 50 > 100, so worker b must wait until worker a releases.
    t2 = asyncio.create_task(worker("b", 50, 0.01))
    await asyncio.sleep(0.01)
    assert acquired == ["enter:a"]

    await asyncio.gather(t1, t2)
    assert acquired == ["enter:a", "exit:a", "enter:b", "exit:b"]
    assert sem.used_bytes == 0
    assert sem.active_count == 0


async def test_byte_semaphore_allows_oversized_single_item_without_deadlock() -> None:
    sem = ByteSemaphore(max_bytes=100)

    async with sem.claim(500):
        assert sem.used_bytes == 500
        assert sem.active_count == 1

    assert sem.used_bytes == 0
    assert sem.active_count == 0


async def test_byte_semaphore_releases_on_exception() -> None:
    sem = ByteSemaphore(max_bytes=100)

    with pytest.raises(RuntimeError):
        async with sem.claim(80):
            raise RuntimeError("boom")

    assert sem.used_bytes == 0
    assert sem.active_count == 0


def test_byte_semaphore_rejects_non_positive_max_bytes() -> None:
    with pytest.raises(ValueError):
        ByteSemaphore(0)
    with pytest.raises(ValueError):
        ByteSemaphore(-10)
