"""Unit tests for encoding detection and bounded ParseExecutor."""

from __future__ import annotations

import asyncio
import time

import pytest

from coffee_etl.core.contracts import Stage
from coffee_etl.core.exceptions import PermanentError
from coffee_etl.extract.encoding import decode_bytes
from coffee_etl.extract.executor import ParseExecutor


def test_decode_bytes_utf8_gbk_and_hint() -> None:
    utf8_raw = "<html><body>咖啡豆</body></html>".encode()
    text, enc = decode_bytes(utf8_raw)
    assert enc == "utf-8"
    assert "咖啡豆" in text

    gbk_raw = ("<html><title>精品咖啡豆产地直供价格详情页测试文本</title></html>").encode("gbk")
    text_gbk, enc_gbk = decode_bytes(gbk_raw)
    assert "精品咖啡豆" in text_gbk
    assert enc_gbk.lower() in {"gbk", "gb18030", "cp936", "big5"} or "gb" in enc_gbk.lower()

    text_hint, enc_hint = decode_bytes("测试".encode("gbk"), hint_encoding="gbk")
    assert text_hint == "测试"
    assert enc_hint == "gbk"


def test_decode_bytes_corrupted_raises_permanent_error() -> None:
    corrupted = bytes(range(128, 256)) * 4
    with pytest.raises(PermanentError) as exc_info:
        decode_bytes(corrupted, strict=True)
    assert exc_info.value.stage == Stage.FETCH
    assert exc_info.value.code == "DECODE_ERROR"

    relaxed, _ = decode_bytes(corrupted, strict=False)
    assert "\ufffd" in relaxed


async def test_parse_executor_offloads_without_blocking_event_loop() -> None:
    ticks = 0

    async def ticker() -> None:
        nonlocal ticks
        for _ in range(5):
            await asyncio.sleep(0.01)
            ticks += 1

    def blocking_parse(val: int) -> int:
        time.sleep(0.05)
        return val * 2

    async with ParseExecutor(max_workers=2) as executor:
        tick_task = asyncio.create_task(ticker())
        results = await asyncio.gather(
            executor.run(blocking_parse, 10),
            executor.run(blocking_parse, 21),
        )
        await tick_task

    assert results == [20, 42]
    assert ticks >= 3
