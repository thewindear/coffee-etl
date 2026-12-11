"""Unit tests for async streaming extractors (JSONL, ijson, lxml)."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest

from coffee_etl.core.contracts import Stage
from coffee_etl.core.exceptions import PermanentError
from coffee_etl.extract.stream import (
    stream_json_items,
    stream_jsonl,
    stream_xml_elements,
)


async def _chunked(data: bytes, chunk_size: int) -> AsyncIterator[bytes]:
    for idx in range(0, len(data), chunk_size):
        yield data[idx : idx + chunk_size]


async def test_stream_jsonl_handles_arbitrary_chunk_boundaries() -> None:
    raw = b'{"id": 1}\n\n{"id": 2, "name": "latte"}\n{"id": 3}'
    items = [item async for item in stream_jsonl(_chunked(raw, 5))]
    assert items == [{"id": 1}, {"id": 2, "name": "latte"}, {"id": 3}]


async def test_stream_jsonl_invalid_line_raises_permanent_error() -> None:
    raw = b'{"id": 1}\n{bad-json}\n'
    with pytest.raises(PermanentError) as exc_info:
        _ = [item async for item in stream_jsonl(_chunked(raw, 7))]
    assert exc_info.value.stage == Stage.MAP
    assert exc_info.value.code == "JSONL_DECODE_ERROR"


async def test_stream_json_items_yields_incrementally() -> None:
    raw = b'{"meta": {"total": 2}, "items": [{"id": 1, "v": "a"}, {"id": 2, "v": "b"}]}'
    items = [item async for item in stream_json_items(_chunked(raw, 7), prefix="items.item")]
    assert items == [{"id": 1, "v": "a"}, {"id": 2, "v": "b"}]


async def test_stream_xml_elements_yields_snapshots_and_clears_nodes() -> None:
    raw = (
        b"<catalog>"
        b'<product id="101"><title>Arabica</title><price>99.5</price></product>'
        b'<product id="102"><title>Robusta</title><price>55.0</price></product>'
        b"</catalog>"
    )
    snapshots = [
        snap async for snap in stream_xml_elements(_chunked(raw, 11), tag="product")
    ]
    assert len(snapshots) == 2
    assert snapshots[0].attrib == {"id": "101"}
    assert snapshots[0].children == {"title": "Arabica", "price": "99.5"}
    assert snapshots[1].attrib == {"id": "102"}
    assert snapshots[1].children == {"title": "Robusta", "price": "55.0"}
