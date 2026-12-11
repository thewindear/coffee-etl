"""Unit tests for HTMLDocument and JSONDocument."""

from __future__ import annotations

import pytest

from coffee_etl.core.contracts import Stage
from coffee_etl.core.exceptions import PermanentError
from coffee_etl.extract.executor import ParseExecutor
from coffee_etl.extract.html import HTMLDocument
from coffee_etl.extract.json import JSONDocument


async def test_html_document_parse_async_and_css_helpers() -> None:
    html = (
        "<html><body>"
        "<h1 class='title'>  Espresso Beans  </h1>"
        "<a class='link' href='https://example.com/p/1'>Buy</a>"
        "<ul class='tags'><li>dark</li><li>arabica</li></ul>"
        "</body></html>"
    ).encode("gbk")

    async with ParseExecutor(max_workers=2) as executor:
        doc = await HTMLDocument.parse_async(html, executor=executor, hint_encoding="gbk")

    assert doc.encoding == "gbk"
    assert doc.css_first_text("h1.title") == "Espresso Beans"
    assert doc.css_first_attr("a.link", "href") == "https://example.com/p/1"
    assert doc.css_text_list("ul.tags li") == ["dark", "arabica"]
    assert doc.css_first_text(".missing") is None
    assert doc.css_first_attr(".missing", "href") is None


async def test_json_document_parse_async_and_dot_path_get() -> None:
    payload = b'{"item": {"id": 101, "skus": [{"price": "19.90"}, {"price": "29.90"}]}}'
    async with ParseExecutor(max_workers=2) as executor:
        doc = await JSONDocument.parse_async(payload, executor=executor)

    assert doc.get("item.id") == 101
    assert doc.get("item.skus.1.price") == "29.90"
    assert doc.get("item.skus.99.price", "fallback") == "fallback"
    assert doc.get("item.missing.x") is None


async def test_json_document_invalid_json_raises_permanent_error() -> None:
    with pytest.raises(PermanentError) as exc_info:
        await JSONDocument.parse_async(b'{"broken": [1, 2')
    assert exc_info.value.stage == Stage.MAP
    assert exc_info.value.code == "JSON_DECODE_ERROR"
