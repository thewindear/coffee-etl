"""Memory-bounded async streaming extractors for JSONL, large JSON, and XML/HTML."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Generator
from dataclasses import dataclass
from typing import Any, cast

import orjson

from coffee_etl.core.contracts import Stage
from coffee_etl.core.exceptions import PermanentError


@dataclass(frozen=True)
class XMLElementSnapshot:
    """Extracted snapshot of a streamed XML/HTML element before node memory is cleared."""

    tag: str
    text: str | None
    attrib: dict[str, str]
    children: dict[str, str]
    raw_xml: str


async def stream_jsonl(chunks: AsyncIterator[bytes]) -> AsyncIterator[Any]:
    """Stream-parse newline-delimited JSON objects from an async byte iterator."""
    buffer = bytearray()

    async for chunk in chunks:
        if not chunk:
            continue
        buffer.extend(chunk)
        while True:
            nl_idx = buffer.find(b"\n")
            if nl_idx == -1:
                break
            line = bytes(buffer[:nl_idx]).strip()
            del buffer[: nl_idx + 1]
            if not line:
                continue
            try:
                yield orjson.loads(line)
            except orjson.JSONDecodeError as exc:
                raise PermanentError(
                    f"Invalid JSONL line: {exc}",
                    stage=Stage.MAP,
                    code="JSONL_DECODE_ERROR",
                    cause=exc,
                ) from exc

    tail = bytes(buffer).strip()
    if tail:
        try:
            yield orjson.loads(tail)
        except orjson.JSONDecodeError as exc:
            raise PermanentError(
                f"Invalid trailing JSONL line: {exc}",
                stage=Stage.MAP,
                code="JSONL_DECODE_ERROR",
                cause=exc,
            ) from exc


def _collector_coro(bucket: list[Any]) -> Generator[None, Any, None]:
    while True:
        item = yield
        bucket.append(item)


async def stream_json_items(
    chunks: AsyncIterator[bytes],
    prefix: str = "item",
) -> AsyncIterator[Any]:
    """Stream-parse matching JSON items along `prefix` using ijson push coroutine."""
    try:
        import ijson  # type: ignore[import-untyped]
    except ImportError as exc:
        raise ImportError(
            "ijson is required for stream_json_items. "
            "Install with `pip install coffee-etl[stream]`."
        ) from exc

    bucket: list[Any] = []
    sink = _collector_coro(bucket)
    next(sink)
    coro = ijson.items_coro(sink, prefix)  # type: ignore[attr-defined]

    try:
        async for chunk in chunks:
            if not chunk:
                continue
            coro.send(chunk)
            if bucket:
                for item in bucket:
                    yield item
                bucket.clear()
        coro.close()
        if bucket:
            for item in bucket:
                yield item
            bucket.clear()
    except ijson.JSONError as exc:  # type: ignore[attr-defined]
        raise PermanentError(
            f"Invalid streamed JSON at prefix={prefix}: {exc}",
            stage=Stage.MAP,
            code="JSON_STREAM_ERROR",
            cause=exc,
        ) from exc
    finally:
        with contextlib.suppress(Exception):
            coro.close()


async def stream_xml_elements(
    chunks: AsyncIterator[bytes],
    tag: str,
    *,
    html_recover: bool = False,
) -> AsyncIterator[XMLElementSnapshot]:
    """Incrementally extract matching XML/HTML elements and clear parsed nodes immediately."""
    try:
        from lxml import etree
    except ImportError as exc:
        raise ImportError(
            "lxml is required for stream_xml_elements. "
            "Install with `pip install coffee-etl[stream]`."
        ) from exc

    parser = etree.XMLPullParser(events=("end",), tag=tag, recover=html_recover)
    try:
        async for chunk in chunks:
            if not chunk:
                continue
            parser.feed(chunk)
            for _, raw_elem in parser.read_events():
                if not isinstance(raw_elem, etree._Element):  # pyright: ignore[reportPrivateUsage]
                    continue
                elem = cast(Any, raw_elem)
                children: dict[str, str] = {}
                for child in elem:
                    child_tag = str(child.tag)
                    children[child_tag] = (child.text or "").strip()

                raw_xml = str(etree.tostring(raw_elem, encoding="unicode"))
                snapshot = XMLElementSnapshot(
                    tag=str(elem.tag),
                    text=elem.text.strip() if elem.text else None,
                    attrib={str(k): str(v) for k, v in elem.attrib.items()},
                    children=children,
                    raw_xml=raw_xml,
                )
                elem.clear()
                while elem.getprevious() is not None:
                    parent = elem.getparent()
                    if parent is None:
                        break
                    del parent[0]
                yield snapshot
        parser.close()
    except etree.XMLSyntaxError as exc:
        raise PermanentError(
            f"Invalid streamed XML/HTML at tag={tag}: {exc}",
            stage=Stage.MAP,
            code="XML_STREAM_ERROR",
            cause=exc,
        ) from exc
