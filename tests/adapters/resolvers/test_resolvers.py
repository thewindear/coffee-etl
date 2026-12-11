"""Unit tests for CompositeResolver, Inline, File, HTTP, and OSS PayloadResolvers."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest

from coffee_etl.adapters.resolvers import (
    CompositeResolver,
    FileResolver,
    HttpResolver,
    InlineResolver,
    OssObjectData,
    OssResolver,
)
from coffee_etl.core.contracts import PayloadRef, Stage
from coffee_etl.core.exceptions import PermanentError, TransientError
from coffee_etl.core.protocols import PayloadResolver


class _FakeOssReadClient:
    def __init__(self, objects: dict[tuple[str, str], OssObjectData]) -> None:
        self._objects = objects
        self.closed = False

    async def get_object(self, bucket: str, key: str) -> OssObjectData:
        if (bucket, key) not in self._objects:
            raise RuntimeError("NoSuchKey: object not found")
        return self._objects[(bucket, key)]

    async def close(self) -> None:
        self.closed = True


async def test_inline_and_file_resolvers_including_streaming(tmp_path: Path) -> None:
    inline = InlineResolver()
    assert isinstance(inline, PayloadResolver)
    assert await inline.resolve(
        PayloadRef(scheme="inline", uri="mem://1", inline_bytes=b"abc")
    ) == b"abc"
    with pytest.raises(PermanentError):
        await inline.resolve(PayloadRef(scheme="inline", uri="mem://empty"))

    small_file = tmp_path / "small.txt"
    small_file.write_bytes(b"hello")
    large_file = tmp_path / "large.bin"
    large_file.write_bytes(b"0123456789" * 10)  # 100 bytes

    f_res = FileResolver(stream_threshold_bytes=20, chunk_size=16)
    assert isinstance(f_res, PayloadResolver)
    assert await f_res.resolve(PayloadRef(scheme="file", uri=small_file.as_uri())) == b"hello"

    stream = await f_res.resolve(PayloadRef(scheme="file", uri=str(large_file)))
    assert not isinstance(stream, bytes)
    chunks = [chunk async for chunk in stream]
    assert len(chunks) > 1
    assert b"".join(chunks) == b"0123456789" * 10

    with pytest.raises(PermanentError) as exc_nf:
        await f_res.resolve(PayloadRef(scheme="file", uri=str(tmp_path / "nope.txt")))
    assert exc_nf.value.code == "FILE_NOT_FOUND"


async def test_http_resolver_classifies_transient_and_permanent_errors() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/ok":
            return httpx.Response(200, content=b'{"ok":true}')
        if request.url.path == "/retry":
            return httpx.Response(503)
        if request.url.path == "/limit":
            return httpx.Response(429)
        return httpx.Response(404)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    resolver = HttpResolver(client=client)
    assert isinstance(resolver, PayloadResolver)

    ok_bytes = await resolver.resolve(PayloadRef(scheme="http", uri="https://x.test/ok"))
    assert ok_bytes == b'{"ok":true}'

    for path in ("/retry", "/limit"):
        with pytest.raises(TransientError) as exc_t:
            await resolver.resolve(PayloadRef(scheme="http", uri=f"https://x.test{path}"))
        assert exc_t.value.stage == Stage.FETCH

    with pytest.raises(PermanentError) as exc_p:
        await resolver.resolve(PayloadRef(scheme="http", uri="https://x.test/missing"))
    assert exc_p.value.code == "HTTP_CLIENT_ERROR"
    await client.aclose()


async def test_oss_and_composite_resolvers() -> None:
    async def async_chunks() -> AsyncIterator[bytes]:
        yield b"chunk1-"
        yield b"chunk2"

    oss_client = _FakeOssReadClient(
        {
            ("b1", "small.json"): OssObjectData(content_length=4, body=b"{12}"),
            ("b1", "big.jsonl"): OssObjectData(content_length=13, body=async_chunks()),
        }
    )
    oss_res = OssResolver(client=oss_client, stream_threshold_bytes=10, chunk_size=4)
    comp = CompositeResolver({"inline": InlineResolver(), "oss": oss_res})
    assert isinstance(comp, PayloadResolver)

    assert await comp.resolve(PayloadRef(scheme="oss", uri="oss://b1/small.json")) == b"{12}"

    big_stream = await comp.resolve(
        PayloadRef(scheme="oss", uri="oss://b1/big.jsonl", size_bytes=13)
    )
    assert not isinstance(big_stream, bytes)
    collected = [c async for c in big_stream]
    assert b"".join(collected) == b"chunk1-chunk2"

    with pytest.raises(PermanentError) as exc_missing:
        await comp.resolve(PayloadRef(scheme="oss", uri="oss://b1/none.json"))
    assert exc_missing.value.code == "OSS_NOT_FOUND"

    with pytest.raises(PermanentError) as exc_scheme:
        await comp.resolve(PayloadRef(scheme="ftp", uri="ftp://host/file"))
    assert exc_scheme.value.code == "UNSUPPORTED_SCHEME"

    await comp.close()
    assert oss_client.closed is True
