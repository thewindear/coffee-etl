"""Unit tests for HttpPollSource and OssScanSource with CheckpointStore resume."""

from __future__ import annotations

from collections.abc import Sequence

import httpx

from coffee_etl.adapters.sources.checkpoint import MemoryCheckpointStore
from coffee_etl.adapters.sources.http_poll import HttpPollSource
from coffee_etl.adapters.sources.oss_scan import OssObjectMeta, OssScanSource
from coffee_etl.core.contracts import PayloadRef, TaskEnvelope
from coffee_etl.core.protocols import TaskSource


async def test_http_poll_source_paginates_and_resumes_from_checkpoint() -> None:
    pages_requested: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("cursor")
        pages_requested.append(cursor)
        if cursor is None:
            return httpx.Response(200, json={"items": ["1", "2"], "next": "c2"})
        if cursor == "c2":
            return httpx.Response(200, json={"items": ["3"], "next": "c3"})
        return httpx.Response(200, json={"items": [], "next": None})

    def parse_page(resp: httpx.Response) -> tuple[list[TaskEnvelope], str | None]:
        data = resp.json()
        envs = [
            TaskEnvelope(
                envelope_id=item,
                payload_ref=PayloadRef(scheme="inline", uri=f"http://{item}"),
            )
            for item in data["items"]
        ]
        return envs, data["next"]

    store = MemoryCheckpointStore()
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))

    # First run fetches page 1 only (max_pages=1) and saves cursor="c2"
    s1 = HttpPollSource(
        url="https://api.example.com/tasks",
        page_parser=parse_page,
        client=client,
        checkpoint_store=store,
        checkpoint_key="api_job",
        poll_interval_sec=0.0,
        max_pages=1,
    )
    assert isinstance(s1, TaskSource)
    first_batch = [e.envelope_id async for e in s1.fetch()]
    assert first_batch == ["1", "2"]
    assert await store.load("api_job") == "c2"

    # Second run resumes from cursor="c2"
    s2 = HttpPollSource(
        url="https://api.example.com/tasks",
        page_parser=parse_page,
        client=client,
        checkpoint_store=store,
        checkpoint_key="api_job",
        poll_interval_sec=0.0,
    )
    second_batch = [e.envelope_id async for e in s2.fetch()]
    assert second_batch == ["3"]
    assert pages_requested == [None, "c2", "c3"]
    await client.aclose()


class _FakeOssListClient:
    def __init__(self, objects: list[OssObjectMeta]) -> None:
        self._objects = objects
        self.downloaded: list[str] = []
        self.closed = False

    async def list_objects(
        self,
        bucket: str,
        *,
        prefix: str = "",
        start_after: str | None = None,
        max_keys: int = 1000,
    ) -> Sequence[OssObjectMeta]:
        filtered = [
            obj
            for obj in self._objects
            if obj.key.startswith(prefix) and (start_after is None or obj.key > start_after)
        ]
        return filtered[:max_keys]

    async def close(self) -> None:
        self.closed = True


async def test_oss_scan_source_emits_lazy_refs_and_resumes_from_checkpoint() -> None:
    objs = [
        OssObjectMeta(key="raw/001.html", size=204800),
        OssObjectMeta(key="raw/002.html", size=512000),
        OssObjectMeta(key="raw/003.html", size=102400),
    ]
    client = _FakeOssListClient(objs)
    store = MemoryCheckpointStore()

    s1 = OssScanSource(
        bucket="etl-bucket",
        prefix="raw/",
        client=client,
        checkpoint_store=store,
        max_keys=2,
        max_pages=1,
    )
    assert isinstance(s1, TaskSource)

    first = [env async for env in s1.fetch()]
    assert [e.payload_ref.uri for e in first] == [
        "oss://etl-bucket/raw/001.html",
        "oss://etl-bucket/raw/002.html",
    ]
    assert all(e.payload_ref.inline_bytes is None for e in first)
    assert first[0].estimated_size_bytes == 204800
    assert client.downloaded == []

    # Second run resumes after raw/002.html
    s2 = OssScanSource(
        bucket="etl-bucket",
        prefix="raw/",
        client=client,
        checkpoint_store=store,
        max_keys=2,
    )
    second = [env async for env in s2.fetch()]
    assert [e.payload_ref.uri for e in second] == ["oss://etl-bucket/raw/003.html"]
