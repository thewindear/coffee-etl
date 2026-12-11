"""End-to-end integration tests combining PushSource/HttpPollSource, CompositeResolver,
BasePipeline, and SqlBatchSink.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from coffee_etl import (
    BasePipeline,
    CompositeResolver,
    FieldContext,
    FileResolver,
    HttpPollSource,
    HttpResolver,
    InlineResolver,
    JSONDocument,
    MemoryCheckpointStore,
    PayloadRef,
    PushSource,
    RetryPolicy,
    SqlBatchSink,
    TableModel,
    TaskEnvelope,
    WriteMode,
)
from coffee_etl.testing import MemoryAuditSink, MemoryErrorSink
from coffee_etl.worker import Engine, EngineConfig


class Article(TableModel):
    __table_name__ = "articles"
    __write_mode__ = WriteMode.UPSERT
    __conflict_keys__ = ("biz_id",)

    biz_id: str
    title: str


class ArticlePipeline(BasePipeline[JSONDocument]):
    name = "articles_e2e"
    document_type = JSONDocument

    def transform(
        self,
        doc: JSONDocument,
        envelope: TaskEnvelope,
        ctx: FieldContext,
    ) -> Article:
        return Article(
            biz_id=ctx.req_str("biz_id", doc.get("id")),
            title=ctx.req_str("title", doc.get("title")),
        )


@pytest.fixture
async def articles_db() -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.execute(
            sa.text(
                """
                CREATE TABLE articles (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    biz_id TEXT NOT NULL UNIQUE,
                    title TEXT NOT NULL
                )
                """
            )
        )
    try:
        yield engine
    finally:
        await engine.dispose()


async def test_e2e_push_source_with_composite_resolver_and_sql_sink(
    articles_db: AsyncEngine,
    tmp_path: Path,
) -> None:
    local_json = tmp_path / "a2.json"
    local_json.write_bytes(json.dumps({"id": "A2", "title": "From File"}).encode())

    http_calls = {"a3": 0}

    def http_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/a3":
            http_calls["a3"] += 1
            if http_calls["a3"] == 1:
                return httpx.Response(503)  # Transient retry
            return httpx.Response(200, json={"id": "A3", "title": "From HTTP"})
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(http_handler))
    resolver = CompositeResolver(
        {
            "inline": InlineResolver(),
            "file": FileResolver(),
            "http": HttpResolver(client=http_client),
            "https": HttpResolver(client=http_client),
        }
    )

    acked: list[str] = []
    source = PushSource(maxsize=16, on_ack=lambda env: acked.append(env.envelope_id))
    error_sink = MemoryErrorSink()
    audit_sink = MemoryAuditSink()
    sink = SqlBatchSink(async_engine=articles_db)

    engine = Engine.from_pipeline(
        ArticlePipeline(),
        source=source,
        resolver=resolver,
        sink=sink,
        audit_sink=audit_sink,
        error_sink=error_sink,
        config=EngineConfig(
            pipeline_name="articles_e2e",
            batch_size=10,
            flush_interval_ms=20,
            retry_policy=RetryPolicy(max_attempts=3, base_delay_sec=0.005),
            install_signals=False,
        ),
    )

    async def producer() -> None:
        await source.submit(
            TaskEnvelope(
                envelope_id="e1-inline",
                payload_ref=PayloadRef(
                    scheme="inline",
                    uri="mem://a1",
                    inline_bytes=json.dumps({"id": "A1", "title": "From Inline"}).encode(),
                ),
            )
        )
        await source.submit(
            TaskEnvelope(
                envelope_id="e2-file",
                payload_ref=PayloadRef(scheme="file", uri=local_json.as_uri()),
            )
        )
        await source.submit(
            TaskEnvelope(
                envelope_id="e3-http-retry",
                payload_ref=PayloadRef(scheme="https", uri="https://cdn.test/a3"),
            )
        )
        await source.submit(
            TaskEnvelope(
                envelope_id="e4-http-404",
                payload_ref=PayloadRef(scheme="https", uri="https://cdn.test/missing"),
            )
        )
        await source.finish()

    await asyncio.gather(engine.run(), producer())
    await http_client.aclose()

    async with articles_db.connect() as conn:
        rows = (await conn.execute(sa.text("SELECT biz_id, title FROM articles"))).fetchall()
    assert {r[0]: r[1] for r in rows} == {
        "A1": "From Inline",
        "A2": "From File",
        "A3": "From HTTP",
    }

    assert len(error_sink.errors) == 1
    assert error_sink.errors[0].envelope.envelope_id == "e4-http-404"
    assert set(acked) == {"e1-inline", "e2-file", "e3-http-retry", "e4-http-404"}


async def test_e2e_http_poll_source_with_checkpoint_and_sql_sink(
    articles_db: AsyncEngine,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/feed":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {"id": "P1", "title": "Poll 1"},
                        {"id": "P2", "title": "Poll 2"},
                    ],
                    "next": "page2",
                },
            )
        return httpx.Response(404)

    def parse_page(resp: httpx.Response) -> tuple[list[TaskEnvelope], str | None]:
        data = resp.json()
        envs = [
            TaskEnvelope(
                envelope_id=item["id"],
                payload_ref=PayloadRef(
                    scheme="inline",
                    uri=f"poll://{item['id']}",
                    inline_bytes=json.dumps(item).encode(),
                ),
            )
            for item in data["items"]
        ]
        return envs, data["next"]

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    store = MemoryCheckpointStore()
    source = HttpPollSource(
        url="https://api.test/feed",
        page_parser=parse_page,
        client=http_client,
        checkpoint_store=store,
        checkpoint_key="feed_job",
        poll_interval_sec=0.0,
        max_pages=1,
    )
    sink = SqlBatchSink(async_engine=articles_db)
    engine = Engine.from_pipeline(
        ArticlePipeline(),
        source=source,
        resolver=InlineResolver(),
        sink=sink,
        config=EngineConfig(
            pipeline_name="articles_poll",
            flush_interval_ms=20,
            install_signals=False,
        ),
    )
    await engine.run()
    await http_client.aclose()

    assert await store.load("feed_job") == "page2"
    async with articles_db.connect() as conn:
        rows = (await conn.execute(sa.text("SELECT biz_id FROM articles"))).fetchall()
    assert {r[0] for r in rows} == {"P1", "P2"}
