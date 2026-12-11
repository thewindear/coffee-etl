"""End-to-end integration test: BasePipeline -> Engine -> SqlBatchSink (aiosqlite)."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Iterator

import pytest
import sqlalchemy as sa
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from coffee_etl import (
    AuditScope,
    AuditSeverity,
    BasePipeline,
    FieldContext,
    JSONDocument,
    PayloadRef,
    SqlBatchSink,
    TableModel,
    TaskEnvelope,
    WriteMode,
)
from coffee_etl.testing import MemoryAuditSink, MemoryErrorSink, MemoryResolver, MemorySource
from coffee_etl.worker import Engine, EngineConfig


class ProductDB(TableModel):
    __table_name__ = "products"
    __write_mode__ = WriteMode.MERGE_BY_SELECT
    __conflict_keys__ = ("biz_id",)
    __version_field__ = "version"

    biz_id: str
    title: str
    version: int


class SkuDB(TableModel):
    __table_name__ = "skus"
    __write_mode__ = WriteMode.INSERT

    sku_id: str
    product_id: str
    label: str | None


class CatalogPipeline(BasePipeline[JSONDocument]):
    name = "catalog_sql_e2e"
    document_type = JSONDocument

    def transform(
        self,
        doc: JSONDocument,
        envelope: TaskEnvelope,
        ctx: FieldContext,
    ) -> Iterator[BaseModel]:
        pid = ctx.req_str("biz_id", doc.get("id"))
        title = ctx.req_str("title", doc.get("title"))
        version = ctx.req_int("version", doc.get("version"))
        yield ProductDB(biz_id=pid, title=title, version=version)

        for sku in doc.get("skus", []):
            yield SkuDB(
                sku_id=str(sku["sku_id"]),
                product_id=pid,
                label=sku.get("label"),  # None triggers NOT NULL poison pill in DB
            )


@pytest.fixture
async def sql_engine() -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.execute(
            sa.text(
                """
                CREATE TABLE products (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    biz_id TEXT NOT NULL UNIQUE,
                    title TEXT NOT NULL,
                    version INTEGER NOT NULL
                )
                """
            )
        )
        await conn.execute(
            sa.text(
                """
                CREATE TABLE skus (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    sku_id TEXT NOT NULL UNIQUE,
                    product_id TEXT NOT NULL,
                    label TEXT NOT NULL
                )
                """
            )
        )
    try:
        yield engine
    finally:
        await engine.dispose()


async def test_e2e_sql_batch_pipeline_fanout_merge_and_poison_bisect(
    sql_engine: AsyncEngine,
) -> None:
    sink = SqlBatchSink(async_engine=sql_engine)
    await sink.validate_schemas([ProductDB, SkuDB])

    envelopes = [
        TaskEnvelope(
            envelope_id="e1",
            trace_id="tr-1",
            payload_ref=PayloadRef(
                scheme="inline",
                uri="mem://1",
                inline_bytes=json.dumps(
                    {
                        "id": "P1",
                        "title": "Coffee V2",
                        "version": 2,
                        "skus": [{"sku_id": "S1", "label": "250g"}],
                    }
                ).encode(),
            ),
        ),
        TaskEnvelope(
            envelope_id="e2",
            trace_id="tr-2",
            payload_ref=PayloadRef(
                scheme="inline",
                uri="mem://2",
                inline_bytes=json.dumps(
                    {
                        "id": "P1",
                        "title": "Coffee Stale V1",
                        "version": 1,
                        "skus": [{"sku_id": "S2", "label": "500g"}],
                    }
                ).encode(),
            ),
        ),
        TaskEnvelope(
            envelope_id="e3-poison-sku",
            trace_id="tr-3",
            payload_ref=PayloadRef(
                scheme="inline",
                uri="mem://3",
                inline_bytes=json.dumps(
                    {
                        "id": "P2",
                        "title": "Espresso",
                        "version": 1,
                        "skus": [{"sku_id": "S3-BAD", "label": None}],
                    }
                ).encode(),
            ),
        ),
    ]

    source = MemorySource(envelopes)
    audit_sink = MemoryAuditSink()
    error_sink = MemoryErrorSink()

    engine = Engine.from_pipeline(
        CatalogPipeline(),
        source=source,
        resolver=MemoryResolver(),
        sink=sink,
        audit_sink=audit_sink,
        error_sink=error_sink,
        config=EngineConfig(
            pipeline_name="catalog_sql_e2e",
            batch_size=10,
            flush_interval_ms=20,
            install_signals=False,
        ),
    )
    await engine.run()

    async with sql_engine.connect() as conn:
        prod_rows = (
            await conn.execute(sa.text("SELECT biz_id, title, version FROM products"))
        ).fetchall()
        sku_rows = (
            await conn.execute(sa.text("SELECT sku_id, product_id, label FROM skus"))
        ).fetchall()

    prod_map = {r[0]: (r[1], r[2]) for r in prod_rows}
    # P1 kept version=2 (stale v1 did not overwrite); P2 also committed cleanly
    assert prod_map == {"P1": ("Coffee V2", 2), "P2": ("Espresso", 1)}

    # S1 and S2 committed via batch bisect even though S3-BAD failed in the same batch!
    sku_ids = {r[0] for r in sku_rows}
    assert sku_ids == {"S1", "S2"}

    # Only e3-poison-sku went to ErrorSink
    assert len(error_sink.errors) == 1
    assert error_sink.errors[0].envelope.envelope_id == "e3-poison-sku"
    assert any(
        ev.scope == AuditScope.RECORD and ev.severity == AuditSeverity.ERROR
        for ev in audit_sink.events
    )
    assert set(source.acked_ids) == {"e1", "e2", "e3-poison-sku"}
