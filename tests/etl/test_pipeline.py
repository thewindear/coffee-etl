"""Unit tests for BasePipeline standardized ETL template."""

from __future__ import annotations

from collections.abc import Iterator
from decimal import Decimal

from pydantic import BaseModel

from coffee_etl import (
    AuditScope,
    BasePipeline,
    FieldContext,
    HTMLDocument,
    JSONDocument,
    ParseExecutor,
    PayloadRef,
    TableModel,
    TaskEnvelope,
)
from coffee_etl.testing import (
    MemoryAuditSink,
    MemoryErrorSink,
    MemoryResolver,
    MemorySink,
    MemorySource,
)
from coffee_etl.worker import Engine, EngineConfig


class Product(TableModel):
    __table_name__ = "products"
    biz_id: str
    price: Decimal


class Sku(TableModel):
    __table_name__ = "skus"
    sku_id: str
    product_id: str


class SampleHTMLPipeline(BasePipeline[HTMLDocument]):
    name = "sample_html"
    document_type = HTMLDocument

    def pre_validate(self, doc: HTMLDocument, envelope: TaskEnvelope) -> bool:
        return "验证码" not in doc.text()

    def transform(
        self,
        doc: HTMLDocument,
        envelope: TaskEnvelope,
        ctx: FieldContext,
    ) -> Iterator[BaseModel]:
        pid = ctx.req_str("biz_id", doc.css_first_attr("#pid", "data-id"))
        p_ctx = ctx.with_record(target_table="products", biz_key=pid)
        price = p_ctx.req_decimal("price", doc.css_first_text(".price"))
        yield Product(biz_id=pid, price=price)

        for node in doc.css(".sku"):
            sid = node.attributes.get("data-id") or ""
            yield Sku(sku_id=sid, product_id=pid)

    def post_validate(self, row: BaseModel, envelope: TaskEnvelope) -> bool:
        if isinstance(row, Sku):
            return row.sku_id != "DROP_ME"
        return True


class SampleJSONPipeline(BasePipeline[JSONDocument]):
    name = "sample_json"
    document_type = JSONDocument

    def transform(
        self,
        doc: JSONDocument,
        envelope: TaskEnvelope,
        ctx: FieldContext,
    ) -> Product:
        pid = ctx.req_str("biz_id", doc.get("id"))
        price = ctx.opt_decimal("price", doc.get("price"), default=Decimal("0")) or Decimal("0")
        return Product(biz_id=pid, price=price)


async def test_base_pipeline_html_fanout_hooks_and_gbk_parsing() -> None:
    ok_html = (
        "<html><head><meta charset='gbk'></head><body>"
        "<div id='pid' data-id='P1'></div>"
        "<span class='price'>￥1,000+</span>"
        "<i class='sku' data-id='S1'></i>"
        "<i class='sku' data-id='DROP_ME'></i>"
        "</body></html>"
    ).encode("gbk")
    captcha_html = "<html><body>请输入验证码</body></html>".encode()

    source = MemorySource(
        [
            TaskEnvelope(
                envelope_id="ok",
                trace_id="t1",
                payload_ref=PayloadRef(scheme="inline", uri="mem://1", inline_bytes=ok_html),
            ),
            TaskEnvelope(
                envelope_id="cap",
                trace_id="t2",
                payload_ref=PayloadRef(
                    scheme="inline", uri="mem://2", inline_bytes=captcha_html
                ),
            ),
        ]
    )
    sink = MemorySink()
    audit_sink = MemoryAuditSink()
    error_sink = MemoryErrorSink()

    async with ParseExecutor(max_workers=2) as executor:
        engine = Engine.from_pipeline(
            SampleHTMLPipeline(),
            source=source,
            resolver=MemoryResolver(),
            sink=sink,
            audit_sink=audit_sink,
            error_sink=error_sink,
            config=EngineConfig(
                pipeline_name="sample_html", flush_interval_ms=20, install_signals=False
            ),
            parse_executor=executor,
        )
        await engine.run()

    assert error_sink.errors == []
    assert set(source.acked_ids) == {"ok", "cap"}
    assert len(sink.rows_by_table["products"]) == 1
    assert isinstance(sink.rows_by_table["products"][0], Product)
    assert sink.rows_by_table["products"][0].price == Decimal("1000")
    # DROP_ME was filtered by post_validate
    assert len(sink.rows_by_table["skus"]) == 1


async def test_base_pipeline_json_with_default_audit_collection() -> None:
    source = MemorySource(
        [
            TaskEnvelope(
                envelope_id="j1",
                trace_id="t1",
                payload_ref=PayloadRef(
                    scheme="inline", uri="mem://j1", inline_bytes=b'{"id": "J1"}'
                ),
            )
        ]
    )
    sink = MemorySink()
    audit_sink = MemoryAuditSink()

    engine = Engine.from_pipeline(
        SampleJSONPipeline(),
        source=source,
        resolver=MemoryResolver(),
        sink=sink,
        audit_sink=audit_sink,
        config=EngineConfig(
            pipeline_name="sample_json", flush_interval_ms=20, install_signals=False
        ),
    )
    await engine.run()

    assert source.acked_ids == ["j1"]
    assert len(sink.rows_by_table["products"]) == 1
    assert any(
        ev.scope == AuditScope.FIELD and ev.issue_code == "DEFAULT_USED"
        for ev in audit_sink.events
    )


async def test_base_pipeline_run_sample_for_local_testing() -> None:
    res = await SampleJSONPipeline().run_sample('{"id": "J2", "price": "NaN"}')
    assert res.acked is True
    assert res.errors == ()
    assert res.has_warnings is True
    assert len(res.rows_by_table["products"]) == 1

    bad_res = await SampleJSONPipeline().run_sample('{"price": "10"}')
    assert bad_res.acked is True
    assert len(bad_res.errors) == 1
    assert bad_res.has_warnings is True
