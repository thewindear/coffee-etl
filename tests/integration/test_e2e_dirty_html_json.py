"""End-to-end integration test with dirty GBK HTML, nested JSON, and FieldContext."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

from pydantic import BaseModel

from coffee_etl import (
    AuditScope,
    AuditSeverity,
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


class ProductRow(TableModel):
    __table_name__ = "products"
    biz_id: str
    title: str
    price: Decimal
    sales: int


class SkuRow(TableModel):
    __table_name__ = "skus"
    sku_id: str
    product_id: str
    price: Decimal
    updated_at: datetime | None


async def test_e2e_dirty_gbk_html_and_json_fanout() -> None:
    dirty_gbk_html = (
        "<html><head><meta charset='gbk'></head><body>"
        "<div id='pid' data-id='P-1001'></div>"
        "<h1 class='title'></h1>"
        "<h2 class='backup-title'>   精品埃塞俄比亚耶加雪菲手冲咖啡豆超长标题截断测试   </h2>"
        "<span class='price'>￥1,299.50</span>"
        "<span class='sales'>2.5万</span>"
        "<ul class='skus'>"
        "<li data-sku='S-1' data-price='NaN' data-ts='1700000000000'></li>"
        "<li data-sku='S-2' data-price='88.00' data-ts='2026-12-11T08:00:00+08:00'></li>"
        "</ul>"
        "</body></html>"
    ).encode("gbk")

    json_payload = (
        b'{"product": {"id": "P-2002", "title": "Espresso", "price": "999999", "sales": "100"}, '
        b'"skus": [{"id": "S-3", "price": "45.5", "ts": 1700000000}]}'
    )

    envelopes = [
        TaskEnvelope(
            envelope_id="html-1",
            trace_id="tr-html-1",
            payload_ref=PayloadRef(scheme="oss", uri="oss://b/p1001.html"),
        ),
        TaskEnvelope(
            envelope_id="json-2",
            trace_id="tr-json-2",
            payload_ref=PayloadRef(scheme="oss", uri="oss://b/p2002.json"),
        ),
    ]

    source = MemorySource(envelopes)
    resolver = MemoryResolver(
        payloads={
            "oss://b/p1001.html": dirty_gbk_html,
            "oss://b/p2002.json": json_payload,
        }
    )
    sink = MemorySink()
    audit_sink = MemoryAuditSink()
    error_sink = MemoryErrorSink()

    async with ParseExecutor(max_workers=2) as executor:

        async def transform(raw: bytes, env: TaskEnvelope, ctx: FieldContext) -> list[BaseModel]:
            rows: list[BaseModel] = []
            if env.payload_ref.uri.endswith(".html"):
                doc = await HTMLDocument.parse_async(raw, executor=executor)
                pid = ctx.req_str("biz_id", doc.css_first_attr("#pid", "data-id"))
                p_ctx = ctx.with_record(target_table="products", biz_key=pid)
                title = (
                    p_ctx.opt_str(
                        "title",
                        doc.css_first_text("h1.title"),
                        fallbacks=[doc.css_first_text("h2.backup-title")],
                        max_len=10,
                    )
                    or ""
                )
                price = p_ctx.req_decimal("price", doc.css_first_text(".price"))
                sales = p_ctx.opt_int("sales", doc.css_first_text(".sales"), default=0) or 0
                rows.append(ProductRow(biz_id=pid, title=title, price=price, sales=sales))

                for node in doc.css("ul.skus li"):
                    sid = node.attributes.get("data-sku") or ""
                    s_ctx = ctx.with_record(target_table="skus", biz_key=sid)
                    s_price = (
                        s_ctx.opt_decimal(
                            "price",
                            node.attributes.get("data-price"),
                            default=Decimal("0"),
                        )
                        or Decimal("0")
                    )
                    s_ts = s_ctx.opt_datetime("updated_at", node.attributes.get("data-ts"))
                    rows.append(
                        SkuRow(sku_id=sid, product_id=pid, price=s_price, updated_at=s_ts)
                    )
            else:
                jdoc = await JSONDocument.parse_async(raw, executor=executor)
                pid = ctx.req_str("biz_id", jdoc.get("product.id"))
                p_ctx = ctx.with_record(target_table="products", biz_key=pid)
                title = p_ctx.req_str("title", jdoc.get("product.title"))
                price = p_ctx.req_decimal(
                    "price",
                    jdoc.get("product.price"),
                    max_val=Decimal("10000"),
                    on_overflow="clamp_and_warn",
                )
                sales = p_ctx.opt_int("sales", jdoc.get("product.sales"), default=0) or 0
                rows.append(ProductRow(biz_id=pid, title=title, price=price, sales=sales))

                for sku in jdoc.get("skus", []):
                    sid = str(sku["id"])
                    s_ctx = ctx.with_record(target_table="skus", biz_key=sid)
                    rows.append(
                        SkuRow(
                            sku_id=sid,
                            product_id=pid,
                            price=s_ctx.req_decimal("price", sku["price"]),
                            updated_at=s_ctx.opt_datetime("updated_at", sku["ts"]),
                        )
                    )
            return rows

        engine = Engine(
            source=source,
            resolver=resolver,
            sink=sink,
            audit_sink=audit_sink,
            error_sink=error_sink,
            transform=transform,
            config=EngineConfig(
                pipeline_name="dirty_e2e",
                batch_size=10,
                flush_interval_ms=20,
                install_signals=False,
            ),
        )
        await engine.run()

    assert error_sink.errors == []
    assert set(source.acked_ids) == {"html-1", "json-2"}

    products = sink.rows_by_table["products"]
    skus = sink.rows_by_table["skus"]
    assert len(products) == 2
    assert len(skus) == 3

    by_id = {p.biz_id: p for p in products if isinstance(p, ProductRow)}
    p1 = by_id["P-1001"]
    assert len(p1.title) == 10
    assert p1.price == Decimal("1299.50")
    assert p1.sales == 25000

    p2 = by_id["P-2002"]
    assert p2.price == Decimal("10000")

    sku_by_id = {s.sku_id: s for s in skus if isinstance(s, SkuRow)}
    s1 = sku_by_id["S-1"]
    assert s1.price == Decimal("0")
    assert s1.updated_at == datetime.fromtimestamp(1700000000, tz=UTC)

    field_events = [ev for ev in audit_sink.events if ev.scope == AuditScope.FIELD]
    codes = {ev.issue_code for ev in field_events}
    assert {"FALLBACK_USED", "STRING_TRUNCATED", "PARSE_FALLBACK", "VALUE_CLAMPED"} <= codes
    assert any(ev.severity == AuditSeverity.WARNING for ev in field_events)
