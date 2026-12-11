"""Unit and integration tests for pure ETL PipelineRunner (async, sync, and embedded)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import BaseModel

import coffee_etl
from coffee_etl import (
    AuditScope,
    AuditSeverity,
    BasePipeline,
    CompositeResolver,
    FieldContext,
    HTMLDocument,
    InlineResolver,
    JSONDocument,
    LocalJsonlAuditSink,
    LocalSqliteAuditSink,
    ParseExecutor,
    PayloadRef,
    PermanentError,
    PipelineRunner,
    PipelineStats,
    Stage,
    StructlogAuditSink,
    SuccessLogMode,
    TableModel,
    TaskEnvelope,
    TransientError,
)
from coffee_etl.testing import MemoryAuditSink, MemoryResolver, MemorySink


class ProductOut(TableModel):
    __table_name__ = "products"
    biz_id: str
    price: Decimal


class SkuOut(TableModel):
    __table_name__ = "skus"
    sku_id: str
    product_id: str


class ProductHTMLPipeline(BasePipeline[HTMLDocument]):
    name = "product_html"
    document_type = HTMLDocument

    def pre_validate(self, doc: HTMLDocument, envelope: TaskEnvelope) -> bool:
        return "blocked" not in doc.text().lower()

    def transform(
        self,
        doc: HTMLDocument,
        envelope: TaskEnvelope,
        ctx: FieldContext,
    ) -> Iterator[BaseModel]:
        pid = ctx.req_str("biz_id", doc.css_first_attr("#pid", "data-id"))
        p_ctx = ctx.with_record(target_table="products", biz_key=pid)
        price = p_ctx.req_decimal("price", doc.css_first_text(".price"))
        yield ProductOut(biz_id=pid, price=price)

        for node in doc.css(".sku"):
            sid = node.attributes.get("data-id") or ""
            yield SkuOut(sku_id=sid, product_id=pid)

    def post_validate(self, row: BaseModel, envelope: TaskEnvelope) -> bool:
        if isinstance(row, SkuOut):
            return row.sku_id != "SKIP"
        return True


class ProductJSONPipeline(BasePipeline[JSONDocument]):
    name = "product_json"
    document_type = JSONDocument

    def transform(
        self,
        doc: JSONDocument,
        envelope: TaskEnvelope,
        ctx: FieldContext,
    ) -> ProductOut:
        pid = ctx.req_str("biz_id", doc.get("id"))
        price = ctx.opt_decimal("price", doc.get("price"), default=Decimal("0")) or Decimal("0")
        return ProductOut(biz_id=pid, price=price)


class AsyncHookPipeline(BasePipeline[JSONDocument]):
    name = "async_hook"
    document_type = JSONDocument

    async def transform(
        self,
        doc: JSONDocument,
        envelope: TaskEnvelope,
        ctx: FieldContext,
    ) -> ProductOut:
        await asyncio.sleep(0)
        pid = ctx.req_str("biz_id", doc.get("id"))
        return ProductOut(biz_id=pid, price=Decimal("10"))


def test_top_level_exports_exclude_worker_runtime() -> None:
    for worker_symbol in (
        "Engine",
        "EngineConfig",
        "CoffeeApp",
        "ProbeServer",
        "ShutdownCoordinator",
        "ShutdownState",
        "format_prometheus_metrics",
    ):
        assert worker_symbol not in coffee_etl.__all__
        assert not hasattr(coffee_etl, worker_symbol)

    for etl_symbol in ("BasePipeline", "PipelineRunner", "ProcessResult", "RetryPolicy"):
        assert etl_symbol in coffee_etl.__all__


async def test_runner_async_inputs_resolver_and_executor(tmp_path: Path) -> None:
    html_gbk = (
        "<html><head><meta charset='gbk'></head><body>"
        "<div id='pid' data-id='P100'></div>"
        "<span class='price'>￥2,500</span>"
        "<i class='sku' data-id='S1'></i>"
        "<i class='sku' data-id='SKIP'></i>"
        "</body></html>"
    ).encode("gbk")
    html_file = tmp_path / "item.html"
    html_file.write_bytes(html_gbk)

    audit_sink = MemoryAuditSink()
    stats = PipelineStats()
    async with PipelineRunner(
        ProductHTMLPipeline(),
        audit_sink=audit_sink,
        parse_executor=ParseExecutor(max_workers=2),
        stats=stats,
        success_log_mode=SuccessLogMode.ALL,
    ) as runner:
        # 1. bytes input
        r_bytes = await runner.process(html_gbk, trace_id="trace-bytes")
        assert r_bytes.ok is True
        assert r_bytes.total_rows == 2
        assert len(r_bytes.rows_by_table["products"]) == 1
        assert len(r_bytes.rows_by_table["skus"]) == 1
        assert r_bytes.envelope.trace_id == "trace-bytes"

        # 2. Path input (resolved via default FileResolver)
        r_path = await runner.process(html_file, trace_id="trace-path")
        assert r_path.ok is True
        assert r_path.total_rows == 2

        # 3. pre_validate filtered
        r_filtered = await runner.process("<html><body>BLOCKED page</body></html>")
        assert r_filtered.ok is True
        assert r_filtered.filtered is True
        assert r_filtered.rows_by_table == {}

    snap = {s.pipeline: s for s in stats.snapshot()}["product_html"]
    assert snap.fetched == 3
    assert snap.clean_success == 2
    assert snap.filtered == 1
    assert any(ev.issue_code == "PIPELINE_SUCCESS" for ev in audit_sink.events)


async def test_runner_async_with_custom_resolver_and_optional_direct_sink() -> None:
    custom_resolver = CompositeResolver(
        {
            "inline": InlineResolver(),
            "mem": MemoryResolver(payloads={"mem://p1": b'{"id": "P1", "price": "bad"}'}),
        }
    )
    direct_sink = MemorySink()
    audit_sink = MemoryAuditSink()

    async with PipelineRunner(
        ProductJSONPipeline(),
        resolver=custom_resolver,
        sink=direct_sink,
        audit_sink=audit_sink,
    ) as runner:
        ref = PayloadRef(scheme="mem", uri="mem://p1")
        res = await runner.process(ref, envelope_id="env-1", trace_id="tr-1")

    assert res.ok is True
    assert res.has_warnings is True
    assert res.written_rows_by_table == {"products": 1}
    assert len(direct_sink.rows_by_table["products"]) == 1
    assert any(
        ev.scope == AuditScope.FIELD and ev.severity == AuditSeverity.WARNING
        for ev in audit_sink.events
    )


async def test_runner_async_retries_transient_and_handles_permanent_errors() -> None:
    resolver = MemoryResolver(
        payloads={"mem://flaky": b'{"id": "OK", "price": "12.5"}'},
        faults={
            "mem://flaky": [TransientError("temporary timeout", stage=Stage.FETCH)],
            "mem://always-fail": [
                TransientError("t1", stage=Stage.FETCH),
                TransientError("t2", stage=Stage.FETCH),
                TransientError("t3", stage=Stage.FETCH),
            ],
        },
    )
    audit_sink = MemoryAuditSink()
    runner = ProductJSONPipeline().as_runner(
        resolver=resolver,
        audit_sink=audit_sink,
    )

    ok_res = await runner.process(PayloadRef(scheme="mem", uri="mem://flaky"))
    assert ok_res.ok is True
    assert ok_res.total_rows == 1

    fail_res = await runner.process(PayloadRef(scheme="mem", uri="mem://always-fail"))
    assert fail_res.ok is False
    assert isinstance(fail_res.error, PermanentError)
    assert fail_res.error_stage == Stage.FETCH
    assert any(ev.scope == AuditScope.RECORD for ev in fail_res.audit_events)

    with pytest.raises(PermanentError):
        await runner.process(b"{bad json", raise_on_error=True)


async def test_runner_process_many_preserves_order_under_concurrency() -> None:
    items = [f'{{"id": "P{i}", "price": "{i * 10}"}}' for i in range(15)]
    async with PipelineRunner(ProductJSONPipeline()) as runner:
        results = await runner.process_many(items, concurrency=4)

    assert len(results) == 15
    extracted_ids: list[str] = [
        res.rows_by_table["products"][0].biz_id  # type: ignore[attr-defined]
        for res in results
    ]
    assert extracted_ids == [f"P{i}" for i in range(15)]


async def test_scheduler_style_concurrent_handler_simulation() -> None:
    """Simulate coffee-scheduler WorkerApp invoking shared PipelineRunner concurrently."""
    audit_sink = MemoryAuditSink()
    direct_sink = MemorySink()

    async with PipelineRunner(
        ProductJSONPipeline(),
        sink=direct_sink,
        audit_sink=audit_sink,
        parse_executor=ParseExecutor(max_workers=4),
    ) as runner:

        async def handle_scheduler_task(task_id: str, trace_id: str, raw: bytes) -> dict[str, int]:
            res = await runner.process(raw, envelope_id=task_id, trace_id=trace_id)
            if res.error is not None:
                raise res.error
            return res.written_rows_by_table

        outcomes = await asyncio.gather(
            handle_scheduler_task("t1", "tr1", b'{"id": "A1", "price": "19.9"}'),
            handle_scheduler_task("t2", "tr2", b'{"id": "A2", "price": "29.9"}'),
            handle_scheduler_task("t3", "tr3", b'{"price": "9.9"}'),  # missing req id
            return_exceptions=True,
        )

    assert outcomes[0] == {"products": 1}
    assert outcomes[1] == {"products": 1}
    assert isinstance(outcomes[2], PermanentError)
    assert len(direct_sink.rows_by_table["products"]) == 2


def test_runner_process_sync_zero_loop_and_audit_sinks(tmp_path: Path) -> None:
    jsonl_dir = tmp_path / "jsonl_audit"
    jsonl_sink = LocalJsonlAuditSink(jsonl_dir)
    mem_audit = MemoryAuditSink()

    html_file = tmp_path / "sync.html"
    html_file.write_text(
        "<div id='pid' data-id='S100'></div><span class='price'>99.5</span>",
        encoding="utf-8",
    )

    res_html = ProductHTMLPipeline().as_runner(
        audit_sink=jsonl_sink,
        success_log_mode=SuccessLogMode.ALL,
    ).process_sync(
        html_file,
        trace_id="sync-trace",
    )
    assert res_html.ok is True
    assert len(res_html.rows_by_table["products"]) == 1
    assert len(list(jsonl_dir.glob("audit-*.jsonl"))) == 1

    res_json = ProductJSONPipeline().process_sync(
        '{"id": "J9", "price": "bad"}',
        audit_sink=mem_audit,
    )
    assert res_json.ok is True
    assert res_json.has_warnings is True
    assert len(mem_audit.events) == 1

    # StructlogAuditSink also supports emit_sync()
    res_structlog = ProductJSONPipeline().process_sync(
        '{"id": "J10", "price": "15"}',
        audit_sink=StructlogAuditSink(),
    )
    assert res_structlog.ok is True


def test_runner_process_sync_rejects_async_components(tmp_path: Path) -> None:
    # 1. Async Sink
    with pytest.raises(TypeError, match="Sink"):
        PipelineRunner(ProductJSONPipeline(), sink=MemorySink()).process_sync('{"id": "1"}')

    # 2. Custom async PayloadResolver
    with pytest.raises(TypeError, match="PayloadResolver"):
        PipelineRunner(ProductJSONPipeline(), resolver=MemoryResolver()).process_sync(
            '{"id": "1"}'
        )

    # 3. AuditSink without emit_sync
    sqlite_sink = LocalSqliteAuditSink(tmp_path / "audit.db")
    with pytest.raises(TypeError, match="synchronous emission"):
        PipelineRunner(ProductJSONPipeline(), audit_sink=sqlite_sink).process_sync('{"id": "1"}')

    # 4. Unsupported URI scheme
    with pytest.raises(TypeError, match="only supports 'inline' and 'file'"):
        PipelineRunner(ProductJSONPipeline()).process_sync(
            PayloadRef(scheme="oss", uri="oss://bucket/key.json")
        )

    # 5. Async pipeline hook
    with pytest.raises(TypeError, match="Async transform hook"):
        AsyncHookPipeline().process_sync('{"id": "1"}')


async def test_runner_raw_async_generator_transform() -> None:
    async def gen_transform(
        raw: bytes,
        env: TaskEnvelope,
        ctx: FieldContext,
    ) -> AsyncIterator[BaseModel]:
        await asyncio.sleep(0)
        yield ProductOut(biz_id=ctx.req_str("id", raw.decode()), price=Decimal("1"))

    runner = PipelineRunner(transform=gen_transform)
    res = await runner.process(b"G1")
    assert res.ok is True
    assert len(res.rows_by_table["products"]) == 1
