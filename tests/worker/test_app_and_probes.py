"""Tests for CoffeeApp and ProbeServer (/healthz, /readyz, /metrics)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import httpx
import pytest

from coffee_etl.core.contracts import PayloadRef, TableModel, TaskEnvelope
from coffee_etl.etl.pipeline import BasePipeline
from coffee_etl.observability import PipelineStats
from coffee_etl.testing.memory import MemoryResolver, MemorySink, MemorySource
from coffee_etl.transform.context import FieldContext
from coffee_etl.worker.app import CoffeeApp
from coffee_etl.worker.engine import EngineConfig
from coffee_etl.worker.health import ProbeServer


class ItemModel(TableModel):
    __table_name__ = "items"
    val: int


class SimplePipeline(BasePipeline[bytes]):
    def __init__(self, pipeline_name: str, *, delay_sec: float = 0.0) -> None:
        self._pipeline_name = pipeline_name
        self._delay_sec = delay_sec

    async def transform(
        self,
        doc: bytes,
        envelope: TaskEnvelope,
        ctx: FieldContext,
    ) -> ItemModel:
        if self._delay_sec > 0:
            await asyncio.sleep(self._delay_sec)
        return ItemModel(val=int(doc.decode()))


def _env(eid: str, val: str) -> TaskEnvelope:
    raw = val.encode()
    return TaskEnvelope(
        envelope_id=eid,
        trace_id=f"tr-{eid}",
        payload_ref=PayloadRef(scheme="inline", uri=f"mem://{eid}", inline_bytes=raw),
        received_at=datetime(2026, 12, 11, 10, 0, tzinfo=UTC),
    )


async def test_coffee_app_multi_task_shared_stats_and_only_filter() -> None:
    app = CoffeeApp(max_memory_bytes=1024, install_signals=False)
    sink1 = MemorySink()
    sink2 = MemorySink()

    app.add(
        "p1",
        SimplePipeline("p1"),
        source=MemorySource([_env("1", "10"), _env("2", "20")]),
        resolver=MemoryResolver(),
        sink=sink1,
        config=EngineConfig(pipeline_name="p1", flush_interval_ms=10, install_signals=False),
    )
    app.add(
        "p2",
        SimplePipeline("p2"),
        source=MemorySource([_env("3", "30")]),
        resolver=MemoryResolver(),
        sink=sink2,
        config=EngineConfig(pipeline_name="p2", flush_interval_ms=10, install_signals=False),
    )

    with pytest.raises(ValueError, match="Unknown task"):
        await app.run(only=["p1", "nonexistent"])

    # Run only p1 first
    await app.run(only=["p1"])
    assert len(sink1.rows_by_table["items"]) == 2
    assert sink2.rows_by_table == {}

    snap = app.stats.snapshot()
    assert len(snap) == 1
    assert snap[0].pipeline == "p1"
    assert snap[0].clean_success == 2


async def test_probe_server_endpoints_and_readiness_transition() -> None:
    stats = PipelineStats()
    ready_flag = True
    server = ProbeServer(
        host="127.0.0.1",
        port=0,
        stats=stats,
        is_ready=lambda: ready_flag,
    )
    await server.start()
    try:
        base_url = f"http://127.0.0.1:{server.port}"
        async with httpx.AsyncClient(trust_env=False) as client:
            r_health = await client.get(f"{base_url}/healthz")
            assert r_health.status_code == 200
            assert r_health.json() == {"status": "ok"}

            r_ready = await client.get(f"{base_url}/readyz")
            assert r_ready.status_code == 200

            stats.record_fetched("orders", count=3)
            stats.record_clean_success("orders", written_rows_by_table={"orders_tbl": 3})

            r_metrics = await client.get(f"{base_url}/metrics")
            assert r_metrics.status_code == 200
            assert "text/plain" in r_metrics.headers["content-type"]
            body = r_metrics.text
            assert "coffee_etl_app_ready 1" in body
            assert 'coffee_etl_fetched_total{pipeline="orders"' in body
            assert 'coffee_etl_table_rows_written_total{pipeline="orders"' in body

            # Simulate draining/stopped -> /readyz returns 503, /healthz still 200
            ready_flag = False
            r_ready_503 = await client.get(f"{base_url}/readyz")
            assert r_ready_503.status_code == 503
            r_health_still_ok = await client.get(f"{base_url}/healthz")
            assert r_health_still_ok.status_code == 200

            r_404 = await client.get(f"{base_url}/unknown")
            assert r_404.status_code == 404
    finally:
        await server.stop()


async def test_coffee_app_graceful_shutdown_propagates_to_all_engines() -> None:
    app = CoffeeApp(install_signals=False)

    class InfiniteSource(MemorySource):
        def __init__(self, envelopes: list[TaskEnvelope]) -> None:
            super().__init__(envelopes)
            self._stop = asyncio.Event()

        async def fetch(self):
            for env in self._envelopes:
                yield env
            await self._stop.wait()

        async def close(self) -> None:
            self._stop.set()

    app.add(
        "slow1",
        SimplePipeline("slow1", delay_sec=0.05),
        source=InfiniteSource([_env("1", "1")]),
        resolver=MemoryResolver(),
        sink=MemorySink(),
        config=EngineConfig(pipeline_name="slow1", flush_interval_ms=10, install_signals=False),
    )
    app.add(
        "slow2",
        SimplePipeline("slow2", delay_sec=0.05),
        source=InfiniteSource([_env("2", "2")]),
        resolver=MemoryResolver(),
        sink=MemorySink(),
        config=EngineConfig(pipeline_name="slow2", flush_interval_ms=10, install_signals=False),
    )

    run_task = asyncio.create_task(app.run(probe_host="127.0.0.1", probe_port=0))
    await asyncio.sleep(0.05)
    assert app.is_ready
    assert app.probe_server is not None

    app.request_shutdown()
    assert not app.is_ready
    await asyncio.wait_for(run_task, timeout=3.0)
    assert app.probe_server is None
