"""End-to-end test: CoffeeApp + BasePipelines + LocalSqliteAuditSink + ProbeServer + CLI."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path

import httpx
from typer.testing import CliRunner

from coffee_etl import (
    BasePipeline,
    FieldContext,
    JSONDocument,
    LocalSqliteAuditSink,
    PayloadRef,
    SuccessLogMode,
    TableModel,
    TaskEnvelope,
)
from coffee_etl.testing.memory import MemoryResolver, MemorySink, MemorySource
from coffee_etl.worker import CoffeeApp, EngineConfig
from coffee_etl.worker.cli import app as cli_app


class OrderOut(TableModel):
    __table_name__ = "orders"
    order_id: int
    amount: int


class UserOut(TableModel):
    __table_name__ = "users"
    user_id: int


class OrdersPipeline(BasePipeline[JSONDocument]):
    name = "orders"
    document_type = JSONDocument

    def pre_validate(self, doc: JSONDocument, envelope: TaskEnvelope) -> bool:
        return bool(doc.get("active", True))

    def transform(
        self,
        doc: JSONDocument,
        envelope: TaskEnvelope,
        ctx: FieldContext,
    ) -> OrderOut:
        order_id = ctx.req_int("order_id", doc.get("order_id"))
        amount = ctx.opt_int("amount", doc.get("amount"), default=0) or 0
        return OrderOut(order_id=order_id, amount=amount)


class UsersPipeline(BasePipeline[JSONDocument]):
    name = "users"
    document_type = JSONDocument

    def transform(
        self,
        doc: JSONDocument,
        envelope: TaskEnvelope,
        ctx: FieldContext,
    ) -> UserOut:
        uid = ctx.req_int("user_id", doc.get("user_id"))
        return UserOut(user_id=uid)


def _json_env(eid: str, payload: dict[str, object]) -> TaskEnvelope:
    raw = json.dumps(payload).encode("utf-8")
    return TaskEnvelope(
        envelope_id=eid,
        trace_id=f"trace-{eid}",
        payload_ref=PayloadRef(
            scheme="inline",
            uri=f"mem://{eid}",
            inline_bytes=raw,
            size_bytes=len(raw),
        ),
        received_at=datetime(2026, 12, 11, 14, 0, tzinfo=UTC),
    )


async def test_e2e_coffee_app_probes_sqlite_audit_and_cli(tmp_path: Path) -> None:
    db_path = tmp_path / "e2e_audit.db"
    audit_sink = LocalSqliteAuditSink(db_path, batch_size=2)
    orders_sink = MemorySink()
    users_sink = MemorySink()

    class SlowOrdersSource(MemorySource):
        async def fetch(self):
            for env in self._envelopes:
                yield env
            await asyncio.sleep(0.15)

    orders_source = SlowOrdersSource(
        [
            _json_env("o1", {"order_id": 101, "amount": 50}),
            _json_env("o2", {"order_id": 102, "amount": "bad_amt"}),
            _json_env("o3", {"order_id": 103, "active": False}),
        ]
    )
    users_source = MemorySource([_json_env("u1", {"user_id": 1})])

    app = CoffeeApp(max_memory_bytes=1024 * 1024, install_signals=False)
    app.add(
        "orders",
        OrdersPipeline(),
        source=orders_source,
        resolver=MemoryResolver(),
        sink=orders_sink,
        audit_sink=audit_sink,
        config=EngineConfig(
            pipeline_name="orders",
            batch_size=10,
            flush_interval_ms=10,
            install_signals=False,
            success_log_mode=SuccessLogMode.ALL,
        ),
    )
    app.add(
        "users",
        UsersPipeline(),
        source=users_source,
        resolver=MemoryResolver(),
        sink=users_sink,
        audit_sink=audit_sink,
        config=EngineConfig(
            pipeline_name="users",
            batch_size=10,
            flush_interval_ms=10,
            install_signals=False,
            success_log_mode=SuccessLogMode.ALL,
        ),
    )

    run_task = asyncio.create_task(app.run(probe_host="127.0.0.1", probe_port=0))
    for _ in range(50):
        if app.probe_server is not None:
            break
        await asyncio.sleep(0.01)  # noqa: ASYNC110
    assert app.probe_server is not None

    base_url = f"http://127.0.0.1:{app.probe_server.port}"
    async with httpx.AsyncClient(trust_env=False) as client:
        r_health = await client.get(f"{base_url}/healthz")
        assert r_health.status_code == 200

        r_ready = await client.get(f"{base_url}/readyz")
        assert r_ready.status_code == 200

        await run_task

    # Verify stats
    snap = {s.pipeline: s for s in app.stats.snapshot()}
    assert snap["orders"].fetched == 3
    assert snap["orders"].clean_success == 1
    assert snap["orders"].degraded_success == 1
    assert snap["orders"].filtered == 1
    assert snap["orders"].written_rows_by_table == {"orders": 2}
    assert snap["users"].clean_success == 1
    assert snap["users"].written_rows_by_table == {"users": 1}

    # Verify CLI audit query and stats against the persisted SQLite DB
    runner = CliRunner()
    q_res = runner.invoke(
        cli_app,
        ["audit", "query", str(db_path), "--pipeline", "orders", "--format", "json"],
    )
    assert q_res.exit_code == 0, q_res.output
    order_events = json.loads(q_res.output)
    # 1 field warning on o2 + 2 PIPELINE_SUCCESS events (o1, o2)
    assert len(order_events) == 3

    s_res = runner.invoke(cli_app, ["audit", "stats", str(db_path), "--format", "json"])
    assert s_res.exit_code == 0, s_res.output
    stats_rows = json.loads(s_res.output)
    assert any(r["pipeline"] == "orders" and r["severity"] == "warning" for r in stats_rows)
    assert any(r["pipeline"] == "users" and r["severity"] == "info" for r in stats_rows)
