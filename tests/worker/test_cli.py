"""Tests for coffee-etl CLI (run, audit query, audit stats)."""

from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

from typer.testing import CliRunner

from coffee_etl.adapters.audit import LocalJsonlAuditSink, LocalSqliteAuditSink
from coffee_etl.core.contracts import (
    AuditEvent,
    AuditScope,
    AuditSeverity,
    Stage,
    TableModel,
    TaskEnvelope,
)
from coffee_etl.etl.pipeline import BasePipeline
from coffee_etl.transform.context import FieldContext
from coffee_etl.worker.cli import app as cli_app

runner = CliRunner()


class CliRow(TableModel):
    __table_name__ = "cli_rows"
    value: str


class CliPipeline(BasePipeline[bytes]):
    def transform(
        self,
        doc: bytes,
        envelope: TaskEnvelope,
        ctx: FieldContext,
    ) -> CliRow:
        return CliRow(value=doc.decode())


def _make_sample_module(tmp_path: Path, marker_dir: Path) -> str:
    mod_file = tmp_path / "sample_cli_app.py"
    mod_file.write_text(
        f"""
from pathlib import Path
from coffee_etl.core.contracts import PayloadRef, TableModel, TaskEnvelope
from coffee_etl.etl.pipeline import BasePipeline
from coffee_etl.worker.app import CoffeeApp
from coffee_etl.worker.engine import EngineConfig
from coffee_etl.testing.memory import MemoryResolver, MemorySink, MemorySource
from coffee_etl.transform.context import FieldContext

class OutRow(TableModel):
    __table_name__ = "out"
    v: str

class DemoPipe(BasePipeline[bytes]):
    def __init__(self, name: str) -> None:
        self.name = name

    def transform(self, doc: bytes, envelope: TaskEnvelope, ctx: FieldContext) -> OutRow:
        marker = Path({str(marker_dir)!r})
        marker.mkdir(parents=True, exist_ok=True)
        (marker / f"{{self.name}}-{{envelope.envelope_id}}.ok").write_text(doc.decode())
        return OutRow(v=doc.decode())

def build_app() -> CoffeeApp:
    app = CoffeeApp(install_signals=False)
    e1 = TaskEnvelope(
        envelope_id="e1",
        payload_ref=PayloadRef(scheme="inline", uri="mem://1", inline_bytes=b"hello"),
    )
    e2 = TaskEnvelope(
        envelope_id="e2",
        payload_ref=PayloadRef(scheme="inline", uri="mem://2", inline_bytes=b"world"),
    )
    app.add(
        "t1",
        DemoPipe("t1"),
        source=MemorySource([e1]),
        resolver=MemoryResolver(),
        sink=MemorySink(),
        config=EngineConfig(pipeline_name="t1", flush_interval_ms=10, install_signals=False),
    )
    app.add(
        "t2",
        DemoPipe("t2"),
        source=MemorySource([e2]),
        resolver=MemoryResolver(),
        sink=MemorySink(),
        config=EngineConfig(pipeline_name="t2", flush_interval_ms=10, install_signals=False),
    )
    return app
""",
        encoding="utf-8",
    )
    return "sample_cli_app:build_app"


def test_cli_run_single_and_only_and_invalid(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    marker_dir = tmp_path / "markers"
    target = _make_sample_module(tmp_path, marker_dir)
    monkeypatch.syspath_prepend(str(tmp_path))

    # Invalid task name
    bad = runner.invoke(cli_app, ["run", target, "--only", "missing_task"])
    assert bad.exit_code == 1
    assert "Unknown task" in bad.output

    # Run only t1
    res = runner.invoke(cli_app, ["run", target, "--only", "t1"])
    assert res.exit_code == 0, res.output
    assert (marker_dir / "t1-e1.ok").is_file()
    assert not (marker_dir / "t2-e2.ok").exists()


def test_cli_run_multiprocess_workers(tmp_path: Path, monkeypatch: Any) -> None:
    marker_dir = tmp_path / "mp_markers"
    target = _make_sample_module(tmp_path, marker_dir)
    monkeypatch.syspath_prepend(str(tmp_path))

    # Ensure spawned subprocesses can import tmp_path module
    monkeypatch.setenv("PYTHONPATH", f"{tmp_path}:{sys.path[0]}")

    res = runner.invoke(cli_app, ["run", target, "--workers", "2", "--only", "t2"])
    assert res.exit_code == 0, res.output
    assert (marker_dir / "t2-e2.ok").is_file()


async def test_cli_audit_query_and_stats_sqlite_and_jsonl(tmp_path: Path) -> None:
    d1 = date(2026, 12, 11)
    events = [
        AuditEvent(
            event_date=d1,
            trace_id="t-1",
            raw_ref="r1",
            pipeline="orders",
            stage=Stage.CLEAN,
            scope=AuditScope.FIELD,
            severity=AuditSeverity.WARNING,
            issue_code="WARN_A",
            message="phone 13812345678",
            field_name="phone",
        ),
        AuditEvent(
            event_date=d1,
            trace_id="t-2",
            raw_ref="r2",
            pipeline="users",
            stage=Stage.LOAD,
            scope=AuditScope.RECORD,
            severity=AuditSeverity.ERROR,
            issue_code="ERR_B",
            message="db error",
        ),
    ]

    db_path = tmp_path / "audit.db"
    sqlite_sink = LocalSqliteAuditSink(db_path, batch_size=10)
    jsonl_dir = tmp_path / "jsonl"
    jsonl_sink = LocalJsonlAuditSink(jsonl_dir, buffer_size=10)

    for ev in events:
        await sqlite_sink.emit(ev)
        await jsonl_sink.emit(ev)
    await sqlite_sink.close()
    await jsonl_sink.close()

    # SQLite query JSON
    q_sql = runner.invoke(
        cli_app,
        ["audit", "query", str(db_path), "--pipeline", "orders", "--format", "json"],
    )
    assert q_sql.exit_code == 0, q_sql.output
    parsed_sql = json.loads(q_sql.output)
    assert len(parsed_sql) == 1
    assert parsed_sql[0]["issue_code"] == "WARN_A"

    # JSONL query text
    q_jsonl = runner.invoke(
        cli_app,
        ["audit", "query", str(jsonl_dir), "--severity", "error"],
    )
    assert q_jsonl.exit_code == 0, q_jsonl.output
    assert "ERR_B" in q_jsonl.output

    # Stats SQLite & JSONL
    s_sql = runner.invoke(cli_app, ["audit", "stats", str(db_path), "--format", "json"])
    assert s_sql.exit_code == 0, s_sql.output
    assert len(json.loads(s_sql.output)) == 2

    s_jsonl = runner.invoke(cli_app, ["audit", "stats", str(jsonl_dir)])
    assert s_jsonl.exit_code == 0, s_jsonl.output
    assert "pipeline=orders" in s_jsonl.output
    assert "pipeline=users" in s_jsonl.output
