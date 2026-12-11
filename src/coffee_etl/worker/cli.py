"""Typer CLI for running CoffeeApp and querying local audit stores."""

from __future__ import annotations

import asyncio
import importlib
import multiprocessing
import signal
from datetime import date
from pathlib import Path
from typing import Annotated, Any

import orjson
import typer

from coffee_etl.adapters.audit.local_jsonl import query_jsonl, stats_jsonl
from coffee_etl.adapters.audit.local_sqlite import query_sqlite, stats_sqlite
from coffee_etl.core.contracts import AuditSeverity
from coffee_etl.worker.app import CoffeeApp

app = typer.Typer(name="coffee-etl", help="Coffee ETL Engine CLI.", no_args_is_help=True)
audit_app = typer.Typer(
    name="audit",
    help="Query and summarize local audit logs.",
    no_args_is_help=True,
)
app.add_typer(audit_app, name="audit")


def load_app(target: str) -> CoffeeApp:
    """Load a CoffeeApp instance (or factory) from a 'module:attr' reference."""
    if ":" not in target:
        raise ValueError(f"Invalid target {target!r}; expected 'module:attr' format")
    module_name, attr_name = target.split(":", 1)
    if not module_name or not attr_name:
        raise ValueError(f"Invalid target {target!r}; expected 'module:attr' format")

    module = importlib.import_module(module_name)
    obj: Any = module
    for part in attr_name.split("."):
        obj = getattr(obj, part)

    if callable(obj) and not isinstance(obj, CoffeeApp):
        obj = obj()
    if not isinstance(obj, CoffeeApp):
        raise TypeError(f"Target {target!r} did not resolve to a CoffeeApp instance")
    return obj


def _worker_entry(
    target: str,
    only: list[str] | None,
    probe_host: str | None,
    probe_port: int | None,
) -> None:
    coffee_app = load_app(target)
    asyncio.run(
        coffee_app.run(
            only=only,
            probe_host=probe_host,
            probe_port=probe_port,
        )
    )


def _run_multiprocess(
    *,
    target: str,
    only: list[str] | None,
    workers: int,
    probe_host: str | None,
    probe_port: int | None,
) -> int:
    ctx = multiprocessing.get_context("spawn")
    procs: list[Any] = []

    def _forward_signal(signum: int, _frame: Any) -> None:
        for proc in procs:
            if proc.is_alive():
                proc.terminate()

    prev_sigterm = signal.getsignal(signal.SIGTERM)
    prev_sigint = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGTERM, _forward_signal)
    signal.signal(signal.SIGINT, _forward_signal)

    try:
        for idx in range(workers):
            worker_port = (
                probe_port + idx if probe_port is not None and probe_port > 0 else None
            )
            proc = ctx.Process(
                target=_worker_entry,
                args=(target, only, probe_host, worker_port),
            )
            proc.start()
            procs.append(proc)

        for proc in procs:
            proc.join()
    finally:
        signal.signal(signal.SIGTERM, prev_sigterm)
        signal.signal(signal.SIGINT, prev_sigint)

    for proc in procs:
        if proc.exitcode not in (0, None):
            return int(proc.exitcode)
    return 0


@app.command("run")
def run_command(
    target: Annotated[
        str,
        typer.Argument(help="CoffeeApp target in 'module:attr' format."),
    ],
    only: Annotated[
        list[str] | None,
        typer.Option("--only", help="Run only the specified registered task name(s)."),
    ] = None,
    workers: Annotated[
        int,
        typer.Option("--workers", min=1, help="Number of worker processes."),
    ] = 1,
    probe_host: Annotated[
        str,
        typer.Option("--probe-host", help="HTTP probe bind host."),
    ] = "0.0.0.0",
    probe_port: Annotated[
        int | None,
        typer.Option("--probe-port", help="HTTP probe bind port (disabled when omitted)."),
    ] = None,
) -> None:
    """Load and run a CoffeeApp in single-process or multi-worker mode."""
    try:
        coffee_app = load_app(target)
        coffee_app.validate_only(only)
    except Exception as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    if workers == 1:
        asyncio.run(
            coffee_app.run(
                only=only or None,
                probe_host=probe_host,
                probe_port=probe_port,
            )
        )
        return

    exit_code = _run_multiprocess(
        target=target,
        only=list(only) if only else None,
        workers=workers,
        probe_host=probe_host,
        probe_port=probe_port,
    )
    if exit_code != 0:
        raise typer.Exit(code=exit_code)


def _is_sqlite_path(path: Path) -> bool:
    if path.is_dir():
        return False
    if path.suffix.lower() in {".db", ".sqlite", ".sqlite3"}:
        return True
    if path.is_file():
        with path.open("rb") as fh:
            header = fh.read(16)
        return header.startswith(b"SQLite format 3")
    return False


def _parse_date(value: str | None) -> date | None:
    if value is None:
        return None
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise typer.BadParameter(f"Invalid ISO date: {value!r}") from exc


@audit_app.command("query")
def audit_query(
    path: Annotated[
        Path,
        typer.Argument(help="Path to SQLite DB file or JSONL file/directory."),
    ],
    event_date: Annotated[
        str | None,
        typer.Option("--date", help="Filter by YYYY-MM-DD."),
    ] = None,
    pipeline: Annotated[
        str | None,
        typer.Option("--pipeline", help="Filter by pipeline name."),
    ] = None,
    severity: Annotated[
        AuditSeverity | None,
        typer.Option("--severity", help="Filter by severity."),
    ] = None,
    issue_code: Annotated[
        str | None,
        typer.Option("--issue-code", help="Filter by issue code."),
    ] = None,
    trace_id: Annotated[
        str | None,
        typer.Option("--trace-id", help="Filter by trace_id."),
    ] = None,
    limit: Annotated[
        int,
        typer.Option("--limit", min=1, help="Maximum records to return."),
    ] = 100,
    output_format: Annotated[
        str,
        typer.Option("--format", help="Output format: text or json."),
    ] = "text",
) -> None:
    """Query audit events from a local SQLite or JSONL audit store."""
    if not path.exists():
        typer.echo(f"Error: path does not exist: {path}", err=True)
        raise typer.Exit(code=1)

    parsed_date = _parse_date(event_date)
    if _is_sqlite_path(path):
        events = query_sqlite(
            path,
            event_date=parsed_date,
            pipeline=pipeline,
            severity=severity,
            issue_code=issue_code,
            trace_id=trace_id,
            limit=limit,
        )
    else:
        events = query_jsonl(
            path,
            event_date=parsed_date,
            pipeline=pipeline,
            severity=severity,
            issue_code=issue_code,
            trace_id=trace_id,
            limit=limit,
        )

    if output_format.lower() == "json":
        payload = [ev.model_dump(mode="json") for ev in events]
        typer.echo(orjson.dumps(payload, option=orjson.OPT_INDENT_2).decode("utf-8"))
        return

    if not events:
        typer.echo("No matching audit events.")
        return

    for ev in events:
        typer.echo(
            f"[{ev.event_date.isoformat()}] {ev.severity.value.upper()} "
            f"pipeline={ev.pipeline} stage={ev.stage.value} "
            f"code={ev.issue_code} trace={ev.trace_id} msg={ev.message}"
        )


@audit_app.command("stats")
def audit_stats(
    path: Annotated[
        Path,
        typer.Argument(help="Path to SQLite DB file or JSONL file/directory."),
    ],
    event_date: Annotated[
        str | None,
        typer.Option("--date", help="Filter by YYYY-MM-DD."),
    ] = None,
    pipeline: Annotated[
        str | None,
        typer.Option("--pipeline", help="Filter by pipeline name."),
    ] = None,
    output_format: Annotated[
        str,
        typer.Option("--format", help="Output format: text or json."),
    ] = "text",
) -> None:
    """Aggregate audit event counts by date, pipeline, and severity."""
    if not path.exists():
        typer.echo(f"Error: path does not exist: {path}", err=True)
        raise typer.Exit(code=1)

    parsed_date = _parse_date(event_date)
    if _is_sqlite_path(path):
        rows = stats_sqlite(path, event_date=parsed_date, pipeline=pipeline)
    else:
        rows = stats_jsonl(path, event_date=parsed_date, pipeline=pipeline)

    if output_format.lower() == "json":
        typer.echo(orjson.dumps(rows, option=orjson.OPT_INDENT_2).decode("utf-8"))
        return

    if not rows:
        typer.echo("No audit statistics found.")
        return

    for row in rows:
        typer.echo(
            f"{row['event_date']} | pipeline={row['pipeline']} "
            f"| severity={row['severity']} | count={row['count']}"
        )


def main() -> None:
    """Entrypoint for the coffee-etl console script."""
    app()
