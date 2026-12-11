"""Lightweight asyncio HTTP probe server (/healthz, /readyz, /metrics)."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from typing import Any, cast

import orjson

from coffee_etl.observability.stats import PipelineStats


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def format_prometheus_metrics(stats: PipelineStats, *, is_ready: bool) -> str:
    """Render PipelineStats and readiness state in Prometheus text exposition format."""
    lines: list[str] = [
        "# HELP coffee_etl_app_ready Whether CoffeeApp is ready (1) or draining/stopped (0).",
        "# TYPE coffee_etl_app_ready gauge",
        f"coffee_etl_app_ready {1 if is_ready else 0}",
        "# HELP coffee_etl_fetched_total Total envelopes fetched.",
        "# TYPE coffee_etl_fetched_total counter",
        "# HELP coffee_etl_clean_success_total Total envelopes settled cleanly.",
        "# TYPE coffee_etl_clean_success_total counter",
        "# HELP coffee_etl_degraded_success_total Total envelopes settled with field warnings.",
        "# TYPE coffee_etl_degraded_success_total counter",
        "# HELP coffee_etl_filtered_total Total envelopes filtered out.",
        "# TYPE coffee_etl_filtered_total counter",
        "# HELP coffee_etl_failed_total Total envelopes failed.",
        "# TYPE coffee_etl_failed_total counter",
        "# HELP coffee_etl_table_rows_written_total Total rows written per target table.",
        "# TYPE coffee_etl_table_rows_written_total counter",
    ]

    for entry in stats.snapshot():
        p = _escape_label(entry.pipeline)
        d = _escape_label(entry.event_date.isoformat())
        labels = f'pipeline="{p}",event_date="{d}"'
        lines.append(f"coffee_etl_fetched_total{{{labels}}} {entry.fetched}")
        lines.append(f"coffee_etl_clean_success_total{{{labels}}} {entry.clean_success}")
        lines.append(f"coffee_etl_degraded_success_total{{{labels}}} {entry.degraded_success}")
        lines.append(f"coffee_etl_filtered_total{{{labels}}} {entry.filtered}")
        lines.append(f"coffee_etl_failed_total{{{labels}}} {entry.failed}")
        for table, count in sorted(entry.written_rows_by_table.items()):
            t = _escape_label(table)
            lines.append(
                f'coffee_etl_table_rows_written_total{{{labels},table="{t}"}} {count}'
            )

    return "\n".join(lines) + "\n"


_STATUS_TEXT: dict[int, str] = {
    200: "OK",
    404: "Not Found",
    405: "Method Not Allowed",
    503: "Service Unavailable",
}


class ProbeServer:
    """Minimal asyncio HTTP server exposing /healthz, /readyz, and /metrics."""

    def __init__(
        self,
        *,
        host: str = "0.0.0.0",
        port: int = 8080,
        stats: PipelineStats,
        is_ready: Callable[[], bool],
    ) -> None:
        self._host = host
        self._port = port
        self._bound_port = port
        self._stats = stats
        self._is_ready = is_ready
        self._server: asyncio.AbstractServer | None = None

    @property
    def host(self) -> str:
        return self._host

    @property
    def port(self) -> int:
        return self._bound_port

    async def start(self) -> None:
        """Start listening for HTTP probe requests."""
        if self._server is not None:
            return
        self._server = await asyncio.start_server(
            self._handle_client,
            host=self._host,
            port=self._port,
        )
        sockets = self._server.sockets
        if sockets:
            sockname = cast(tuple[Any, ...], sockets[0].getsockname())
            if len(sockname) >= 2:
                self._bound_port = int(sockname[1])

    async def stop(self) -> None:
        """Stop the probe server and close the listening socket."""
        if self._server is None:
            return
        self._server.close()
        await self._server.wait_closed()
        self._server = None

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            raw_line = await asyncio.wait_for(reader.readline(), timeout=5.0)
            if not raw_line:
                return
            request_line = raw_line.decode("ascii", errors="replace").strip()
            parts = request_line.split()
            if len(parts) < 2:
                return
            method, raw_path = parts[0].upper(), parts[1]
            path = raw_path.split("?", 1)[0]

            # Drain remaining headers up to blank line
            while True:
                header_line = await asyncio.wait_for(reader.readline(), timeout=5.0)
                if not header_line or header_line in (b"\r\n", b"\n"):
                    break

            if method != "GET":
                body = orjson.dumps({"error": "method not allowed"})
                await self._write_response(writer, 405, "application/json", body)
                return

            if path == "/healthz":
                body = orjson.dumps({"status": "ok"})
                await self._write_response(writer, 200, "application/json", body)
            elif path == "/readyz":
                ready = self._is_ready()
                status = 200 if ready else 503
                body = orjson.dumps({"status": "ready" if ready else "not_ready"})
                await self._write_response(writer, status, "application/json", body)
            elif path == "/metrics":
                text = format_prometheus_metrics(self._stats, is_ready=self._is_ready())
                await self._write_response(
                    writer,
                    200,
                    "text/plain; version=0.0.4; charset=utf-8",
                    text.encode("utf-8"),
                )
            else:
                body = orjson.dumps({"error": "not found"})
                await self._write_response(writer, 404, "application/json", body)
        except (TimeoutError, ConnectionError):
            pass
        finally:
            with contextlib.suppress(Exception):
                writer.close()
                await writer.wait_closed()

    async def _write_response(
        self,
        writer: asyncio.StreamWriter,
        status: int,
        content_type: str,
        body: bytes,
    ) -> None:
        reason = _STATUS_TEXT.get(status, "OK")
        headers = (
            f"HTTP/1.1 {status} {reason}\r\n"
            f"Content-Type: {content_type}\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n"
            "\r\n"
        ).encode("ascii")
        writer.write(headers + body)
        await writer.drain()
