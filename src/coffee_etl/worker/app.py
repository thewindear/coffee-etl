"""CoffeeApp multi-pipeline container with shared budget, stats, probes, and shutdown."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import Any

from coffee_etl.core.backpressure import ByteSemaphore
from coffee_etl.core.protocols import AuditSink, ErrorSink, PayloadResolver, Sink, TaskSource
from coffee_etl.etl.pipeline import BasePipeline
from coffee_etl.extract.executor import ParseExecutor
from coffee_etl.observability import PipelineStats, get_system_logger
from coffee_etl.worker.engine import Engine, EngineConfig
from coffee_etl.worker.health import ProbeServer
from coffee_etl.worker.shutdown import ShutdownCoordinator, ShutdownState


@dataclass
class _RegisteredTask:
    name: str
    target: Engine | BasePipeline[Any]
    source: TaskSource | None = None
    resolver: PayloadResolver | None = None
    sink: Sink | None = None
    audit_sink: AuditSink | None = None
    error_sink: ErrorSink | None = None
    config: EngineConfig | None = None
    parse_executor: ParseExecutor | None = None


class CoffeeApp:
    """Multi-source ETL worker container sharing ByteSemaphore, PipelineStats, and shutdown."""

    def __init__(
        self,
        *,
        max_memory_bytes: int = 64 * 1024 * 1024,
        drain_timeout_sec: float = 30.0,
        install_signals: bool = True,
        stats: PipelineStats | None = None,
    ) -> None:
        self._byte_sem = ByteSemaphore(max_memory_bytes)
        self._stats = stats or PipelineStats()
        self._shutdown = ShutdownCoordinator(drain_timeout=drain_timeout_sec)
        self._install_signals = install_signals
        self._tasks: dict[str, _RegisteredTask] = {}
        self._active_engines: list[Engine] = []
        self._probe_server: ProbeServer | None = None
        self._sys_log = get_system_logger("coffee_etl.worker.app")

    @property
    def task_names(self) -> tuple[str, ...]:
        return tuple(self._tasks.keys())

    @property
    def stats(self) -> PipelineStats:
        return self._stats

    @property
    def byte_semaphore(self) -> ByteSemaphore:
        return self._byte_sem

    @property
    def shutdown_coordinator(self) -> ShutdownCoordinator:
        return self._shutdown

    @property
    def probe_server(self) -> ProbeServer | None:
        return self._probe_server

    @property
    def is_ready(self) -> bool:
        return self._shutdown.state == ShutdownState.RUNNING

    def add(
        self,
        name: str,
        target: Engine | BasePipeline[Any],
        *,
        source: TaskSource | None = None,
        resolver: PayloadResolver | None = None,
        sink: Sink | None = None,
        audit_sink: AuditSink | None = None,
        error_sink: ErrorSink | None = None,
        config: EngineConfig | None = None,
        parse_executor: ParseExecutor | None = None,
    ) -> CoffeeApp:
        """Register a named Engine or BasePipeline with the application container."""
        if not name or not name.strip():
            raise ValueError("Task name must be non-empty")
        if name in self._tasks:
            raise ValueError(f"Duplicate task name: {name!r}")
        if isinstance(target, BasePipeline) and (
            source is None or resolver is None or sink is None
        ):
            raise ValueError(
                f"BasePipeline task {name!r} requires source, resolver, and sink"
            )
        self._tasks[name] = _RegisteredTask(
            name=name,
            target=target,
            source=source,
            resolver=resolver,
            sink=sink,
            audit_sink=audit_sink,
            error_sink=error_sink,
            config=config,
            parse_executor=parse_executor,
        )
        return self

    def validate_only(self, only: Sequence[str] | None) -> list[str]:
        """Validate requested task subset against registered task names."""
        if not only:
            return list(self._tasks.keys())
        unknown = [name for name in only if name not in self._tasks]
        if unknown:
            raise ValueError(
                f"Unknown task(s) in 'only': {unknown}. Registered: {list(self._tasks.keys())}"
            )
        # Preserve order without duplicates
        return list(dict.fromkeys(only))

    def _build_engine_for_task(self, reg: _RegisteredTask) -> Engine:
        if isinstance(reg.target, Engine):
            reg.target.attach_shared_resources(
                byte_semaphore=self._byte_sem,
                stats=self._stats,
                install_signals=False,
            )
            return reg.target

        assert reg.source is not None
        assert reg.resolver is not None
        assert reg.sink is not None
        cfg = reg.config or EngineConfig(
            pipeline_name=reg.name,
            cleaner_profile=reg.target.cleaner_profile,
            install_signals=False,
        )
        if cfg.install_signals:
            cfg = replace(cfg, install_signals=False)

        return Engine.from_pipeline(
            reg.target,
            source=reg.source,
            resolver=reg.resolver,
            sink=reg.sink,
            audit_sink=reg.audit_sink,
            error_sink=reg.error_sink,
            config=cfg,
            parse_executor=reg.parse_executor,
            byte_semaphore=self._byte_sem,
            stats=self._stats,
        )

    def request_shutdown(self) -> None:
        """Initiate graceful shutdown across all active engines."""
        self._shutdown.request_shutdown()
        for engine in self._active_engines:
            engine.request_shutdown()

    async def _watch_shutdown(self) -> None:
        await self._shutdown.wait_for_stop()
        for engine in self._active_engines:
            engine.request_shutdown()

    async def run(
        self,
        *,
        only: Sequence[str] | None = None,
        probe_host: str | None = None,
        probe_port: int | None = None,
    ) -> None:
        """Run registered pipelines concurrently with optional HTTP probe server."""
        selected_names = self.validate_only(only)
        if not selected_names:
            raise ValueError("No tasks registered in CoffeeApp")

        engines = [self._build_engine_for_task(self._tasks[name]) for name in selected_names]
        self._active_engines = engines

        if probe_port is not None:
            self._probe_server = ProbeServer(
                host=probe_host or "0.0.0.0",
                port=probe_port,
                stats=self._stats,
                is_ready=lambda: self.is_ready,
            )
            await self._probe_server.start()

        if self._install_signals:
            self._shutdown.install_signal_handlers()

        self._sys_log.info(
            "app_started",
            tasks=selected_names,
            probe_port=self._probe_server.port if self._probe_server else None,
        )

        watcher = asyncio.create_task(self._watch_shutdown())
        try:
            await asyncio.gather(*(engine.run() for engine in engines))
        finally:
            self._shutdown.mark_stopped()
            watcher.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await watcher
            if self._probe_server is not None:
                await self._probe_server.stop()
                self._probe_server = None
            if self._install_signals:
                self._shutdown.remove_signal_handlers()
            self._active_engines = []
            self._sys_log.info("app_stopped")
