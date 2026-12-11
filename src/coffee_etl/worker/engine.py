"""Worker ETL runtime orchestrator composing PipelineRunner with micro-batching and Ack."""

from __future__ import annotations

import asyncio
import contextlib
import random
from dataclasses import dataclass, field, replace
from typing import Any

from pydantic import BaseModel

from coffee_etl.core.backpressure import ByteSemaphore
from coffee_etl.core.contracts import (
    AuditEvent,
    AuditScope,
    AuditSeverity,
    Stage,
    TaskEnvelope,
    resolve_table_name,
)
from coffee_etl.core.exceptions import BatchPartialFailureError
from coffee_etl.core.protocols import (
    AuditSink,
    ErrorSink,
    PayloadResolver,
    Sink,
    TaskSource,
)
from coffee_etl.etl.pipeline import BasePipeline
from coffee_etl.etl.runner import (
    PipelineRunner,
    PostValidateFn,
    PreValidateFn,
    RetryPolicy,
    TransformFn,
)
from coffee_etl.extract.executor import ParseExecutor
from coffee_etl.observability import PipelineStats, SuccessLogMode, get_system_logger
from coffee_etl.transform.cleaners import DEFAULT_CLEANER_PROFILE, CleanerProfile
from coffee_etl.worker.shutdown import ShutdownCoordinator


@dataclass(frozen=True)
class EngineConfig:
    """Runtime configuration for a single ETL worker engine."""

    pipeline_name: str = "default"
    max_memory_bytes: int = 64 * 1024 * 1024
    batch_size: int = 500
    flush_interval_ms: int = 500
    drain_timeout_sec: float = 30.0
    max_concurrency: int = 128
    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)
    install_signals: bool = True
    cleaner_profile: CleanerProfile = field(default_factory=lambda: DEFAULT_CLEANER_PROFILE)
    success_log_mode: SuccessLogMode = SuccessLogMode.OFF
    success_sample_rate: float = 0.01

    def __post_init__(self) -> None:
        if not 0.0 <= self.success_sample_rate <= 1.0:
            raise ValueError("success_sample_rate must be between 0.0 and 1.0")


@dataclass
class _EnvelopeTracker:
    """Tracks Fan-out row completion across multiple table batches for a single envelope."""

    envelope: TaskEnvelope
    pending_rows: int = 0
    error_sink_failed: bool = False
    settled: bool = False
    had_field_warning: bool = False
    had_failure: bool = False
    is_filtered: bool = False
    written_rows_by_table: dict[str, int] = field(default_factory=lambda: dict[str, int]())
    stats_settled: bool = False


class Engine:
    """5-stage async Worker orchestrator composing PipelineRunner with micro-batch Load & Ack."""

    def __init__(
        self,
        *,
        source: TaskSource,
        resolver: PayloadResolver,
        sink: Sink,
        pipeline: BasePipeline[Any] | None = None,
        transform: TransformFn | None = None,
        pre_validate: PreValidateFn | None = None,
        post_validate: PostValidateFn | None = None,
        audit_sink: AuditSink | None = None,
        error_sink: ErrorSink | None = None,
        config: EngineConfig | None = None,
        parse_executor: ParseExecutor | None = None,
        byte_semaphore: ByteSemaphore | None = None,
        stats: PipelineStats | None = None,
        success_rng: random.Random | None = None,
    ) -> None:
        self._source = source
        self._resolver = resolver
        self._sink = sink
        self._audit_sink = audit_sink
        self._error_sink = error_sink
        self._config = config or EngineConfig()

        self._runner = PipelineRunner(
            pipeline=pipeline,
            transform=transform,
            pre_validate=pre_validate,
            post_validate=post_validate,
            pipeline_name=self._config.pipeline_name,
            cleaner_profile=self._config.cleaner_profile,
            resolver=resolver,
            sink=None,
            audit_sink=audit_sink,
            parse_executor=parse_executor,
            retry_policy=self._config.retry_policy,
            record_stats=False,
        )

        self._byte_sem = byte_semaphore or ByteSemaphore(self._config.max_memory_bytes)
        self._stats = stats or PipelineStats()
        self._success_rng = success_rng or random.Random()
        self._sys_log = get_system_logger(
            "coffee_etl.worker.engine",
            pipeline=self._config.pipeline_name,
        )
        self._concurrency_sem = asyncio.Semaphore(self._config.max_concurrency)
        self._shutdown = ShutdownCoordinator(drain_timeout=self._config.drain_timeout_sec)

        self._buffers: dict[str, list[tuple[BaseModel, _EnvelopeTracker]]] = {}
        self._table_locks: dict[str, asyncio.Lock] = {}
        self._buffer_guard = asyncio.Lock()
        self._ack_lock = asyncio.Lock()
        self._inflight_tasks: set[asyncio.Task[None]] = set()
        self._inflight_idle = asyncio.Event()
        self._inflight_idle.set()

    @classmethod
    def from_pipeline(
        cls,
        pipeline: BasePipeline[Any],
        *,
        source: TaskSource,
        resolver: PayloadResolver,
        sink: Sink,
        audit_sink: AuditSink | None = None,
        error_sink: ErrorSink | None = None,
        config: EngineConfig | None = None,
        parse_executor: ParseExecutor | None = None,
        byte_semaphore: ByteSemaphore | None = None,
        stats: PipelineStats | None = None,
    ) -> Engine:
        """Assemble a ready-to-run Worker Engine from a pure ETL BasePipeline."""
        effective_config = config or EngineConfig(
            pipeline_name=pipeline.name,
            cleaner_profile=pipeline.cleaner_profile,
        )
        return cls(
            source=source,
            resolver=resolver,
            sink=sink,
            pipeline=pipeline,
            audit_sink=audit_sink,
            error_sink=error_sink,
            config=effective_config,
            parse_executor=parse_executor,
            byte_semaphore=byte_semaphore,
            stats=stats,
        )

    @property
    def shutdown_coordinator(self) -> ShutdownCoordinator:
        return self._shutdown

    @property
    def stats(self) -> PipelineStats:
        return self._stats

    @property
    def byte_semaphore(self) -> ByteSemaphore:
        return self._byte_sem

    def attach_shared_resources(
        self,
        *,
        byte_semaphore: ByteSemaphore | None = None,
        stats: PipelineStats | None = None,
        install_signals: bool | None = None,
    ) -> None:
        """Bind shared runtime resources (used by CoffeeApp container)."""
        if byte_semaphore is not None:
            self._byte_sem = byte_semaphore
        if stats is not None:
            self._stats = stats
        if install_signals is not None:
            self._config = replace(self._config, install_signals=install_signals)

    def request_shutdown(self) -> None:
        """Trigger graceful shutdown from external code."""
        self._shutdown.request_shutdown()

    async def run(self) -> None:
        """Run the ETL worker until source exhaustion or graceful shutdown."""
        if self._config.install_signals:
            self._shutdown.install_signal_handlers()

        self._sys_log.info(
            "engine_started",
            batch_size=self._config.batch_size,
            max_concurrency=self._config.max_concurrency,
        )

        flush_task = asyncio.create_task(self._periodic_flush_loop())
        fetch_task = asyncio.create_task(self._fetch_loop())
        stop_wait_task = asyncio.create_task(self._shutdown.wait_for_stop())

        try:
            done, _ = await asyncio.wait(
                {fetch_task, stop_wait_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stop_wait_task in done and not fetch_task.done():
                fetch_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await fetch_task
            elif fetch_task in done:
                await fetch_task
        finally:
            if not stop_wait_task.done():
                stop_wait_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await stop_wait_task

            self._sys_log.info("engine_draining")
            await self._shutdown.drain(
                self._wait_inflight_idle,
                on_timeout=self._cancel_inflight_on_timeout,
            )
            self._shutdown.enter_flushing()

            flush_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await flush_task

            await self._flush_all_buffers()
            await self._flush_and_close_components()
            self._shutdown.mark_stopped()
            self._sys_log.info("engine_stopped")
            if self._config.install_signals:
                self._shutdown.remove_signal_handlers()

    async def _fetch_loop(self) -> None:
        async for envelope in self._source.fetch():
            if self._shutdown.is_stopping:
                break
            await self._concurrency_sem.acquire()
            if self._shutdown.is_stopping:
                self._concurrency_sem.release()
                break

            task = asyncio.create_task(self._process_envelope_guarded(envelope))
            self._inflight_tasks.add(task)
            self._inflight_idle.clear()
            task.add_done_callback(self._on_task_done)

    def _on_task_done(self, task: asyncio.Task[None]) -> None:
        self._inflight_tasks.discard(task)
        self._concurrency_sem.release()
        if not self._inflight_tasks:
            self._inflight_idle.set()

    async def _wait_inflight_idle(self) -> None:
        await self._inflight_idle.wait()

    async def _cancel_inflight_on_timeout(self) -> None:
        for task in list(self._inflight_tasks):
            task.cancel()
        if self._inflight_tasks:
            await asyncio.gather(*self._inflight_tasks, return_exceptions=True)
        await self._emit_audit(
            AuditEvent(
                trace_id="shutdown",
                raw_ref="runtime://shutdown",
                pipeline=self._config.pipeline_name,
                stage=Stage.LOAD,
                scope=AuditScope.RECORD,
                severity=AuditSeverity.WARNING,
                issue_code="DRAIN_TIMEOUT",
                message=(
                    f"Drain timed out after {self._config.drain_timeout_sec}s; "
                    "cancelled remaining in-flight tasks"
                ),
            )
        )

    async def _process_envelope_guarded(self, envelope: TaskEnvelope) -> None:
        tracker = _EnvelopeTracker(envelope=envelope)
        async with self._byte_sem.claim(envelope.estimated_size_bytes):
            await self._process_envelope(tracker)

    async def _process_envelope(self, tracker: _EnvelopeTracker) -> None:
        envelope = tracker.envelope
        self._stats.record_fetched(self._config.pipeline_name, envelope.received_at.date())

        # Stages 1-4 delegated to pure-ETL PipelineRunner
        res = await self._runner.process(envelope)
        if any(
            ev.scope == AuditScope.FIELD
            and ev.severity in {AuditSeverity.WARNING, AuditSeverity.ERROR}
            for ev in res.audit_events
        ):
            tracker.had_field_warning = True

        if res.error is not None:
            await self._handle_envelope_failure(
                tracker,
                res.error_stage or Stage.MAP,
                res.error,
                emit_audit=False,
            )
            return

        if res.filtered:
            tracker.is_filtered = True
            await self._try_ack(tracker)
            return

        models = [row for rows in res.rows_by_table.values() for row in rows]
        if not models:
            tracker.is_filtered = True
            await self._try_ack(tracker)
            return

        # Stage 5: LOAD (Fan-out routing into table micro-batches)
        await self._enqueue_models(models, tracker)

    async def _enqueue_models(
        self,
        models: list[BaseModel],
        tracker: _EnvelopeTracker,
    ) -> None:
        grouped: dict[str, list[tuple[BaseModel, _EnvelopeTracker]]] = {}
        for model in models:
            table = resolve_table_name(model)
            grouped.setdefault(table, []).append((model, tracker))

        tables_to_flush: list[str] = []
        async with self._buffer_guard:
            tracker.pending_rows += len(models)
            for table, items in grouped.items():
                buf = self._buffers.setdefault(table, [])
                buf.extend(items)
                if len(buf) >= self._config.batch_size:
                    tables_to_flush.append(table)

        for table in tables_to_flush:
            await self._flush_table(table)

    async def _periodic_flush_loop(self) -> None:
        interval_sec = max(self._config.flush_interval_ms / 1000.0, 0.005)
        while True:
            await asyncio.sleep(interval_sec)
            await self._flush_all_buffers()

    async def _flush_all_buffers(self) -> None:
        async with self._buffer_guard:
            tables = [table for table, buf in self._buffers.items() if buf]
        for table in tables:
            await self._flush_table(table)

    async def _flush_table(self, table: str) -> None:
        lock = self._table_locks.setdefault(table, asyncio.Lock())
        async with lock:
            while True:
                async with self._buffer_guard:
                    buf = self._buffers.get(table)
                    if not buf:
                        return
                    chunk = buf[: self._config.batch_size]
                    del buf[: self._config.batch_size]

                rows = [row for row, _ in chunk]
                trackers = [tracker for _, tracker in chunk]
                try:
                    await self._runner.run_with_retry(
                        lambda rows=rows: self._sink.write_batch(table, rows),
                        stage=Stage.LOAD,
                    )
                except Exception as exc:
                    await self._handle_batch_failure(table, trackers, exc)
                else:
                    await self._complete_trackers(table, trackers)

    async def _complete_trackers(self, table: str, trackers: list[_EnvelopeTracker]) -> None:
        for tracker in trackers:
            tracker.written_rows_by_table[table] = tracker.written_rows_by_table.get(table, 0) + 1
            tracker.pending_rows = max(0, tracker.pending_rows - 1)
            if tracker.pending_rows == 0:
                await self._try_ack(tracker)

    async def _handle_batch_failure(
        self,
        table: str,
        trackers: list[_EnvelopeTracker],
        exc: Exception,
    ) -> None:
        if isinstance(exc, BatchPartialFailureError):
            good_trackers: list[_EnvelopeTracker] = []
            bad_items: list[tuple[_EnvelopeTracker, Exception]] = []
            for idx, tracker in enumerate(trackers):
                row_exc = exc.failed_indices.get(idx)
                if row_exc is None:
                    good_trackers.append(tracker)
                else:
                    bad_items.append((tracker, row_exc))

            if good_trackers:
                await self._complete_trackers(table, good_trackers)

            seen_bad_ids: set[str] = set()
            for tracker, row_exc in bad_items:
                tracker.had_failure = True
                env = tracker.envelope
                if env.envelope_id not in seen_bad_ids:
                    seen_bad_ids.add(env.envelope_id)
                    await self._emit_audit(
                        AuditEvent(
                            trace_id=env.trace_id,
                            raw_ref=env.raw_ref,
                            pipeline=self._config.pipeline_name,
                            stage=Stage.LOAD,
                            scope=AuditScope.RECORD,
                            severity=AuditSeverity.ERROR,
                            issue_code=getattr(row_exc, "code", "ROW_WRITE_ERROR"),
                            message=f"Row write failed for table={table}: {row_exc}",
                            target_table=table,
                        )
                    )
                    if self._error_sink is not None:
                        try:
                            await self._error_sink.write(env, Stage.LOAD, row_exc)
                        except Exception:
                            tracker.error_sink_failed = True
                    else:
                        tracker.error_sink_failed = True

                tracker.pending_rows = max(0, tracker.pending_rows - 1)
                if tracker.pending_rows == 0:
                    await self._try_ack(tracker)
            return

        seen_ids: set[str] = set()
        for tracker in trackers:
            tracker.had_failure = True
            env = tracker.envelope
            if env.envelope_id not in seen_ids:
                seen_ids.add(env.envelope_id)
                await self._emit_audit(
                    AuditEvent(
                        trace_id=env.trace_id,
                        raw_ref=env.raw_ref,
                        pipeline=self._config.pipeline_name,
                        stage=Stage.LOAD,
                        scope=AuditScope.RECORD,
                        severity=AuditSeverity.ERROR,
                        issue_code=getattr(exc, "code", "LOAD_FAILED"),
                        message=f"Batch write failed for table={table}: {exc}",
                        target_table=table,
                    )
                )
                if self._error_sink is not None:
                    try:
                        await self._error_sink.write(env, Stage.LOAD, exc)
                    except Exception:
                        tracker.error_sink_failed = True
                else:
                    tracker.error_sink_failed = True

            tracker.pending_rows = max(0, tracker.pending_rows - 1)
            if tracker.pending_rows == 0:
                await self._try_ack(tracker)

    async def _handle_envelope_failure(
        self,
        tracker: _EnvelopeTracker,
        stage: Stage,
        exc: Exception,
        *,
        emit_audit: bool = True,
    ) -> None:
        tracker.had_failure = True
        envelope = tracker.envelope
        if emit_audit:
            await self._emit_audit(
                AuditEvent(
                    trace_id=envelope.trace_id,
                    raw_ref=envelope.raw_ref,
                    pipeline=self._config.pipeline_name,
                    stage=stage,
                    scope=AuditScope.RECORD,
                    severity=AuditSeverity.ERROR,
                    issue_code=getattr(exc, "code", type(exc).__name__.upper()),
                    message=str(exc),
                    raw_snippet=str(exc),
                )
            )

        if self._error_sink is None:
            tracker.error_sink_failed = True
            await self._try_ack(tracker)
            return

        try:
            await self._error_sink.write(envelope, stage, exc)
        except Exception:
            tracker.error_sink_failed = True
            await self._try_ack(tracker)
            return

        await self._try_ack(tracker)

    async def _try_ack(self, tracker: _EnvelopeTracker) -> None:
        emit_success = False
        is_degraded = False
        async with self._ack_lock:
            if not tracker.stats_settled:
                tracker.stats_settled = True
                event_date = tracker.envelope.received_at.date()
                pipeline = self._config.pipeline_name
                if tracker.had_failure:
                    self._stats.record_failed(pipeline, event_date)
                elif tracker.is_filtered:
                    self._stats.record_filtered(pipeline, event_date)
                elif tracker.had_field_warning:
                    self._stats.record_degraded_success(
                        pipeline,
                        event_date,
                        tracker.written_rows_by_table,
                    )
                    emit_success = True
                    is_degraded = True
                else:
                    self._stats.record_clean_success(
                        pipeline,
                        event_date,
                        tracker.written_rows_by_table,
                    )
                    emit_success = True

            if not tracker.settled and not tracker.error_sink_failed:
                tracker.settled = True
                await self._source.ack(tracker.envelope)

        if emit_success:
            await self._maybe_emit_success_audit(tracker, is_degraded=is_degraded)

    async def _maybe_emit_success_audit(
        self,
        tracker: _EnvelopeTracker,
        *,
        is_degraded: bool,
    ) -> None:
        mode = self._config.success_log_mode
        if mode == SuccessLogMode.OFF:
            return
        if (
            mode == SuccessLogMode.SAMPLE
            and self._success_rng.random() > self._config.success_sample_rate
        ):
            return
        env = tracker.envelope
        await self._emit_audit(
            AuditEvent(
                event_date=env.received_at.date(),
                trace_id=env.trace_id,
                raw_ref=env.raw_ref,
                pipeline=self._config.pipeline_name,
                stage=Stage.LOAD,
                scope=AuditScope.RECORD,
                severity=AuditSeverity.INFO,
                issue_code="PIPELINE_SUCCESS",
                message=(
                    "Envelope processed with field warnings"
                    if is_degraded
                    else "Envelope processed cleanly"
                ),
            )
        )

    async def _emit_audit(self, event: AuditEvent) -> None:
        if self._audit_sink is not None:
            with contextlib.suppress(Exception):
                await self._audit_sink.emit(event)

    async def _flush_and_close_components(self) -> None:
        for comp in (self._sink, self._audit_sink, self._error_sink):
            if comp is not None:
                with contextlib.suppress(Exception):
                    await comp.flush()

        for comp in (
            self._sink,
            self._audit_sink,
            self._error_sink,
            self._resolver,
            self._source,
        ):
            if comp is not None:
                with contextlib.suppress(Exception):
                    await comp.close()
