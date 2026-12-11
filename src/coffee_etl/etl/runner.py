"""Pure ETL execution runner supporting async concurrent and zero-loop sync modes."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import random
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from pydantic import BaseModel, ValidationError

from coffee_etl.adapters.resolvers.composite import CompositeResolver
from coffee_etl.adapters.resolvers.file import FileResolver
from coffee_etl.adapters.resolvers.inline import InlineResolver
from coffee_etl.core.contracts import (
    AuditEvent,
    AuditScope,
    AuditSeverity,
    ErrorKind,
    PayloadRef,
    Stage,
    TaskEnvelope,
    resolve_table_name,
)
from coffee_etl.core.exceptions import PermanentError, classify_error
from coffee_etl.core.protocols import AuditSink, PayloadResolver, Sink
from coffee_etl.extract.executor import ParseExecutor
from coffee_etl.observability import PipelineStats, SuccessLogMode
from coffee_etl.transform.cleaners import DEFAULT_CLEANER_PROFILE, CleanerProfile
from coffee_etl.transform.context import FieldContext

if TYPE_CHECKING:
    from coffee_etl.etl.pipeline import BasePipeline

ProcessInput = bytes | str | Path | PayloadRef | TaskEnvelope

TransformResult = (
    BaseModel
    | Iterable[BaseModel]
    | AsyncIterator[BaseModel]
    | None
)
TransformFn = (
    Callable[
        [bytes, TaskEnvelope],
        TransformResult | Awaitable[TransformResult],
    ]
    | Callable[
        [bytes, TaskEnvelope, FieldContext],
        TransformResult | Awaitable[TransformResult],
    ]
)
PreValidateFn = Callable[[bytes, TaskEnvelope], bool | Awaitable[bool]]
PostValidateFn = Callable[[BaseModel, TaskEnvelope], bool | Awaitable[bool]]


def _accepts_field_context(fn: Any) -> bool:
    try:
        sig = inspect.signature(fn)
    except (ValueError, TypeError):
        return False
    positional = [
        p
        for p in sig.parameters.values()
        if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    has_varargs = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in sig.parameters.values())
    return len(positional) >= 3 or has_varargs


@dataclass(frozen=True)
class RetryPolicy:
    """Exponential backoff retry policy for TransientError."""

    max_attempts: int = 3
    base_delay_sec: float = 0.05
    max_delay_sec: float = 2.0

    def delay_for_attempt(self, attempt: int) -> float:
        """Compute backoff delay in seconds for 1-based failed attempt."""
        delay = self.base_delay_sec * (2 ** max(0, attempt - 1))
        return min(delay, self.max_delay_sec)


@dataclass(frozen=True)
class ProcessResult:
    """Structured result of processing a single item through the pure ETL pipeline."""

    envelope: TaskEnvelope
    rows_by_table: dict[str, list[BaseModel]]
    audit_events: tuple[AuditEvent, ...]
    filtered: bool = False
    error: Exception | None = None
    error_stage: Stage | None = None
    written_rows_by_table: dict[str, int] = field(default_factory=lambda: dict[str, int]())

    @property
    def ok(self) -> bool:
        return self.error is None

    @property
    def has_warnings(self) -> bool:
        return self.error is not None or any(
            ev.severity in {AuditSeverity.WARNING, AuditSeverity.ERROR}
            for ev in self.audit_events
        )

    @property
    def total_rows(self) -> int:
        return sum(len(rows) for rows in self.rows_by_table.values())


def _coerce_envelope(
    item: ProcessInput,
    *,
    envelope_id: str | None = None,
    trace_id: str | None = None,
    meta: dict[str, Any] | None = None,
    raw_ref: str | None = None,
) -> TaskEnvelope:
    if isinstance(item, TaskEnvelope):
        updates: dict[str, Any] = {}
        if envelope_id is not None:
            updates["envelope_id"] = envelope_id
        if trace_id is not None:
            updates["trace_id"] = trace_id
        if meta is not None:
            updates["meta"] = meta
        if raw_ref is not None:
            updates["raw_ref"] = raw_ref
        return item.model_copy(update=updates) if updates else item

    if isinstance(item, PayloadRef):
        kwargs: dict[str, Any] = {
            "payload_ref": item,
            "raw_ref": raw_ref if raw_ref is not None else item.uri,
            "size_bytes": item.size_bytes,
            "meta": meta or {},
        }
        if envelope_id is not None:
            kwargs["envelope_id"] = envelope_id
        if trace_id is not None:
            kwargs["trace_id"] = trace_id
        return TaskEnvelope(**kwargs)

    if isinstance(item, Path):
        uri = item.resolve().as_uri()
        ref = PayloadRef(scheme="file", uri=uri)
        kwargs = {
            "payload_ref": ref,
            "raw_ref": raw_ref if raw_ref is not None else uri,
            "meta": meta or {},
        }
        if envelope_id is not None:
            kwargs["envelope_id"] = envelope_id
        if trace_id is not None:
            kwargs["trace_id"] = trace_id
        return TaskEnvelope(**kwargs)

    raw_bytes = item.encode("utf-8") if isinstance(item, str) else item
    uri = raw_ref or "inline://input"
    ref = PayloadRef(
        scheme="inline",
        uri=uri,
        inline_bytes=raw_bytes,
        size_bytes=len(raw_bytes),
    )
    kwargs = {
        "payload_ref": ref,
        "raw_ref": uri,
        "size_bytes": len(raw_bytes),
        "meta": meta or {},
    }
    if envelope_id is not None:
        kwargs["envelope_id"] = envelope_id
    if trace_id is not None:
        kwargs["trace_id"] = trace_id
    return TaskEnvelope(**kwargs)


def _close_if_coroutine(obj: Any) -> None:
    if inspect.iscoroutine(obj):
        obj.close()


class PipelineRunner:
    """Reusable pure-ETL execution runner (Extract -> PreValidate -> Transform -> Validate)."""

    def __init__(
        self,
        pipeline: BasePipeline[Any] | None = None,
        *,
        transform: TransformFn | None = None,
        pre_validate: PreValidateFn | None = None,
        post_validate: PostValidateFn | None = None,
        pipeline_name: str | None = None,
        cleaner_profile: CleanerProfile | None = None,
        resolver: PayloadResolver | None = None,
        sink: Sink | None = None,
        audit_sink: AuditSink | None = None,
        parse_executor: ParseExecutor | None = None,
        retry_policy: RetryPolicy | None = None,
        stats: PipelineStats | None = None,
        success_log_mode: SuccessLogMode = SuccessLogMode.OFF,
        success_sample_rate: float = 0.01,
        success_rng: random.Random | None = None,
        record_stats: bool = True,
    ) -> None:
        if (pipeline is None) == (transform is None):
            raise ValueError("Provide exactly one of `pipeline` or `transform`")
        if not 0.0 <= success_sample_rate <= 1.0:
            raise ValueError("success_sample_rate must be between 0.0 and 1.0")

        self._pipeline = pipeline
        self._transform = transform
        self._transform_takes_ctx = (
            True if pipeline is not None else _accepts_field_context(transform)
        )
        self._pre_validate = pre_validate
        self._post_validate = post_validate

        self._pipeline_name = (
            pipeline_name
            if pipeline_name is not None
            else (pipeline.name if pipeline is not None else "default")
        )
        self._cleaner_profile = (
            cleaner_profile
            if cleaner_profile is not None
            else (pipeline.cleaner_profile if pipeline is not None else DEFAULT_CLEANER_PROFILE)
        )

        if resolver is not None:
            self._resolver: PayloadResolver = resolver
            self._owns_resolver = False
        else:
            self._resolver = CompositeResolver(
                {"inline": InlineResolver(), "file": FileResolver()}
            )
            self._owns_resolver = True

        self._sink = sink
        self._audit_sink = audit_sink
        self._parse_executor = parse_executor
        self._retry_policy = retry_policy or RetryPolicy()
        self._stats = stats or PipelineStats()
        self._success_log_mode = success_log_mode
        self._success_sample_rate = success_sample_rate
        self._success_rng = success_rng or random.Random()
        self._record_stats = record_stats

    @property
    def pipeline_name(self) -> str:
        return self._pipeline_name

    @property
    def stats(self) -> PipelineStats:
        return self._stats

    async def process(
        self,
        item: ProcessInput,
        *,
        envelope_id: str | None = None,
        trace_id: str | None = None,
        meta: dict[str, Any] | None = None,
        raw_ref: str | None = None,
        raise_on_error: bool = False,
    ) -> ProcessResult:
        """Process a single item asynchronously through stages 1-4 (and optional direct Sink)."""
        envelope = _coerce_envelope(
            item,
            envelope_id=envelope_id,
            trace_id=trace_id,
            meta=meta,
            raw_ref=raw_ref,
        )
        if self._record_stats:
            self._stats.record_fetched(self._pipeline_name, envelope.received_at.date())

        collected_events: list[AuditEvent] = []

        # Stage 1: FETCH / RESOLVE
        try:
            raw_bytes = await self.run_with_retry(
                lambda: self._resolve_bytes(envelope),
                stage=Stage.FETCH,
            )
        except Exception as exc:
            return await self._fail_async(
                envelope,
                Stage.FETCH,
                exc,
                collected_events,
                raise_on_error=raise_on_error,
            )

        # Parse document once if using BasePipeline
        doc: Any = raw_bytes
        if self._pipeline is not None:
            try:
                doc = await self._pipeline._parse_document_async(  # pyright: ignore[reportPrivateUsage]
                    raw_bytes,
                    self._parse_executor,
                )
            except Exception as exc:
                stage = exc.stage if isinstance(exc, PermanentError) and exc.stage else Stage.MAP
                return await self._fail_async(
                    envelope,
                    stage,
                    exc,
                    collected_events,
                    raise_on_error=raise_on_error,
                )

        # Stage 2: PRE_VALIDATE
        try:
            accepted = await self._invoke_pre_validate_async(doc, envelope)
        except Exception as exc:
            return await self._fail_async(
                envelope,
                Stage.PRE_VALIDATE,
                exc,
                collected_events,
                raise_on_error=raise_on_error,
            )
        if not accepted:
            if self._record_stats:
                self._stats.record_filtered(self._pipeline_name, envelope.received_at.date())
            return ProcessResult(
                envelope=envelope,
                rows_by_table={},
                audit_events=tuple(collected_events),
                filtered=True,
            )

        # Stage 3 & 4: TRANSFORM + VALIDATE
        try:
            models = await self.run_with_retry(
                lambda: self._transform_and_validate_async(doc, envelope, collected_events),
                stage=Stage.MAP,
            )
        except Exception as exc:
            stage = exc.stage if isinstance(exc, PermanentError) and exc.stage else Stage.MAP
            return await self._fail_async(
                envelope,
                stage,
                exc,
                collected_events,
                raise_on_error=raise_on_error,
            )

        if not models:
            if self._record_stats:
                self._stats.record_filtered(self._pipeline_name, envelope.received_at.date())
            return ProcessResult(
                envelope=envelope,
                rows_by_table={},
                audit_events=tuple(collected_events),
                filtered=True,
            )

        rows_by_table: dict[str, list[BaseModel]] = {}
        for model in models:
            table = resolve_table_name(model)
            rows_by_table.setdefault(table, []).append(model)

        # Optional Stage 5: Direct single-item Load (when Sink is explicitly attached)
        written_rows_by_table: dict[str, int] = {}
        if self._sink is not None:
            try:
                for table, table_rows in rows_by_table.items():
                    await self.run_with_retry(
                        lambda t=table, r=table_rows: self._sink.write_batch(t, r),  # type: ignore[union-attr]
                        stage=Stage.LOAD,
                    )
                    written_rows_by_table[table] = len(table_rows)
            except Exception as exc:
                return await self._fail_async(
                    envelope,
                    Stage.LOAD,
                    exc,
                    collected_events,
                    raise_on_error=raise_on_error,
                )

        if self._record_stats:
            await self._record_success_stats_async(
                envelope,
                collected_events,
                written_rows_by_table or {t: len(r) for t, r in rows_by_table.items()},
            )

        return ProcessResult(
            envelope=envelope,
            rows_by_table=rows_by_table,
            audit_events=tuple(collected_events),
            written_rows_by_table=written_rows_by_table,
        )

    async def process_many(
        self,
        items: Iterable[ProcessInput],
        *,
        concurrency: int = 32,
        raise_on_error: bool = False,
    ) -> list[ProcessResult]:
        """Process multiple items concurrently while preserving input order."""
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        item_list = list(items)
        if not item_list:
            return []

        sem = asyncio.Semaphore(concurrency)

        async def _run_one(item: ProcessInput) -> ProcessResult:
            async with sem:
                return await self.process(item, raise_on_error=raise_on_error)

        return list(await asyncio.gather(*(_run_one(it) for it in item_list)))

    def process_sync(
        self,
        item: ProcessInput,
        *,
        envelope_id: str | None = None,
        trace_id: str | None = None,
        meta: dict[str, Any] | None = None,
        raw_ref: str | None = None,
        raise_on_error: bool = False,
    ) -> ProcessResult:
        """Run stages 1-4 synchronously with zero event-loop overhead.

        Supports inline bytes/str, local Paths/file:// refs, synchronous hooks, and
        audit sinks implementing `emit_sync()`. Raises TypeError for async components.
        """
        if self._sink is not None:
            raise TypeError(
                "process_sync() does not support async Sink; use await runner.process() instead"
            )
        if not self._owns_resolver:
            raise TypeError(
                "process_sync() does not support custom async PayloadResolver; "
                "use await runner.process() instead"
            )
        raw_emit_sync = getattr(self._audit_sink, "emit_sync", None) if self._audit_sink else None
        if self._audit_sink is not None and not callable(raw_emit_sync):
            raise TypeError(
                "audit_sink does not support synchronous emission; "
                "use await runner.process() instead"
            )
        emit_sync_fn: Callable[[AuditEvent], None] | None = (
            cast(Callable[[AuditEvent], None], raw_emit_sync)
            if callable(raw_emit_sync)
            else None
        )

        envelope = _coerce_envelope(
            item,
            envelope_id=envelope_id,
            trace_id=trace_id,
            meta=meta,
            raw_ref=raw_ref,
        )
        if self._record_stats:
            self._stats.record_fetched(self._pipeline_name, envelope.received_at.date())

        collected_events: list[AuditEvent] = []

        # Stage 1: Sync resolve (inline or local file)
        try:
            raw_bytes = self._resolve_bytes_sync(envelope.payload_ref)
        except TypeError:
            raise
        except Exception as exc:
            return self._fail_sync(
                envelope,
                Stage.FETCH,
                exc,
                collected_events,
                emit_sync_fn,
                raise_on_error=raise_on_error,
            )

        # Parse document synchronously if using BasePipeline
        doc: Any = raw_bytes
        if self._pipeline is not None:
            try:
                doc = self._pipeline._parse_document_sync(raw_bytes)  # pyright: ignore[reportPrivateUsage]
            except Exception as exc:
                stage = exc.stage if isinstance(exc, PermanentError) and exc.stage else Stage.MAP
                return self._fail_sync(
                    envelope,
                    stage,
                    exc,
                    collected_events,
                    emit_sync_fn,
                    raise_on_error=raise_on_error,
                )

        # Stage 2: PRE_VALIDATE
        try:
            accepted = self._invoke_pre_validate_sync(doc, envelope)
        except TypeError:
            raise
        except Exception as exc:
            return self._fail_sync(
                envelope,
                Stage.PRE_VALIDATE,
                exc,
                collected_events,
                emit_sync_fn,
                raise_on_error=raise_on_error,
            )
        if not accepted:
            if self._record_stats:
                self._stats.record_filtered(self._pipeline_name, envelope.received_at.date())
            return ProcessResult(
                envelope=envelope,
                rows_by_table={},
                audit_events=tuple(collected_events),
                filtered=True,
            )

        # Stage 3 & 4: TRANSFORM + VALIDATE
        try:
            models = self._transform_and_validate_sync(
                doc,
                envelope,
                collected_events,
                emit_sync_fn,
            )
        except TypeError:
            raise
        except Exception as exc:
            stage = exc.stage if isinstance(exc, PermanentError) and exc.stage else Stage.MAP
            return self._fail_sync(
                envelope,
                stage,
                exc,
                collected_events,
                emit_sync_fn,
                raise_on_error=raise_on_error,
            )

        if not models:
            if self._record_stats:
                self._stats.record_filtered(self._pipeline_name, envelope.received_at.date())
            return ProcessResult(
                envelope=envelope,
                rows_by_table={},
                audit_events=tuple(collected_events),
                filtered=True,
            )

        rows_by_table: dict[str, list[BaseModel]] = {}
        for model in models:
            table = resolve_table_name(model)
            rows_by_table.setdefault(table, []).append(model)

        if self._record_stats:
            self._record_success_stats_sync(
                envelope,
                collected_events,
                emit_sync_fn,
                {t: len(r) for t, r in rows_by_table.items()},
            )

        return ProcessResult(
            envelope=envelope,
            rows_by_table=rows_by_table,
            audit_events=tuple(collected_events),
        )

    async def run_with_retry(
        self,
        fn: Callable[[], Awaitable[Any]],
        *,
        stage: Stage,
    ) -> Any:
        """Execute an async callable with TransientError exponential backoff retries."""
        policy = self._retry_policy
        attempt = 0
        while True:
            attempt += 1
            try:
                return await fn()
            except ValidationError as exc:
                raise PermanentError(
                    str(exc),
                    stage=Stage.VALIDATE,
                    code="VALIDATION_ERROR",
                    cause=exc,
                ) from exc
            except Exception as exc:
                if classify_error(exc) != ErrorKind.TRANSIENT:
                    raise
                if attempt >= policy.max_attempts:
                    raise PermanentError(
                        f"Exhausted {policy.max_attempts} transient retries at {stage}: {exc}",
                        stage=stage,
                        code="RETRY_EXHAUSTED",
                        cause=exc,
                    ) from exc
                await asyncio.sleep(policy.delay_for_attempt(attempt))

    async def _resolve_bytes(self, envelope: TaskEnvelope) -> bytes:
        resolved = await self._resolver.resolve(envelope.payload_ref)
        if isinstance(resolved, bytes):
            return resolved
        chunks: list[bytes] = []
        async for chunk in resolved:
            chunks.append(chunk)
        return b"".join(chunks)

    def _resolve_bytes_sync(self, ref: PayloadRef) -> bytes:
        scheme = ref.scheme.lower()
        if scheme == "inline":
            if ref.inline_bytes is not None:
                return ref.inline_bytes
            raise PermanentError(
                f"Inline PayloadRef missing inline_bytes for uri={ref.uri}",
                stage=Stage.FETCH,
                code="MISSING_INLINE_BYTES",
            )
        if scheme == "file":
            path = FileResolver._to_path(ref)  # pyright: ignore[reportPrivateUsage]
            if not path.is_file():
                raise PermanentError(
                    f"Local file not found: {path}",
                    stage=Stage.FETCH,
                    code="FILE_NOT_FOUND",
                )
            return path.read_bytes()
        raise TypeError(
            f"process_sync() only supports 'inline' and 'file' schemes (got {ref.scheme!r}); "
            "use await runner.process() instead"
        )

    async def _invoke_pre_validate_async(self, doc: Any, envelope: TaskEnvelope) -> bool:
        if self._pipeline is not None:
            res = self._pipeline.pre_validate(doc, envelope)
            return bool(await res if inspect.isawaitable(res) else res)
        if self._pre_validate is not None:
            res = self._pre_validate(doc, envelope)
            return bool(await res if inspect.isawaitable(res) else res)
        return True

    def _invoke_pre_validate_sync(self, doc: Any, envelope: TaskEnvelope) -> bool:
        if self._pipeline is not None:
            res = self._pipeline.pre_validate(doc, envelope)
        elif self._pre_validate is not None:
            res = self._pre_validate(doc, envelope)
        else:
            return True

        if inspect.isawaitable(res):
            _close_if_coroutine(res)
            raise TypeError(
                "Async pre_validate hook cannot run in process_sync(); "
                "use await runner.process() instead"
            )
        return bool(res)

    async def _transform_and_validate_async(
        self,
        doc: Any,
        envelope: TaskEnvelope,
        collected_events: list[AuditEvent],
    ) -> list[BaseModel]:
        ctx: FieldContext | None = (
            FieldContext(
                envelope=envelope,
                pipeline=self._pipeline_name,
                cleaner_profile=self._cleaner_profile,
            )
            if self._transform_takes_ctx
            else None
        )

        try:
            raw_result = self._call_transform(doc, envelope, ctx)
            if inspect.isawaitable(raw_result):
                raw_result = await raw_result

            collected: list[Any] = []
            if raw_result is None:
                return []
            if isinstance(raw_result, BaseModel):
                collected.append(raw_result)
            elif hasattr(raw_result, "__aiter__"):
                async for item in raw_result:  # type: ignore[union-attr]
                    collected.append(item)
            else:
                for item in raw_result:  # type: ignore[union-attr]
                    collected.append(item)

            validated: list[BaseModel] = []
            for item in collected:
                if not isinstance(item, BaseModel):
                    raise PermanentError(
                        f"Transform yielded non-BaseModel item: {type(item).__name__}",
                        stage=Stage.VALIDATE,
                        code="INVALID_MODEL_TYPE",
                    )
                if not await self._invoke_post_validate_async(item, envelope):
                    continue
                validated.append(item)
            return validated
        finally:
            if ctx is not None:
                for event in ctx.events:
                    collected_events.append(event)
                    await self._emit_audit_async(event)

    def _transform_and_validate_sync(
        self,
        doc: Any,
        envelope: TaskEnvelope,
        collected_events: list[AuditEvent],
        emit_sync_fn: Callable[[AuditEvent], None] | None,
    ) -> list[BaseModel]:
        ctx: FieldContext | None = (
            FieldContext(
                envelope=envelope,
                pipeline=self._pipeline_name,
                cleaner_profile=self._cleaner_profile,
            )
            if self._transform_takes_ctx
            else None
        )

        try:
            raw_result = self._call_transform(doc, envelope, ctx)
            if inspect.isawaitable(raw_result) or hasattr(raw_result, "__aiter__"):
                _close_if_coroutine(raw_result)
                raise TypeError(
                    "Async transform hook cannot run in process_sync(); "
                    "use await runner.process() instead"
                )

            collected: list[Any] = []
            if raw_result is None:
                return []
            if isinstance(raw_result, BaseModel):
                collected.append(raw_result)
            else:
                for item in cast(Iterable[Any], raw_result):
                    collected.append(item)

            validated: list[BaseModel] = []
            for item in collected:
                if not isinstance(item, BaseModel):
                    raise PermanentError(
                        f"Transform yielded non-BaseModel item: {type(item).__name__}",
                        stage=Stage.VALIDATE,
                        code="INVALID_MODEL_TYPE",
                    )
                if not self._invoke_post_validate_sync(item, envelope):
                    continue
                validated.append(item)
            return validated
        except ValidationError as exc:
            raise PermanentError(
                str(exc),
                stage=Stage.VALIDATE,
                code="VALIDATION_ERROR",
                cause=exc,
            ) from exc
        finally:
            if ctx is not None:
                for event in ctx.events:
                    collected_events.append(event)
                    self._emit_audit_sync(event, emit_sync_fn)

    def _call_transform(
        self,
        doc: Any,
        envelope: TaskEnvelope,
        ctx: FieldContext | None,
    ) -> Any:
        if self._pipeline is not None:
            assert ctx is not None
            return self._pipeline.transform(doc, envelope, ctx)
        assert self._transform is not None
        if ctx is not None:
            fn3 = cast(
                Callable[
                    [bytes, TaskEnvelope, FieldContext],
                    TransformResult | Awaitable[TransformResult],
                ],
                self._transform,
            )
            return fn3(doc, envelope, ctx)
        fn2 = cast(
            Callable[
                [bytes, TaskEnvelope],
                TransformResult | Awaitable[TransformResult],
            ],
            self._transform,
        )
        return fn2(doc, envelope)

    async def _invoke_post_validate_async(self, row: BaseModel, envelope: TaskEnvelope) -> bool:
        if self._pipeline is not None:
            res = self._pipeline.post_validate(row, envelope)
            return bool(await res if inspect.isawaitable(res) else res)
        if self._post_validate is not None:
            res = self._post_validate(row, envelope)
            return bool(await res if inspect.isawaitable(res) else res)
        return True

    def _invoke_post_validate_sync(self, row: BaseModel, envelope: TaskEnvelope) -> bool:
        if self._pipeline is not None:
            res = self._pipeline.post_validate(row, envelope)
        elif self._post_validate is not None:
            res = self._post_validate(row, envelope)
        else:
            return True

        if inspect.isawaitable(res):
            _close_if_coroutine(res)
            raise TypeError(
                "Async post_validate hook cannot run in process_sync(); "
                "use await runner.process() instead"
            )
        return bool(res)

    async def _fail_async(
        self,
        envelope: TaskEnvelope,
        stage: Stage,
        exc: Exception,
        collected_events: list[AuditEvent],
        *,
        raise_on_error: bool,
    ) -> ProcessResult:
        ev = self._build_failure_audit_event(envelope, stage, exc)
        collected_events.append(ev)
        await self._emit_audit_async(ev)
        if self._record_stats:
            self._stats.record_failed(self._pipeline_name, envelope.received_at.date())
        if raise_on_error:
            raise exc
        return ProcessResult(
            envelope=envelope,
            rows_by_table={},
            audit_events=tuple(collected_events),
            error=exc,
            error_stage=stage,
        )

    def _fail_sync(
        self,
        envelope: TaskEnvelope,
        stage: Stage,
        exc: Exception,
        collected_events: list[AuditEvent],
        emit_sync_fn: Callable[[AuditEvent], None] | None,
        *,
        raise_on_error: bool,
    ) -> ProcessResult:
        ev = self._build_failure_audit_event(envelope, stage, exc)
        collected_events.append(ev)
        self._emit_audit_sync(ev, emit_sync_fn)
        if self._record_stats:
            self._stats.record_failed(self._pipeline_name, envelope.received_at.date())
        if raise_on_error:
            raise exc
        return ProcessResult(
            envelope=envelope,
            rows_by_table={},
            audit_events=tuple(collected_events),
            error=exc,
            error_stage=stage,
        )

    def _build_failure_audit_event(
        self,
        envelope: TaskEnvelope,
        stage: Stage,
        exc: Exception,
    ) -> AuditEvent:
        return AuditEvent(
            trace_id=envelope.trace_id,
            raw_ref=envelope.raw_ref,
            pipeline=self._pipeline_name,
            stage=stage,
            scope=AuditScope.RECORD,
            severity=AuditSeverity.ERROR,
            issue_code=getattr(exc, "code", type(exc).__name__.upper()),
            message=str(exc),
            raw_snippet=str(exc),
        )

    async def _record_success_stats_async(
        self,
        envelope: TaskEnvelope,
        collected_events: list[AuditEvent],
        rows_count_by_table: dict[str, int],
    ) -> None:
        is_degraded = any(
            ev.severity in {AuditSeverity.WARNING, AuditSeverity.ERROR}
            for ev in collected_events
        )
        event_date = envelope.received_at.date()
        if is_degraded:
            self._stats.record_degraded_success(
                self._pipeline_name,
                event_date,
                rows_count_by_table,
            )
        else:
            self._stats.record_clean_success(
                self._pipeline_name,
                event_date,
                rows_count_by_table,
            )

        success_ev = self._maybe_build_success_audit(envelope, is_degraded=is_degraded)
        if success_ev is not None:
            collected_events.append(success_ev)
            await self._emit_audit_async(success_ev)

    def _record_success_stats_sync(
        self,
        envelope: TaskEnvelope,
        collected_events: list[AuditEvent],
        emit_sync_fn: Callable[[AuditEvent], None] | None,
        rows_count_by_table: dict[str, int],
    ) -> None:
        is_degraded = any(
            ev.severity in {AuditSeverity.WARNING, AuditSeverity.ERROR}
            for ev in collected_events
        )
        event_date = envelope.received_at.date()
        if is_degraded:
            self._stats.record_degraded_success(
                self._pipeline_name,
                event_date,
                rows_count_by_table,
            )
        else:
            self._stats.record_clean_success(
                self._pipeline_name,
                event_date,
                rows_count_by_table,
            )

        success_ev = self._maybe_build_success_audit(envelope, is_degraded=is_degraded)
        if success_ev is not None:
            collected_events.append(success_ev)
            self._emit_audit_sync(success_ev, emit_sync_fn)

    def _maybe_build_success_audit(
        self,
        envelope: TaskEnvelope,
        *,
        is_degraded: bool,
    ) -> AuditEvent | None:
        if self._success_log_mode == SuccessLogMode.OFF:
            return None
        if (
            self._success_log_mode == SuccessLogMode.SAMPLE
            and self._success_rng.random() > self._success_sample_rate
        ):
            return None
        return AuditEvent(
            event_date=envelope.received_at.date(),
            trace_id=envelope.trace_id,
            raw_ref=envelope.raw_ref,
            pipeline=self._pipeline_name,
            stage=Stage.LOAD if self._sink is not None else Stage.VALIDATE,
            scope=AuditScope.RECORD,
            severity=AuditSeverity.INFO,
            issue_code="PIPELINE_SUCCESS",
            message=(
                "Envelope processed with field warnings"
                if is_degraded
                else "Envelope processed cleanly"
            ),
        )

    async def _emit_audit_async(self, event: AuditEvent) -> None:
        if self._audit_sink is not None:
            with contextlib.suppress(Exception):
                await self._audit_sink.emit(event)

    def _emit_audit_sync(
        self,
        event: AuditEvent,
        emit_sync_fn: Callable[[AuditEvent], None] | None,
    ) -> None:
        if emit_sync_fn is not None:
            with contextlib.suppress(Exception):
                emit_sync_fn(event)

    async def flush(self) -> None:
        """Flush attached sink and audit sink."""
        for comp in (self._sink, self._audit_sink):
            if comp is not None:
                with contextlib.suppress(Exception):
                    await comp.flush()

    async def close(self) -> None:
        """Flush and close runner-managed resources."""
        await self.flush()
        for comp in (self._sink, self._audit_sink):
            if comp is not None:
                with contextlib.suppress(Exception):
                    await comp.close()
        if self._owns_resolver:
            with contextlib.suppress(Exception):
                await self._resolver.close()
        if self._parse_executor is not None:
            self._parse_executor.close(wait=True)

    async def __aenter__(self) -> PipelineRunner:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()
