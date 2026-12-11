"""Standardized declarative pipeline template for business ETL tasks."""

from __future__ import annotations

from collections.abc import Awaitable
from dataclasses import dataclass
from typing import Any, ClassVar, Generic, TypeVar, cast

from pydantic import BaseModel

from coffee_etl.core.contracts import (
    AuditEvent,
    AuditSeverity,
    Stage,
    TaskEnvelope,
)
from coffee_etl.core.protocols import AuditSink, PayloadResolver, Sink
from coffee_etl.etl.runner import (
    PipelineRunner,
    ProcessInput,
    ProcessResult,
    RetryPolicy,
    TransformResult,
)
from coffee_etl.extract.executor import ParseExecutor
from coffee_etl.extract.html import HTMLDocument
from coffee_etl.extract.json import JSONDocument
from coffee_etl.observability.stats import PipelineStats, SuccessLogMode
from coffee_etl.testing.memory import ErrorRecord
from coffee_etl.transform.cleaners import DEFAULT_CLEANER_PROFILE, CleanerProfile
from coffee_etl.transform.context import FieldContext

DocT = TypeVar("DocT")


@dataclass(frozen=True)
class SampleRunResult:
    """Structured result returned by BasePipeline.run_sample() for local testing."""

    rows_by_table: dict[str, list[BaseModel]]
    audit_events: tuple[AuditEvent, ...]
    errors: tuple[ErrorRecord, ...]
    acked: bool

    @property
    def has_warnings(self) -> bool:
        return bool(self.errors) or any(
            ev.severity in {AuditSeverity.WARNING, AuditSeverity.ERROR}
            for ev in self.audit_events
        )


class BasePipeline(Generic[DocT]):
    """Base class unifying document parsing, pre-validation, transform, and post-validation."""

    name: ClassVar[str] = "default"
    document_type: ClassVar[type[Any]] = bytes
    cleaner_profile: ClassVar[CleanerProfile] = DEFAULT_CLEANER_PROFILE
    hint_encoding: ClassVar[str | None] = None

    def pre_validate(self, doc: DocT, envelope: TaskEnvelope) -> bool | Awaitable[bool]:
        """Optional admission check after document parsing; return False to skip & ack."""
        return True

    def transform(
        self,
        doc: DocT,
        envelope: TaskEnvelope,
        ctx: FieldContext,
    ) -> TransformResult | Awaitable[TransformResult]:
        """Extract, clean, and yield 0/1/N target Pydantic models."""
        raise NotImplementedError("Subclasses must implement transform(doc, envelope, ctx)")

    def post_validate(self, row: BaseModel, envelope: TaskEnvelope) -> bool | Awaitable[bool]:
        """Optional per-row validation hook after model construction; return False to drop row."""
        return True

    def _parse_document_sync(self, raw: bytes) -> DocT:
        if self.document_type is HTMLDocument:
            return cast(
                DocT,
                HTMLDocument.parse(raw, hint_encoding=self.hint_encoding),
            )
        if self.document_type is JSONDocument:
            return cast(DocT, JSONDocument.parse(raw))
        if self.document_type is bytes:
            return cast(DocT, raw)
        raise TypeError(
            f"Unsupported document_type={self.document_type!r}; "
            "expected HTMLDocument, JSONDocument, or bytes"
        )

    async def _parse_document_async(
        self,
        raw: bytes,
        executor: ParseExecutor | None,
    ) -> DocT:
        if self.document_type is HTMLDocument:
            doc = await HTMLDocument.parse_async(
                raw,
                executor=executor,
                hint_encoding=self.hint_encoding,
            )
            return cast(DocT, doc)
        if self.document_type is JSONDocument:
            jdoc = await JSONDocument.parse_async(raw, executor=executor)
            return cast(DocT, jdoc)
        if self.document_type is bytes:
            return cast(DocT, raw)
        raise TypeError(
            f"Unsupported document_type={self.document_type!r}; "
            "expected HTMLDocument, JSONDocument, or bytes"
        )

    def as_runner(
        self,
        *,
        resolver: PayloadResolver | None = None,
        sink: Sink | None = None,
        audit_sink: AuditSink | None = None,
        parse_executor: ParseExecutor | None = None,
        retry_policy: RetryPolicy | None = None,
        stats: PipelineStats | None = None,
        success_log_mode: SuccessLogMode = SuccessLogMode.OFF,
        success_sample_rate: float = 0.01,
    ) -> PipelineRunner:
        """Create a reusable PipelineRunner bound to this pipeline."""
        return PipelineRunner(
            self,
            resolver=resolver,
            sink=sink,
            audit_sink=audit_sink,
            parse_executor=parse_executor,
            retry_policy=retry_policy,
            stats=stats,
            success_log_mode=success_log_mode,
            success_sample_rate=success_sample_rate,
        )

    async def process(
        self,
        item: ProcessInput,
        *,
        envelope_id: str | None = None,
        trace_id: str | None = None,
        meta: dict[str, Any] | None = None,
        raw_ref: str | None = None,
        resolver: PayloadResolver | None = None,
        sink: Sink | None = None,
        audit_sink: AuditSink | None = None,
        parse_executor: ParseExecutor | None = None,
        raise_on_error: bool = False,
    ) -> ProcessResult:
        """One-shot async pure ETL execution for a single item."""
        runner = self.as_runner(
            resolver=resolver,
            sink=sink,
            audit_sink=audit_sink,
            parse_executor=parse_executor,
        )
        return await runner.process(
            item,
            envelope_id=envelope_id,
            trace_id=trace_id,
            meta=meta,
            raw_ref=raw_ref,
            raise_on_error=raise_on_error,
        )

    def process_sync(
        self,
        item: ProcessInput,
        *,
        envelope_id: str | None = None,
        trace_id: str | None = None,
        meta: dict[str, Any] | None = None,
        raw_ref: str | None = None,
        audit_sink: AuditSink | None = None,
        raise_on_error: bool = False,
    ) -> ProcessResult:
        """One-shot synchronous pure ETL execution without an event loop."""
        runner = self.as_runner(audit_sink=audit_sink)
        return runner.process_sync(
            item,
            envelope_id=envelope_id,
            trace_id=trace_id,
            meta=meta,
            raw_ref=raw_ref,
            raise_on_error=raise_on_error,
        )

    async def run_sample(
        self,
        raw: bytes | str,
        *,
        envelope: TaskEnvelope | None = None,
        parse_executor: ParseExecutor | None = None,
    ) -> SampleRunResult:
        """Run this pipeline on a single in-memory sample without external middleware."""
        runner = self.as_runner(parse_executor=parse_executor)
        item: ProcessInput = envelope if envelope is not None else raw
        res = await runner.process(
            item,
            envelope_id=None if envelope is not None else "sample-1",
            trace_id=None if envelope is not None else "sample-trace",
            raw_ref=None if envelope is not None else "sample://input",
        )
        errors: tuple[ErrorRecord, ...] = (
            (
                ErrorRecord(
                    envelope=res.envelope,
                    stage=res.error_stage or Stage.MAP,
                    error=res.error,
                ),
            )
            if res.error is not None
            else ()
        )
        return SampleRunResult(
            rows_by_table=res.rows_by_table,
            audit_events=res.audit_events,
            errors=errors,
            acked=True,
        )
