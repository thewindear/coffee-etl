"""Core immutable data contracts and enums for coffee-etl."""

from __future__ import annotations

from datetime import UTC, date, datetime
from enum import StrEnum
from typing import Any, ClassVar
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

MAX_RAW_SNIPPET_LEN = 256


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _today_utc() -> date:
    return datetime.now(UTC).date()


def _new_id() -> str:
    return uuid4().hex


class Stage(StrEnum):
    """Standard 5-stage ETL execution phases (splitting transform into clean/map)."""

    FETCH = "fetch"
    PRE_VALIDATE = "pre_validate"
    CLEAN = "clean"
    MAP = "map"
    VALIDATE = "validate"
    LOAD = "load"


class WriteMode(StrEnum):
    """Table-level database write strategy."""

    INSERT = "insert"
    UPSERT = "upsert"
    INSERT_IGNORE = "insert_ignore"
    MERGE_BY_SELECT = "merge_by_select"


class ErrorKind(StrEnum):
    """Error classification for retry vs isolation decisions."""

    TRANSIENT = "transient"
    PERMANENT = "permanent"


class AuditScope(StrEnum):
    """Granularity of an audit event."""

    RECORD = "record"
    FIELD = "field"


class AuditSeverity(StrEnum):
    """Severity level of an audit event."""

    DEBUG = "debug"
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"


class PayloadRef(BaseModel):
    """Pointer to raw payload bytes, enabling claim-check lazy resolution."""

    model_config = ConfigDict(frozen=True)

    scheme: str
    uri: str
    inline_bytes: bytes | None = None
    size_bytes: int | None = Field(default=None, ge=0)
    content_type: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class TaskEnvelope(BaseModel):
    """Lightweight task metadata envelope carried across the async pipeline."""

    model_config = ConfigDict(frozen=True)

    envelope_id: str = Field(default_factory=_new_id)
    trace_id: str = Field(default_factory=_new_id)
    raw_ref: str = ""
    payload_ref: PayloadRef
    size_bytes: int | None = Field(default=None, ge=0)
    headers: dict[str, str] = Field(default_factory=dict)
    meta: dict[str, Any] = Field(default_factory=dict)
    received_at: datetime = Field(default_factory=_utc_now)

    @model_validator(mode="after")
    def _default_raw_ref(self) -> TaskEnvelope:
        if not self.raw_ref:
            object.__setattr__(self, "raw_ref", self.payload_ref.uri)
        return self

    @property
    def estimated_size_bytes(self) -> int:
        """Estimate memory footprint in bytes for backpressure accounting."""
        if self.size_bytes is not None:
            return max(self.size_bytes, 1)
        if self.payload_ref.size_bytes is not None:
            return max(self.payload_ref.size_bytes, 1)
        if self.payload_ref.inline_bytes is not None:
            return max(len(self.payload_ref.inline_bytes), 1)
        return 1


class AuditEvent(BaseModel):
    """Unified searchable audit envelope for record-level and field-level issues."""

    model_config = ConfigDict(frozen=True)

    event_date: date = Field(default_factory=_today_utc)
    timestamp: datetime = Field(default_factory=_utc_now)
    trace_id: str
    raw_ref: str
    pipeline: str
    stage: Stage
    scope: AuditScope
    severity: AuditSeverity
    issue_code: str
    message: str
    target_table: str | None = None
    biz_key: str | None = None
    field_name: str | None = None
    raw_snippet: str | None = None
    resolved_value: Any = None

    @field_validator("raw_snippet", mode="before")
    @classmethod
    def _truncate_snippet(cls, value: Any) -> str | None:
        if value is None:
            return None
        text = value if isinstance(value, str) else str(value)
        if len(text) > MAX_RAW_SNIPPET_LEN:
            return text[: MAX_RAW_SNIPPET_LEN - 3] + "..."
        return text

    @model_validator(mode="after")
    def _validate_scope_fields(self) -> AuditEvent:
        if self.scope == AuditScope.RECORD and self.field_name is not None:
            raise ValueError("field_name must be None when scope is 'record'")
        return self


class TableModel(BaseModel):
    """Optional base class for user target models declaring table & write metadata."""

    __table_name__: ClassVar[str]
    __write_mode__: ClassVar[WriteMode]
    __conflict_keys__: ClassVar[tuple[str, ...]]
    __version_field__: ClassVar[str | None]
    __update_fields__: ClassVar[tuple[str, ...] | None]


def resolve_table_name(model: BaseModel) -> str:
    """Resolve target database table name from a Pydantic model instance."""
    table_name = getattr(type(model), "__table_name__", None)
    if isinstance(table_name, str) and table_name.strip():
        return table_name.strip()
    return type(model).__name__.lower()
