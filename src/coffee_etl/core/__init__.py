"""Core contracts, protocols, exceptions, and backpressure primitives."""

from coffee_etl.core.backpressure import ByteSemaphore
from coffee_etl.core.contracts import (
    MAX_RAW_SNIPPET_LEN,
    AuditEvent,
    AuditScope,
    AuditSeverity,
    ErrorKind,
    PayloadRef,
    Stage,
    TableModel,
    TaskEnvelope,
    WriteMode,
    resolve_table_name,
)
from coffee_etl.core.exceptions import (
    BatchPartialFailureError,
    CoffeeETLError,
    PermanentError,
    TransientError,
    classify_error,
)
from coffee_etl.core.protocols import (
    AuditSink,
    ErrorSink,
    PayloadResolver,
    Sink,
    TaskSource,
)

__all__ = [
    "AuditEvent",
    "AuditScope",
    "AuditSeverity",
    "AuditSink",
    "BatchPartialFailureError",
    "ByteSemaphore",
    "CoffeeETLError",
    "ErrorKind",
    "ErrorSink",
    "MAX_RAW_SNIPPET_LEN",
    "PayloadRef",
    "PayloadResolver",
    "PermanentError",
    "Sink",
    "Stage",
    "TableModel",
    "TaskEnvelope",
    "TaskSource",
    "TransientError",
    "WriteMode",
    "classify_error",
    "resolve_table_name",
]
