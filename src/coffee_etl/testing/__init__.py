"""In-memory test doubles for zero-middleware ETL testing."""

from coffee_etl.testing.memory import (
    ErrorRecord,
    MemoryAuditSink,
    MemoryErrorSink,
    MemoryResolver,
    MemorySink,
    MemorySource,
)

__all__ = [
    "ErrorRecord",
    "MemoryAuditSink",
    "MemoryErrorSink",
    "MemoryResolver",
    "MemorySink",
    "MemorySource",
]
