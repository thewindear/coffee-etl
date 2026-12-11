"""Pluggable three-tier audit sink adapters."""

from coffee_etl.adapters.audit.db_guarded import DbGuardedAuditSink
from coffee_etl.adapters.audit.local_jsonl import (
    LocalJsonlAuditSink,
    query_jsonl,
    stats_jsonl,
)
from coffee_etl.adapters.audit.local_sqlite import (
    LocalSqliteAuditSink,
    query_sqlite,
    stats_sqlite,
)
from coffee_etl.adapters.audit.structlog_sink import StructlogAuditSink

__all__ = [
    "DbGuardedAuditSink",
    "LocalJsonlAuditSink",
    "LocalSqliteAuditSink",
    "StructlogAuditSink",
    "query_jsonl",
    "query_sqlite",
    "stats_jsonl",
    "stats_sqlite",
]
