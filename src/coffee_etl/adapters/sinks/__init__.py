"""Database and external persistence sink adapters."""

from coffee_etl.adapters.sinks.circuit_breaker import CircuitBreaker, CircuitState
from coffee_etl.adapters.sinks.config import TableWriteConfig, resolve_table_write_config
from coffee_etl.adapters.sinks.sql_batch import SqlBatchSink

__all__ = [
    "CircuitBreaker",
    "CircuitState",
    "SqlBatchSink",
    "TableWriteConfig",
    "resolve_table_write_config",
]
