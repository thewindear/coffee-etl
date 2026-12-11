"""Pluggable external adapters (sources, resolvers, sinks, audit)."""

from coffee_etl.adapters.audit import (
    DbGuardedAuditSink,
    LocalJsonlAuditSink,
    LocalSqliteAuditSink,
    StructlogAuditSink,
)
from coffee_etl.adapters.resolvers import (
    CompositeResolver,
    FileResolver,
    HttpResolver,
    InlineResolver,
    ObjectStorageReadClient,
    OssObjectData,
    OssResolver,
)
from coffee_etl.adapters.sinks import (
    CircuitBreaker,
    CircuitState,
    SqlBatchSink,
    TableWriteConfig,
    resolve_table_write_config,
)
from coffee_etl.adapters.sources import (
    CheckpointStore,
    FileCheckpointStore,
    HttpPollSource,
    KafkaSource,
    MemoryCheckpointStore,
    ObjectStorageListClient,
    OssObjectMeta,
    OssScanSource,
    PartitionOffsetTracker,
    PushSource,
    RedisStreamSource,
)

__all__ = [
    "CheckpointStore",
    "CircuitBreaker",
    "CircuitState",
    "CompositeResolver",
    "DbGuardedAuditSink",
    "FileCheckpointStore",
    "FileResolver",
    "HttpPollSource",
    "HttpResolver",
    "InlineResolver",
    "KafkaSource",
    "LocalJsonlAuditSink",
    "LocalSqliteAuditSink",
    "MemoryCheckpointStore",
    "ObjectStorageListClient",
    "ObjectStorageReadClient",
    "OssObjectData",
    "OssObjectMeta",
    "OssResolver",
    "OssScanSource",
    "PartitionOffsetTracker",
    "PushSource",
    "RedisStreamSource",
    "SqlBatchSink",
    "StructlogAuditSink",
    "TableWriteConfig",
    "resolve_table_write_config",
]
