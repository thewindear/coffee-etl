"""Task source adapters (Kafka, Redis Streams, HTTP poll, OSS scan, Push)."""

from coffee_etl.adapters.sources.checkpoint import (
    CheckpointStore,
    FileCheckpointStore,
    MemoryCheckpointStore,
)
from coffee_etl.adapters.sources.http_poll import HttpPollSource, PageParser
from coffee_etl.adapters.sources.kafka import KafkaConsumerLike, KafkaSource
from coffee_etl.adapters.sources.offset_tracker import PartitionOffsetTracker
from coffee_etl.adapters.sources.oss_scan import (
    ObjectStorageListClient,
    OssObjectMeta,
    OssScanSource,
)
from coffee_etl.adapters.sources.push import AckCallback, NackCallback, PushSource
from coffee_etl.adapters.sources.redis_stream import RedisStreamClientLike, RedisStreamSource

__all__ = [
    "AckCallback",
    "CheckpointStore",
    "FileCheckpointStore",
    "HttpPollSource",
    "KafkaConsumerLike",
    "KafkaSource",
    "MemoryCheckpointStore",
    "NackCallback",
    "ObjectStorageListClient",
    "OssObjectMeta",
    "OssScanSource",
    "PageParser",
    "PartitionOffsetTracker",
    "PushSource",
    "RedisStreamClientLike",
    "RedisStreamSource",
]
