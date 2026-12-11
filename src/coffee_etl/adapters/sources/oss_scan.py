"""OSS/S3 bucket scanning TaskSource emitting lazy PayloadRefs without downloading bodies."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from typing import Protocol

from coffee_etl.adapters.sources.checkpoint import CheckpointStore
from coffee_etl.core.contracts import PayloadRef, TaskEnvelope


@dataclass(frozen=True)
class OssObjectMeta:
    """Lightweight object metadata returned during bucket listing."""

    key: str
    size: int = 0
    etag: str | None = None


class ObjectStorageListClient(Protocol):
    """Minimal async object listing protocol for OSS/S3 scanning."""

    async def list_objects(
        self,
        bucket: str,
        *,
        prefix: str = "",
        start_after: str | None = None,
        max_keys: int = 1000,
    ) -> Sequence[OssObjectMeta]: ...

    async def close(self) -> None: ...


class OssScanSource:
    """Scans an OSS/S3 prefix and emits lightweight TaskEnvelopes with CheckpointStore resume.

    Never downloads object contents during scan; actual bytes are fetched lazily by OssResolver.
    """

    def __init__(
        self,
        *,
        bucket: str,
        prefix: str = "",
        client: ObjectStorageListClient,
        checkpoint_store: CheckpointStore | None = None,
        checkpoint_key: str | None = None,
        scheme: str = "oss",
        max_keys: int = 1000,
        max_pages: int | None = None,
    ) -> None:
        self._bucket = bucket
        self._prefix = prefix
        self._client = client
        self._checkpoint_store = checkpoint_store
        self._checkpoint_key = checkpoint_key or f"oss_scan:{bucket}:{prefix}"
        self._scheme = scheme
        self._max_keys = max_keys
        self._max_pages = max_pages
        self._closed = False

    async def fetch(self) -> AsyncIterator[TaskEnvelope]:
        cursor = (
            await self._checkpoint_store.load(self._checkpoint_key)
            if self._checkpoint_store is not None
            else None
        )
        pages = 0

        while not self._closed:
            if self._max_pages is not None and pages >= self._max_pages:
                break

            objects = await self._client.list_objects(
                self._bucket,
                prefix=self._prefix,
                start_after=cursor,
                max_keys=self._max_keys,
            )
            pages += 1
            if not objects:
                break

            for obj in objects:
                if self._closed:
                    return
                uri = f"{self._scheme}://{self._bucket}/{obj.key.lstrip('/')}"
                yield TaskEnvelope(
                    envelope_id=f"{self._bucket}:{obj.key}",
                    raw_ref=uri,
                    size_bytes=obj.size,
                    payload_ref=PayloadRef(
                        scheme=self._scheme,
                        uri=uri,
                        size_bytes=obj.size,
                        metadata={"etag": obj.etag} if obj.etag else {},
                    ),
                    meta={"oss_key": obj.key},
                )
                cursor = obj.key

            if self._checkpoint_store is not None and cursor is not None:
                await self._checkpoint_store.save(self._checkpoint_key, cursor)

            if len(objects) < self._max_keys:
                break

    async def ack(self, envelope: TaskEnvelope) -> None:
        key = envelope.meta.get("oss_key")
        if self._checkpoint_store is not None and isinstance(key, str):
            await self._checkpoint_store.save(self._checkpoint_key, key)

    async def nack(self, envelope: TaskEnvelope, *, requeue: bool = True) -> None:
        _ = (envelope, requeue)

    async def close(self) -> None:
        self._closed = True
        await self._client.close()
        if self._checkpoint_store is not None:
            await self._checkpoint_store.close()
