"""OSS/S3 lazy PayloadResolver with streaming mode for large objects."""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Protocol
from urllib.parse import urlparse

from coffee_etl.core.contracts import PayloadRef, Stage
from coffee_etl.core.exceptions import PermanentError, TransientError


@dataclass(frozen=True)
class OssObjectData:
    """Object response returned by an ObjectStorageReadClient."""

    content_length: int
    body: bytes | AsyncIterator[bytes]


class ObjectStorageReadClient(Protocol):
    """Minimal async object read protocol for OSS/S3 lazy downloading."""

    async def get_object(self, bucket: str, key: str) -> OssObjectData: ...

    async def close(self) -> None: ...


class OssResolver:
    """Lazily downloads OSS/S3 objects; switches to AsyncIterator[bytes] above threshold."""

    def __init__(
        self,
        *,
        client: ObjectStorageReadClient,
        stream_threshold_bytes: int = 4 * 1024 * 1024,
        chunk_size: int = 65536,
    ) -> None:
        self._client = client
        self._stream_threshold_bytes = stream_threshold_bytes
        self._chunk_size = chunk_size

    @staticmethod
    def _parse_uri(uri: str) -> tuple[str, str]:
        parsed = urlparse(uri)
        bucket = parsed.netloc
        key = parsed.path.lstrip("/")
        if not bucket or not key:
            raise PermanentError(
                f"Invalid OSS/S3 uri: {uri!r}",
                stage=Stage.FETCH,
                code="INVALID_OSS_URI",
            )
        return bucket, key

    async def resolve(self, ref: PayloadRef) -> bytes | AsyncIterator[bytes]:
        bucket, key = self._parse_uri(ref.uri)
        try:
            obj = await self._client.get_object(bucket, key)
        except (PermanentError, TransientError):
            raise
        except Exception as exc:
            msg = str(exc).lower()
            if "nosuchkey" in msg or "404" in msg or "not found" in msg:
                raise PermanentError(
                    f"OSS object not found: {ref.uri}",
                    stage=Stage.FETCH,
                    code="OSS_NOT_FOUND",
                    cause=exc,
                ) from exc
            raise TransientError(
                f"OSS transient error for {ref.uri}: {exc}",
                stage=Stage.FETCH,
                code="OSS_TRANSIENT_ERROR",
                cause=exc,
            ) from exc

        total_size = ref.size_bytes if ref.size_bytes is not None else obj.content_length
        if total_size > self._stream_threshold_bytes:
            if isinstance(obj.body, bytes):
                return self._chunk_bytes(obj.body)
            return obj.body

        if isinstance(obj.body, bytes):
            return obj.body
        chunks: list[bytes] = []
        async for chunk in obj.body:
            chunks.append(chunk)
        return b"".join(chunks)

    async def _chunk_bytes(self, data: bytes) -> AsyncIterator[bytes]:
        for idx in range(0, len(data), self._chunk_size):
            yield data[idx : idx + self._chunk_size]

    async def close(self) -> None:
        await self._client.close()
