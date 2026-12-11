"""Local filesystem PayloadResolver with streaming switch for large files."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from urllib.parse import unquote, urlparse

from coffee_etl.core.contracts import PayloadRef, Stage
from coffee_etl.core.exceptions import PermanentError


class FileResolver:
    """Reads local files asynchronously; switches to chunked stream above threshold."""

    def __init__(
        self,
        *,
        stream_threshold_bytes: int = 4 * 1024 * 1024,
        chunk_size: int = 65536,
    ) -> None:
        self._stream_threshold_bytes = stream_threshold_bytes
        self._chunk_size = chunk_size

    @staticmethod
    def _to_path(ref: PayloadRef) -> Path:
        if ref.uri.startswith("file://"):
            parsed = urlparse(ref.uri)
            return Path(unquote(parsed.path))
        return Path(ref.uri)

    async def resolve(self, ref: PayloadRef) -> bytes | AsyncIterator[bytes]:
        path = self._to_path(ref)
        exists = await asyncio.to_thread(path.is_file)
        if not exists:
            raise PermanentError(
                f"Local file not found: {path}",
                stage=Stage.FETCH,
                code="FILE_NOT_FOUND",
            )

        size = await asyncio.to_thread(lambda: path.stat().st_size)
        if size > self._stream_threshold_bytes:
            return self._stream_file(path)
        return await asyncio.to_thread(path.read_bytes)

    async def _stream_file(self, path: Path) -> AsyncIterator[bytes]:
        with path.open("rb") as fh:
            while True:
                chunk = await asyncio.to_thread(fh.read, self._chunk_size)
                if not chunk:
                    break
                yield chunk

    async def close(self) -> None:
        return None
