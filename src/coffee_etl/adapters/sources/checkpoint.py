"""Checkpoint persistence protocol and built-in memory/file stores."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Protocol, runtime_checkable


@runtime_checkable
class CheckpointStore(Protocol):
    """Stores and loads opaque cursor strings for polling/scanning sources."""

    async def load(self, key: str) -> str | None: ...

    async def save(self, key: str, cursor: str) -> None: ...

    async def close(self) -> None: ...


class MemoryCheckpointStore:
    """In-memory CheckpointStore for unit tests and single-run jobs."""

    def __init__(self, initial: dict[str, str] | None = None) -> None:
        self._data: dict[str, str] = dict(initial or {})
        self.closed: bool = False

    async def load(self, key: str) -> str | None:
        return self._data.get(key)

    async def save(self, key: str, cursor: str) -> None:
        self._data[key] = cursor

    async def close(self) -> None:
        self.closed = True


class FileCheckpointStore:
    """JSON file-backed CheckpointStore using atomic temp-file replacement."""

    def __init__(self, path: Path | str) -> None:
        self._path = Path(path)
        self._lock = asyncio.Lock()
        self.closed: bool = False

    async def load(self, key: str) -> str | None:
        async with self._lock:
            data = await asyncio.to_thread(self._read_sync)
            return data.get(key)

    async def save(self, key: str, cursor: str) -> None:
        async with self._lock:
            await asyncio.to_thread(self._write_sync, key, cursor)

    async def close(self) -> None:
        self.closed = True

    def _read_sync(self) -> dict[str, str]:
        if not self._path.exists():
            return {}
        raw = self._path.read_text(encoding="utf-8")
        if not raw.strip():
            return {}
        parsed = json.loads(raw)
        return {str(k): str(v) for k, v in parsed.items()}

    def _write_sync(self, key: str, cursor: str) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        data = self._read_sync()
        data[key] = cursor
        tmp_path = self._path.with_suffix(self._path.suffix + ".tmp")
        tmp_path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp_path.replace(self._path)
