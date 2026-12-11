"""Non-blocking JSON document parser backed by orjson."""

from __future__ import annotations

import asyncio
from typing import Any, cast

import orjson

from coffee_etl.core.contracts import Stage
from coffee_etl.core.exceptions import PermanentError
from coffee_etl.extract.executor import ParseExecutor


class JSONDocument:
    """Wrapper around orjson-decoded payload with safe dot-path navigation."""

    def __init__(self, data: Any) -> None:
        self.data = data

    @classmethod
    def parse(cls, raw: bytes | str) -> JSONDocument:
        """Synchronously parse JSON bytes or str; raises PermanentError on invalid JSON."""
        try:
            parsed = orjson.loads(raw)
        except orjson.JSONDecodeError as exc:
            raise PermanentError(
                f"Invalid JSON document: {exc}",
                stage=Stage.MAP,
                code="JSON_DECODE_ERROR",
                cause=exc,
            ) from exc
        return cls(parsed)

    @classmethod
    async def parse_async(
        cls,
        raw: bytes | str,
        *,
        executor: ParseExecutor | None = None,
    ) -> JSONDocument:
        """Parse JSON in a bounded ParseExecutor (or asyncio.to_thread) without blocking loop."""
        if executor is not None:
            return await executor.run(cls.parse, raw)
        return await asyncio.to_thread(cls.parse, raw)

    def get(self, path: str, default: Any = None) -> Any:
        """Safely read nested dict keys or list indices via dot-separated path (e.g. 'a.b.0.c')."""
        if not path:
            return self.data
        current: Any = self.data
        for part in path.split("."):
            if isinstance(current, dict):
                mapping = cast(dict[str, Any], current)
                if part not in mapping:
                    return default
                current = mapping[part]
            elif isinstance(current, list):
                seq = cast(list[Any], current)
                if not part.isdigit():
                    return default
                idx = int(part)
                if idx < 0 or idx >= len(seq):
                    return default
                current = seq[idx]
            else:
                return default
        return current
