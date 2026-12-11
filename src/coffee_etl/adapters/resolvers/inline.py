"""Inline PayloadResolver returning bytes already embedded in PayloadRef."""

from __future__ import annotations

from coffee_etl.core.contracts import PayloadRef, Stage
from coffee_etl.core.exceptions import PermanentError


class InlineResolver:
    """Resolves `PayloadRef.inline_bytes` without external IO."""

    async def resolve(self, ref: PayloadRef) -> bytes:
        if ref.inline_bytes is None:
            raise PermanentError(
                f"Missing inline_bytes for uri={ref.uri}",
                stage=Stage.FETCH,
                code="MISSING_INLINE_BYTES",
            )
        return ref.inline_bytes

    async def close(self) -> None:
        return None
