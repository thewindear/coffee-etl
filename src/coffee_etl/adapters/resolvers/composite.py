"""Scheme-routing CompositeResolver dispatching to registered PayloadResolvers."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping

from coffee_etl.core.contracts import PayloadRef, Stage
from coffee_etl.core.exceptions import PermanentError
from coffee_etl.core.protocols import PayloadResolver


class CompositeResolver:
    """Routes PayloadRef.resolve() calls by `ref.scheme`."""

    def __init__(self, resolvers: Mapping[str, PayloadResolver]) -> None:
        self._resolvers: dict[str, PayloadResolver] = {
            k.lower(): v for k, v in resolvers.items()
        }

    def register(self, scheme: str, resolver: PayloadResolver) -> None:
        self._resolvers[scheme.lower()] = resolver

    async def resolve(self, ref: PayloadRef) -> bytes | AsyncIterator[bytes]:
        target = self._resolvers.get(ref.scheme.lower())
        if target is None:
            raise PermanentError(
                f"No PayloadResolver registered for scheme={ref.scheme!r}",
                stage=Stage.FETCH,
                code="UNSUPPORTED_SCHEME",
            )
        return await target.resolve(ref)

    async def close(self) -> None:
        seen: set[int] = set()
        for resolver in self._resolvers.values():
            rid = id(resolver)
            if rid not in seen:
                seen.add(rid)
                await resolver.close()
