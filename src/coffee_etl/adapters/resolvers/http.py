"""HTTP lazy PayloadResolver with transient vs permanent status classification."""

from __future__ import annotations

from collections.abc import Mapping

import httpx

from coffee_etl.core.contracts import PayloadRef, Stage
from coffee_etl.core.exceptions import PermanentError, TransientError


class HttpResolver:
    """Fetches remote HTTP/HTTPS payloads on demand via httpx.AsyncClient."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient | None = None,
        headers: Mapping[str, str] | None = None,
        timeout_sec: float = 30.0,
    ) -> None:
        self._client = client or httpx.AsyncClient(timeout=timeout_sec)
        self._owns_client = client is None
        self._headers = dict(headers or {})

    async def resolve(self, ref: PayloadRef) -> bytes:
        try:
            resp = await self._client.get(ref.uri, headers=self._headers)
        except httpx.HTTPError as exc:
            raise TransientError(
                f"HTTP fetch transient error for {ref.uri}: {exc}",
                stage=Stage.FETCH,
                code="HTTP_TRANSIENT_ERROR",
                cause=exc,
            ) from exc

        if resp.status_code == 429 or resp.status_code >= 500:
            raise TransientError(
                f"HTTP {resp.status_code} fetching {ref.uri}",
                stage=Stage.FETCH,
                code="HTTP_TRANSIENT_ERROR",
            )
        if resp.status_code >= 400:
            raise PermanentError(
                f"HTTP {resp.status_code} client error fetching {ref.uri}",
                stage=Stage.FETCH,
                code="HTTP_CLIENT_ERROR",
            )
        return resp.content

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()
