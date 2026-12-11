"""HTTP polling TaskSource with cursor-based CheckpointStore resume."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from typing import Any

import httpx

from coffee_etl.adapters.sources.checkpoint import CheckpointStore
from coffee_etl.core.contracts import Stage, TaskEnvelope
from coffee_etl.core.exceptions import PermanentError, TransientError

PageParser = Callable[[httpx.Response], tuple[Sequence[TaskEnvelope], str | None]]


class HttpPollSource:
    """Polls a paginated HTTP endpoint and persists cursor checkpoints."""

    def __init__(
        self,
        *,
        url: str,
        page_parser: PageParser,
        client: httpx.AsyncClient | None = None,
        checkpoint_store: CheckpointStore | None = None,
        checkpoint_key: str = "http_poll",
        cursor_param: str = "cursor",
        extra_params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        poll_interval_sec: float = 1.0,
        max_pages: int | None = None,
        stop_when_exhausted: bool = True,
        timeout_sec: float = 30.0,
    ) -> None:
        self._url = url
        self._page_parser = page_parser
        self._client = client or httpx.AsyncClient(timeout=timeout_sec)
        self._owns_client = client is None
        self._checkpoint_store = checkpoint_store
        self._checkpoint_key = checkpoint_key
        self._cursor_param = cursor_param
        self._extra_params = dict(extra_params or {})
        self._headers = dict(headers or {})
        self._poll_interval_sec = poll_interval_sec
        self._max_pages = max_pages
        self._stop_when_exhausted = stop_when_exhausted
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

            params = dict(self._extra_params)
            if cursor is not None:
                params[self._cursor_param] = cursor

            try:
                resp = await self._client.get(self._url, params=params, headers=self._headers)
            except httpx.HTTPError as exc:
                raise TransientError(
                    f"HTTP poll request error: {exc}",
                    stage=Stage.FETCH,
                    code="HTTP_POLL_TRANSIENT",
                    cause=exc,
                ) from exc

            if resp.status_code == 429 or resp.status_code >= 500:
                raise TransientError(
                    f"HTTP poll temporary status {resp.status_code}",
                    stage=Stage.FETCH,
                    code="HTTP_POLL_TRANSIENT",
                )
            if resp.status_code >= 400:
                raise PermanentError(
                    f"HTTP poll client error {resp.status_code}",
                    stage=Stage.FETCH,
                    code="HTTP_POLL_CLIENT_ERROR",
                )

            envelopes, next_cursor = self._page_parser(resp)
            pages += 1

            for env in envelopes:
                if self._closed:
                    return
                yield env

            if next_cursor is not None:
                cursor = next_cursor
                if self._checkpoint_store is not None:
                    await self._checkpoint_store.save(self._checkpoint_key, cursor)
            elif self._stop_when_exhausted:
                break

            if self._max_pages is not None and pages >= self._max_pages:
                break
            if self._poll_interval_sec > 0:
                await asyncio.sleep(self._poll_interval_sec)

    async def ack(self, envelope: TaskEnvelope) -> None:
        _ = envelope

    async def nack(self, envelope: TaskEnvelope, *, requeue: bool = True) -> None:
        _ = (envelope, requeue)

    async def close(self) -> None:
        self._closed = True
        if self._owns_client:
            await self._client.aclose()
        if self._checkpoint_store is not None:
            await self._checkpoint_store.close()
