"""SQLAlchemy 2.0 Async Core batch persistence sink for MySQL, PostgreSQL, and SQLite."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import sqlalchemy as sa
from pydantic import BaseModel
from sqlalchemy import exc as sa_exc
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

from coffee_etl.adapters.sinks.circuit_breaker import CircuitBreaker
from coffee_etl.adapters.sinks.config import TableWriteConfig, resolve_table_write_config
from coffee_etl.adapters.sinks.dialects import build_batch_write_stmt
from coffee_etl.core.contracts import Stage, WriteMode, resolve_table_name
from coffee_etl.core.exceptions import (
    BatchPartialFailureError,
    PermanentError,
    TransientError,
)


def _is_transient_db_error(exc: Exception) -> bool:
    if isinstance(exc, TransientError):
        return True
    if isinstance(exc, (TimeoutError, ConnectionError, OSError)):
        return True
    if isinstance(exc, (sa_exc.TimeoutError, sa_exc.InterfaceError)):
        return True
    if isinstance(exc, sa_exc.OperationalError):
        msg = str(exc).lower()
        permanent_markers = ("no such table", "no such column", "unknown column", "syntax error")
        return not any(marker in msg for marker in permanent_markers)
    return bool(isinstance(exc, sa_exc.DBAPIError) and exc.connection_invalidated)


def _extract_conflict_key(
    row: Mapping[str, Any], conflict_keys: tuple[str, ...]
) -> tuple[Any, ...]:
    return tuple(row[k] for k in conflict_keys)


class SqlBatchSink:
    """High-throughput async SQLAlchemy Core Sink with WriteMode, Bisect, and CircuitBreaker."""

    def __init__(
        self,
        url: str | None = None,
        *,
        async_engine: AsyncEngine | None = None,
        table_configs: Mapping[str, TableWriteConfig] | None = None,
        circuit_breaker: CircuitBreaker | None = None,
        bisect_on_error: bool = True,
        echo: bool = False,
        **engine_kwargs: Any,
    ) -> None:
        if (url is None) == (async_engine is None):
            raise ValueError("Provide exactly one of `url` or `async_engine`")

        if async_engine is not None:
            self._engine = async_engine
            self._owns_engine = False
        else:
            assert url is not None
            self._engine = create_async_engine(url, echo=echo, **engine_kwargs)
            self._owns_engine = True

        self._table_configs = dict(table_configs or {})
        self._circuit_breaker = circuit_breaker or CircuitBreaker()
        self._bisect_on_error = bisect_on_error
        self._reflected_tables: dict[str, sa.Table] = {}

    @property
    def engine(self) -> AsyncEngine:
        return self._engine

    @property
    def circuit_breaker(self) -> CircuitBreaker:
        return self._circuit_breaker

    async def validate_schemas(self, models: Sequence[type[BaseModel]]) -> None:
        """Read-only startup check verifying target tables and model columns exist (no DDL)."""
        async with self._engine.connect() as conn:
            for model_cls in models:
                cfg = resolve_table_write_config(model_cls, overrides=self._table_configs)
                sa_table = await self._get_or_reflect_table(conn, cfg.table_name)
                db_cols = set(sa_table.c.keys())
                model_cols = set(model_cls.model_fields.keys())
                missing = sorted(model_cols - db_cols)
                if missing:
                    raise PermanentError(
                        f"Schema mismatch for table '{cfg.table_name}': missing columns {missing}",
                        stage=Stage.LOAD,
                        code="SCHEMA_MISMATCH",
                    )

    async def write_batch(self, table: str, rows: Sequence[BaseModel]) -> None:
        """Persist a batch of Pydantic models using configured WriteMode and safeguards."""
        if not rows:
            return

        self._circuit_breaker.before_call()
        cfg = resolve_table_write_config(rows[0], overrides=self._table_configs)
        if cfg.table_name != table:
            cfg = TableWriteConfig(
                table_name=table,
                write_mode=cfg.write_mode,
                conflict_keys=cfg.conflict_keys,
                version_field=cfg.version_field,
                update_fields=cfg.update_fields,
            )

        dicts = [row.model_dump() for row in rows]
        try:
            async with self._engine.begin() as conn:
                sa_table = await self._get_or_reflect_table(conn, table)
                await self._execute_chunk(conn, sa_table, dicts, cfg)
            self._circuit_breaker.record_success()
        except Exception as exc:
            if _is_transient_db_error(exc):
                self._circuit_breaker.record_failure()
                if isinstance(exc, TransientError):
                    raise
                raise TransientError(
                    f"Transient DB error writing table={table}: {exc}",
                    stage=Stage.LOAD,
                    code="DB_TRANSIENT_ERROR",
                    cause=exc,
                ) from exc

            if isinstance(exc, PermanentError):
                raise

            if not self._bisect_on_error or len(dicts) <= 1:
                raise PermanentError(
                    f"Permanent DB error writing table={table}: {exc}",
                    stage=Stage.LOAD,
                    code="DB_WRITE_ERROR",
                    cause=exc,
                ) from exc

            # Batch bisect: isolate failing rows so valid rows in the same batch still commit.
            failed_indices: dict[int, Exception] = {}
            await self._bisect_write(table, dicts, 0, cfg, failed_indices)
            if failed_indices:
                raise BatchPartialFailureError(
                    f"Batch bisect isolated {len(failed_indices)} failing row(s) in table={table}",
                    failed_indices=failed_indices,
                ) from exc

    async def flush(self) -> None:
        """No-op for SqlBatchSink (batches are committed per write_batch call)."""

    async def close(self) -> None:
        """Dispose owned AsyncEngine connection pool."""
        if self._owns_engine:
            await self._engine.dispose()

    async def _get_or_reflect_table(
        self,
        conn: AsyncConnection,
        table_name: str,
    ) -> sa.Table:
        cached = self._reflected_tables.get(table_name)
        if cached is not None:
            return cached

        try:
            reflected = await conn.run_sync(
                lambda sync_conn: sa.Table(
                    table_name,
                    sa.MetaData(),
                    autoload_with=sync_conn,
                )
            )
        except sa_exc.NoSuchTableError as exc:
            raise PermanentError(
                f"Target table '{table_name}' does not exist in database",
                stage=Stage.LOAD,
                code="SCHEMA_MISMATCH",
                cause=exc,
            ) from exc

        self._reflected_tables[table_name] = reflected
        return reflected

    async def _execute_chunk(
        self,
        conn: AsyncConnection,
        sa_table: sa.Table,
        rows: list[dict[str, Any]],
        cfg: TableWriteConfig,
    ) -> None:
        if cfg.write_mode == WriteMode.MERGE_BY_SELECT:
            await self._execute_merge_by_select(conn, sa_table, rows, cfg)
            return

        stmt = build_batch_write_stmt(sa_table, rows, cfg, conn.dialect.name)
        await conn.execute(stmt, rows)

    async def _execute_merge_by_select(
        self,
        conn: AsyncConnection,
        sa_table: sa.Table,
        rows: list[dict[str, Any]],
        cfg: TableWriteConfig,
    ) -> None:
        deduped = self._dedupe_batch_rows(rows, cfg)
        if not deduped:
            return

        keys_list = [_extract_conflict_key(r, cfg.conflict_keys) for r in deduped]
        select_cols: list[sa.ColumnElement[Any]] = [sa_table.c[k] for k in cfg.conflict_keys]
        if cfg.version_field:
            select_cols.append(sa_table.c[cfg.version_field])

        if len(cfg.conflict_keys) == 1:
            col = sa_table.c[cfg.conflict_keys[0]]
            where_clause = col.in_([k[0] for k in keys_list])
        else:
            where_clause = sa.tuple_(*(sa_table.c[k] for k in cfg.conflict_keys)).in_(keys_list)

        result = await conn.execute(sa.select(*select_cols).where(where_clause))
        existing_map: dict[tuple[Any, ...], Any] = {}
        key_len = len(cfg.conflict_keys)
        for db_row in result.fetchall():
            k_tuple = tuple(db_row[:key_len])
            db_ver = db_row[key_len] if cfg.version_field else True
            existing_map[k_tuple] = db_ver

        to_insert: list[dict[str, Any]] = []
        to_update: list[dict[str, Any]] = []
        for row in deduped:
            k_tuple = _extract_conflict_key(row, cfg.conflict_keys)
            if k_tuple not in existing_map:
                to_insert.append(row)
            elif cfg.version_field:
                db_ver = existing_map[k_tuple]
                if db_ver is None or row[cfg.version_field] >= db_ver:
                    to_update.append(row)
            else:
                to_update.append(row)

        if to_insert:
            await conn.execute(sa.insert(sa_table), to_insert)

        if to_update:
            update_cols = (
                [c for c in cfg.update_fields if c not in cfg.conflict_keys]
                if cfg.update_fields is not None
                else [c for c in to_update[0] if c not in cfg.conflict_keys]
            )
            if not update_cols:
                return

            update_stmt = (
                sa.update(sa_table)
                .where(
                    sa.and_(
                        *(sa_table.c[k] == sa.bindparam(f"_k_{k}") for k in cfg.conflict_keys)
                    )
                )
                .values({col: sa.bindparam(f"_v_{col}") for col in update_cols})
            )
            params = [
                {
                    **{f"_k_{k}": row[k] for k in cfg.conflict_keys},
                    **{f"_v_{col}": row[col] for col in update_cols},
                }
                for row in to_update
            ]
            await conn.execute(update_stmt, params)

    @staticmethod
    def _dedupe_batch_rows(
        rows: list[dict[str, Any]],
        cfg: TableWriteConfig,
    ) -> list[dict[str, Any]]:
        by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in rows:
            k_tuple = _extract_conflict_key(row, cfg.conflict_keys)
            prev = by_key.get(k_tuple)
            if prev is None:
                by_key[k_tuple] = row
            elif cfg.version_field:
                if row[cfg.version_field] >= prev[cfg.version_field]:
                    by_key[k_tuple] = row
            else:
                by_key[k_tuple] = row
        return list(by_key.values())

    async def _bisect_write(
        self,
        table: str,
        chunk: list[dict[str, Any]],
        offset: int,
        cfg: TableWriteConfig,
        failed_indices: dict[int, Exception],
    ) -> None:
        if not chunk:
            return
        try:
            async with self._engine.begin() as conn:
                sa_table = await self._get_or_reflect_table(conn, table)
                await self._execute_chunk(conn, sa_table, chunk, cfg)
        except Exception as exc:
            if _is_transient_db_error(exc):
                self._circuit_breaker.record_failure()
                raise TransientError(
                    f"Transient DB error during bisect on table={table}: {exc}",
                    stage=Stage.LOAD,
                    code="DB_TRANSIENT_ERROR",
                    cause=exc,
                ) from exc

            if len(chunk) == 1:
                failed_indices[offset] = PermanentError(
                    f"Row {offset} failed on table={table}: {exc}",
                    stage=Stage.LOAD,
                    code="ROW_WRITE_ERROR",
                    cause=exc,
                )
                return

            mid = len(chunk) // 2
            await self._bisect_write(table, chunk[:mid], offset, cfg, failed_indices)
            await self._bisect_write(table, chunk[mid:], offset + mid, cfg, failed_indices)


__all__ = ["SqlBatchSink", "resolve_table_name"]
