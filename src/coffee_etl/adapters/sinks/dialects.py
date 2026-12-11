"""Dialect-specific SQL statement builders for PostgreSQL, MySQL, and SQLite."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from coffee_etl.adapters.sinks.config import TableWriteConfig
from coffee_etl.core.contracts import WriteMode


def _resolve_update_columns(
    rows: Sequence[dict[str, Any]],
    config: TableWriteConfig,
) -> list[str]:
    if config.update_fields is not None:
        return [col for col in config.update_fields if col not in config.conflict_keys]
    if not rows:
        return []
    return [col for col in rows[0] if col not in config.conflict_keys]


def build_batch_write_stmt(
    table: sa.Table,
    rows: Sequence[dict[str, Any]],
    config: TableWriteConfig,
    dialect_name: str,
) -> sa.Insert[Any]:
    """Build a SQLAlchemy Core Insert/Upsert/Insert-Ignore statement for `dialect_name`."""
    dialect = dialect_name.lower()
    if config.write_mode == WriteMode.INSERT:
        return sa.insert(table)

    if config.write_mode == WriteMode.INSERT_IGNORE:
        if dialect.startswith("postgres"):
            return pg_insert(table).on_conflict_do_nothing(
                index_elements=list(config.conflict_keys)
            )
        if dialect.startswith("sqlite"):
            return sqlite_insert(table).on_conflict_do_nothing(
                index_elements=list(config.conflict_keys)
            )
        if dialect.startswith("mysql"):
            return mysql_insert(table).prefix_with("IGNORE")
        raise ValueError(f"Unsupported dialect for insert_ignore: {dialect_name!r}")

    if config.write_mode == WriteMode.UPSERT:
        update_cols = _resolve_update_columns(rows, config)
        if not update_cols:
            return build_batch_write_stmt(
                table,
                rows,
                TableWriteConfig(
                    table_name=config.table_name,
                    write_mode=WriteMode.INSERT_IGNORE,
                    conflict_keys=config.conflict_keys,
                ),
                dialect_name,
            )

        if dialect.startswith("postgres"):
            stmt_pg = pg_insert(table)
            set_pg = {col: stmt_pg.excluded[col] for col in update_cols}
            where_pg = (
                stmt_pg.excluded[config.version_field] >= table.c[config.version_field]
                if config.version_field
                else None
            )
            return stmt_pg.on_conflict_do_update(
                index_elements=list(config.conflict_keys),
                set_=set_pg,
                where=where_pg,
            )

        if dialect.startswith("sqlite"):
            stmt_sq = sqlite_insert(table)
            set_sq = {col: stmt_sq.excluded[col] for col in update_cols}
            where_sq = (
                stmt_sq.excluded[config.version_field] >= table.c[config.version_field]
                if config.version_field
                else None
            )
            return stmt_sq.on_conflict_do_update(
                index_elements=list(config.conflict_keys),
                set_=set_sq,
                where=where_sq,
            )

        if dialect.startswith("mysql"):
            stmt_my = mysql_insert(table)
            if config.version_field:
                ver = config.version_field
                set_my = {
                    col: sa.case(
                        (stmt_my.inserted[ver] >= table.c[ver], stmt_my.inserted[col]),
                        else_=table.c[col],
                    )
                    for col in update_cols
                }
            else:
                set_my = {col: stmt_my.inserted[col] for col in update_cols}
            return stmt_my.on_duplicate_key_update(**set_my)

        raise ValueError(f"Unsupported dialect for upsert: {dialect_name!r}")

    raise ValueError(f"build_batch_write_stmt does not handle write_mode={config.write_mode!r}")
