"""Dialect compilation tests for PostgreSQL, MySQL, and SQLite statements."""

from __future__ import annotations

import sqlalchemy as sa
from sqlalchemy.dialects import mysql, postgresql, sqlite

from coffee_etl.adapters.sinks.config import TableWriteConfig
from coffee_etl.adapters.sinks.dialects import build_batch_write_stmt
from coffee_etl.core.contracts import WriteMode


def _products_table() -> sa.Table:
    md = sa.MetaData()
    return sa.Table(
        "products",
        md,
        sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("biz_id", sa.String(64), unique=True),
        sa.Column("title", sa.String(128)),
        sa.Column("version", sa.Integer),
    )


def test_postgresql_upsert_with_version_guard_and_insert_ignore() -> None:
    table = _products_table()
    rows = [{"biz_id": "p1", "title": "Coffee", "version": 2}]

    upsert_cfg = TableWriteConfig(
        table_name="products",
        write_mode=WriteMode.UPSERT,
        conflict_keys=("biz_id",),
        version_field="version",
    )
    stmt = build_batch_write_stmt(table, rows, upsert_cfg, "postgresql")
    compiled = str(stmt.compile(dialect=postgresql.dialect()))
    assert "ON CONFLICT (biz_id) DO UPDATE SET" in compiled
    assert "WHERE excluded.version >= products.version" in compiled

    ignore_cfg = TableWriteConfig(
        table_name="products",
        write_mode=WriteMode.INSERT_IGNORE,
        conflict_keys=("biz_id",),
    )
    ignore_sql = str(
        build_batch_write_stmt(table, rows, ignore_cfg, "postgresql").compile(
            dialect=postgresql.dialect()
        )
    )
    assert "ON CONFLICT (biz_id) DO NOTHING" in ignore_sql


def test_mysql_upsert_with_version_guard_and_insert_ignore() -> None:
    table = _products_table()
    rows = [{"biz_id": "p1", "title": "Coffee", "version": 2}]

    upsert_cfg = TableWriteConfig(
        table_name="products",
        write_mode=WriteMode.UPSERT,
        conflict_keys=("biz_id",),
        version_field="version",
    )
    stmt = build_batch_write_stmt(table, rows, upsert_cfg, "mysql")
    compiled = str(stmt.compile(dialect=mysql.dialect()))
    assert "ON DUPLICATE KEY UPDATE" in compiled
    assert "CASE WHEN (VALUES(version) >= products.version)" in compiled

    ignore_cfg = TableWriteConfig(
        table_name="products",
        write_mode=WriteMode.INSERT_IGNORE,
        conflict_keys=("biz_id",),
    )
    ignore_sql = str(
        build_batch_write_stmt(table, rows, ignore_cfg, "mysql").compile(
            dialect=mysql.dialect()
        )
    )
    assert "INSERT IGNORE INTO products" in ignore_sql


def test_sqlite_upsert_compiles() -> None:
    table = _products_table()
    rows = [{"biz_id": "p1", "title": "Coffee", "version": 2}]
    upsert_cfg = TableWriteConfig(
        table_name="products",
        write_mode=WriteMode.UPSERT,
        conflict_keys=("biz_id",),
        version_field="version",
    )
    compiled = str(
        build_batch_write_stmt(table, rows, upsert_cfg, "sqlite").compile(
            dialect=sqlite.dialect()
        )
    )
    assert "ON CONFLICT (biz_id) DO UPDATE SET" in compiled
    assert "WHERE excluded.version >= products.version" in compiled
