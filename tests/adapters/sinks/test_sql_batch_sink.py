"""Integration tests for SqlBatchSink against in-memory SQLite (aiosqlite)."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest
import sqlalchemy as sa
from sqlalchemy import exc as sa_exc
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from coffee_etl.adapters.sinks import CircuitBreaker, CircuitState, SqlBatchSink, TableWriteConfig
from coffee_etl.core.contracts import TableModel, WriteMode
from coffee_etl.core.exceptions import BatchPartialFailureError, PermanentError, TransientError
from coffee_etl.core.protocols import Sink


class ProductInsert(TableModel):
    __table_name__ = "products"
    biz_id: str
    title: str
    version: int


class ProductUpsert(TableModel):
    __table_name__ = "products"
    __write_mode__ = WriteMode.UPSERT
    __conflict_keys__ = ("biz_id",)
    __version_field__ = "version"
    biz_id: str
    title: str
    version: int


class ProductIgnore(TableModel):
    __table_name__ = "products"
    __write_mode__ = WriteMode.INSERT_IGNORE
    __conflict_keys__ = ("biz_id",)
    biz_id: str
    title: str
    version: int


class ProductMerge(TableModel):
    __table_name__ = "products"
    __write_mode__ = WriteMode.MERGE_BY_SELECT
    __conflict_keys__ = ("biz_id",)
    __version_field__ = "version"
    biz_id: str
    title: str
    version: int


@pytest.fixture
async def db_engine() -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.execute(
            sa.text(
                """
                CREATE TABLE products (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    biz_id TEXT NOT NULL UNIQUE,
                    title TEXT NOT NULL,
                    version INTEGER NOT NULL
                )
                """
            )
        )
    try:
        yield engine
    finally:
        await engine.dispose()


async def _fetch_all_products(engine: AsyncEngine) -> dict[str, tuple[int, str, int]]:
    async with engine.connect() as conn:
        res = await conn.execute(sa.text("SELECT id, biz_id, title, version FROM products"))
        return {row[1]: (row[0], row[2], row[3]) for row in res.fetchall()}


async def test_sql_batch_sink_satisfies_protocol_and_all_write_modes(
    db_engine: AsyncEngine,
) -> None:
    sink = SqlBatchSink(async_engine=db_engine)
    assert isinstance(sink, Sink)

    # 1. INSERT
    await sink.write_batch("products", [ProductInsert(biz_id="p1", title="V1", version=10)])
    rows = await _fetch_all_products(db_engine)
    assert rows["p1"][1:] == ("V1", 10)
    p1_id = rows["p1"][0]

    # 2. UPSERT with version guard (older version=5 must NOT overwrite version=10)
    await sink.write_batch(
        "products",
        [
            ProductUpsert(biz_id="p1", title="Stale", version=5),
            ProductUpsert(biz_id="p2", title="NewP2", version=1),
        ],
    )
    rows = await _fetch_all_products(db_engine)
    assert rows["p1"][1:] == ("V1", 10)
    assert rows["p2"][1:] == ("NewP2", 1)

    # Newer version=15 overwrites p1
    await sink.write_batch("products", [ProductUpsert(biz_id="p1", title="V15", version=15)])
    rows = await _fetch_all_products(db_engine)
    assert rows["p1"][1:] == ("V15", 15)

    # 3. INSERT_IGNORE ignores existing p1, inserts p3
    await sink.write_batch(
        "products",
        [
            ProductIgnore(biz_id="p1", title="Ignored", version=99),
            ProductIgnore(biz_id="p3", title="P3", version=1),
        ],
    )
    rows = await _fetch_all_products(db_engine)
    assert rows["p1"][1:] == ("V15", 15)
    assert rows["p3"][1:] == ("P3", 1)

    # 4. MERGE_BY_SELECT preserves existing PK id (no autoinc gap) & guards stale versions
    await sink.write_batch(
        "products",
        [
            ProductMerge(biz_id="p1", title="StaleMerge", version=12),
            ProductMerge(biz_id="p2", title="UpdatedP2", version=2),
            ProductMerge(biz_id="p4", title="NewP4", version=1),
        ],
    )
    rows = await _fetch_all_products(db_engine)
    assert rows["p1"] == (p1_id, "V15", 15)
    assert rows["p2"][1:] == ("UpdatedP2", 2)
    assert rows["p4"][1:] == ("NewP4", 1)


async def test_sql_batch_sink_validate_schemas_missing_table_or_column(
    db_engine: AsyncEngine,
) -> None:
    sink = SqlBatchSink(async_engine=db_engine)
    await sink.validate_schemas([ProductInsert])

    class MissingTable(TableModel):
        __table_name__ = "non_existent_table"
        id: int

    class MissingCol(TableModel):
        __table_name__ = "products"
        biz_id: str
        missing_col: str

    with pytest.raises(PermanentError) as exc1:
        await sink.validate_schemas([MissingTable])
    assert exc1.value.code == "SCHEMA_MISMATCH"

    with pytest.raises(PermanentError) as exc2:
        await sink.validate_schemas([MissingCol])
    assert exc2.value.code == "SCHEMA_MISMATCH"
    assert "missing_col" in str(exc2.value)


async def test_sql_batch_sink_bisects_poison_pill_in_50_row_batch(
    db_engine: AsyncEngine,
) -> None:
    sink = SqlBatchSink(async_engine=db_engine)

    class NullableTitleRow(TableModel):
        __table_name__ = "products"
        biz_id: str
        title: str | None
        version: int

    batch = [
        NullableTitleRow(
            biz_id=f"item-{i}",
            title=None if i == 31 else f"Title-{i}",  # NOT NULL violation at index 31
            version=1,
        )
        for i in range(50)
    ]

    with pytest.raises(BatchPartialFailureError) as exc_info:
        await sink.write_batch("products", batch)

    assert list(exc_info.value.failed_indices.keys()) == [31]
    rows = await _fetch_all_products(db_engine)
    assert len(rows) == 49
    assert "item-31" not in rows
    assert "item-0" in rows and "item-49" in rows


async def test_sql_batch_sink_circuit_breaker_opens_on_transient_errors(
    db_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = 0.0
    breaker = CircuitBreaker(failure_threshold=2, recovery_timeout_sec=10.0, clock=lambda: now)
    sink = SqlBatchSink(async_engine=db_engine, circuit_breaker=breaker)

    async def fail_execute(*args: object, **kwargs: object) -> object:
        raise sa_exc.OperationalError("SELECT 1", {}, Exception("connection lost"))

    monkeypatch.setattr(sink, "_execute_chunk", fail_execute)

    row = [ProductInsert(biz_id="x1", title="X", version=1)]
    with pytest.raises(TransientError) as e1:
        await sink.write_batch("products", row)
    assert e1.value.code == "DB_TRANSIENT_ERROR"
    assert breaker.state == CircuitState.CLOSED

    with pytest.raises(TransientError):
        await sink.write_batch("products", row)
    assert breaker.state == CircuitState.OPEN

    # While OPEN, rejects immediately without touching DB
    with pytest.raises(TransientError) as e_open:
        await sink.write_batch("products", row)
    assert e_open.value.code == "CIRCUIT_OPEN"

    # Recover after cooldown
    monkeypatch.undo()
    now = 11.0
    await sink.write_batch(
        "products",
        [ProductInsert(biz_id="x1", title="Recovered", version=1)],
        # config defaults to insert
    )
    assert breaker.state == CircuitState.CLOSED
    rows = await _fetch_all_products(db_engine)
    assert rows["x1"][1:] == ("Recovered", 1)
    assert TableWriteConfig(table_name="products").write_mode == WriteMode.INSERT
