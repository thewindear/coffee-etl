"""Unit tests for TableWriteConfig resolution and CircuitBreaker state machine."""

from __future__ import annotations

import pytest

from coffee_etl.adapters.sinks.circuit_breaker import CircuitBreaker, CircuitState
from coffee_etl.adapters.sinks.config import TableWriteConfig, resolve_table_write_config
from coffee_etl.core.contracts import TableModel, WriteMode
from coffee_etl.core.exceptions import TransientError


class _Order(TableModel):
    __table_name__ = "orders"
    __write_mode__ = WriteMode.UPSERT
    __conflict_keys__ = ("order_id",)
    __version_field__ = "version"
    order_id: str
    version: int


class _Log(TableModel):
    __table_name__ = "logs"
    msg: str


def test_resolve_table_write_config_from_model_and_overrides() -> None:
    cfg = resolve_table_write_config(_Order(order_id="o1", version=1))
    assert cfg.table_name == "orders"
    assert cfg.write_mode == WriteMode.UPSERT
    assert cfg.conflict_keys == ("order_id",)
    assert cfg.version_field == "version"

    log_cfg = resolve_table_write_config(_Log(msg="hi"))
    assert log_cfg.write_mode == WriteMode.INSERT
    assert log_cfg.conflict_keys == ()

    override = TableWriteConfig(
        table_name="orders",
        write_mode=WriteMode.MERGE_BY_SELECT,
        conflict_keys=("order_id",),
    )
    overridden = resolve_table_write_config(_Order, overrides={"orders": override})
    assert overridden.write_mode == WriteMode.MERGE_BY_SELECT

    with pytest.raises(ValueError):
        TableWriteConfig(table_name="bad", write_mode=WriteMode.UPSERT)


def test_circuit_breaker_trips_open_half_open_and_recovers() -> None:
    now = 100.0
    breaker = CircuitBreaker(failure_threshold=2, recovery_timeout_sec=10.0, clock=lambda: now)
    assert breaker.state == CircuitState.CLOSED

    breaker.before_call()
    breaker.record_failure()
    assert breaker.state == CircuitState.CLOSED

    breaker.before_call()
    breaker.record_failure()
    assert breaker.state == CircuitState.OPEN

    with pytest.raises(TransientError) as exc_info:
        breaker.before_call()
    assert exc_info.value.code == "CIRCUIT_OPEN"

    # Advance past recovery timeout -> HALF_OPEN allows 1 probe
    now = 111.0
    breaker.before_call()
    assert breaker.state == CircuitState.HALF_OPEN

    # Second concurrent call while probe is in flight is rejected
    with pytest.raises(TransientError):
        breaker.before_call()

    # Probe succeeds -> CLOSED
    breaker.record_success()
    assert breaker.state == CircuitState.CLOSED
    assert breaker.consecutive_failures == 0
