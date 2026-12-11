"""Tests for PipelineStats and SuccessLogMode."""

from __future__ import annotations

from datetime import date

import pytest

from coffee_etl.observability import DailyPipelineStats, PipelineStats, SuccessLogMode


def test_multi_pipeline_and_cross_date_isolation() -> None:
    stats = PipelineStats()
    d1 = date(2026, 12, 10)
    d2 = date(2026, 12, 11)

    stats.record_fetched("orders", d1, count=3)
    stats.record_clean_success("orders", d1, {"t_orders": 1, "t_items": 2})
    stats.record_degraded_success("orders", d1, {"t_orders": 1})
    stats.record_filtered("orders", d1)

    stats.record_fetched("orders", d2, count=1)
    stats.record_failed("orders", d2)

    stats.record_fetched("users", d1, count=2)
    stats.record_clean_success("users", d1, {"t_users": 2})

    s_orders_d1 = stats.get("orders", d1)
    assert s_orders_d1 is not None
    assert s_orders_d1.fetched == 3
    assert s_orders_d1.clean_success == 1
    assert s_orders_d1.degraded_success == 1
    assert s_orders_d1.filtered == 1
    assert s_orders_d1.failed == 0
    assert dict(s_orders_d1.written_rows_by_table) == {"t_orders": 2, "t_items": 2}

    s_orders_d2 = stats.get("orders", d2)
    assert s_orders_d2 is not None
    assert s_orders_d2.fetched == 1
    assert s_orders_d2.failed == 1
    assert s_orders_d2.clean_success == 0

    s_users_d1 = stats.get("users", d1)
    assert s_users_d1 is not None
    assert dict(s_users_d1.written_rows_by_table) == {"t_users": 2}

    assert stats.get("missing", d1) is None


def test_snapshot_immutability_and_isolation() -> None:
    stats = PipelineStats()
    d1 = date(2026, 12, 11)
    stats.record_fetched("orders", d1)
    stats.record_clean_success("orders", d1, {"t_orders": 1})

    snap1 = stats.snapshot()
    assert len(snap1) == 1
    assert isinstance(snap1[0], DailyPipelineStats)

    with pytest.raises(TypeError):
        snap1[0].written_rows_by_table["t_orders"] = 999  # type: ignore[index]

    # Mutating stats after snapshot must not alter snap1
    stats.record_clean_success("orders", d1, {"t_orders": 5})
    assert snap1[0].clean_success == 1
    assert snap1[0].written_rows_by_table["t_orders"] == 1

    snap2 = stats.snapshot()
    assert snap2[0].clean_success == 2
    assert snap2[0].written_rows_by_table["t_orders"] == 6

    stats.reset()
    assert stats.snapshot() == ()


def test_success_log_mode_values() -> None:
    assert SuccessLogMode.OFF == "off"
    assert SuccessLogMode.SAMPLE == "sample"
    assert SuccessLogMode.ALL == "all"
