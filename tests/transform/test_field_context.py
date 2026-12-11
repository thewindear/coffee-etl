"""Unit tests for FieldContext fallbacks, bounds, and AuditEvent collection."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from coffee_etl.core.contracts import AuditScope, AuditSeverity, PayloadRef, Stage, TaskEnvelope
from coffee_etl.core.exceptions import PermanentError
from coffee_etl.transform.cleaners import DEFAULT_CLEANER_PROFILE
from coffee_etl.transform.context import FieldContext


def _make_ctx() -> FieldContext:
    env = TaskEnvelope(
        envelope_id="e1",
        trace_id="tr-1",
        payload_ref=PayloadRef(scheme="oss", uri="oss://b/item.html"),
    )
    return FieldContext(
        envelope=env,
        pipeline="taobao_html",
        target_table="products",
        biz_key="sku-100",
    )


def test_field_context_fallback_and_default_emit_info_events() -> None:
    ctx = _make_ctx()

    title = ctx.opt_str("title", "   ", fallbacks=[None, "  Fallback Title  "])
    subtitle = ctx.opt_str("subtitle", None, default="No subtitle")

    assert title == "Fallback Title"
    assert subtitle == "No subtitle"
    assert not ctx.has_warnings
    assert len(ctx.events) == 2
    assert ctx.events[0].issue_code == "FALLBACK_USED"
    assert ctx.events[0].severity == AuditSeverity.INFO
    assert ctx.events[0].scope == AuditScope.FIELD
    assert ctx.events[1].issue_code == "DEFAULT_USED"
    assert ctx.events[1].severity == AuditSeverity.INFO


def test_field_context_required_missing_raises_permanent_error() -> None:
    ctx = _make_ctx()

    with pytest.raises(PermanentError) as exc_info:
        ctx.req_str("biz_id", None, fallbacks=["  "])

    assert exc_info.value.stage == Stage.MAP
    assert exc_info.value.code == "MISSING_REQUIRED_FIELD"
    assert ctx.has_warnings
    assert len(ctx.events) == 1
    assert ctx.events[0].severity == AuditSeverity.ERROR
    assert ctx.events[0].field_name == "biz_id"


def test_field_context_overflow_policies_and_nan_fallback() -> None:
    ctx = _make_ctx()

    # Clamp decimal and truncate string
    price = ctx.opt_decimal(
        "price",
        "¥999,999.00",
        min_val=Decimal("0"),
        max_val=Decimal("10000"),
        on_overflow="clamp_and_warn",
    )
    short_title = ctx.opt_str("title", "VeryLongProductTitle", max_len=8)
    nan_qty = ctx.opt_int("qty", "NaN", default=0)

    assert price == Decimal("10000")
    assert short_title == "VeryLong"
    assert nan_qty == 0
    assert ctx.has_warnings
    assert [ev.issue_code for ev in ctx.events] == [
        "VALUE_CLAMPED",
        "STRING_TRUNCATED",
        "PARSE_FALLBACK",
    ]
    assert all(ev.severity == AuditSeverity.WARNING for ev in ctx.events)

    with pytest.raises(PermanentError):
        ctx.opt_int("stock", 999, max_val=100, on_overflow="error")


def test_field_context_with_record_shares_event_buffer() -> None:
    root = _make_ctx()
    sku_ctx = root.with_record(target_table="skus", biz_key="sku-child-1")

    dt = sku_ctx.req_datetime("created_at", "1700000000000")
    assert dt == datetime.fromtimestamp(1700000000, tz=UTC)

    sku_ctx.opt_str("color", None, default="default-black")
    assert len(root.events) == 1
    assert root.events[0].target_table == "skus"
    assert root.events[0].biz_key == "sku-child-1"


def test_field_context_inherits_and_overrides_cleaner_profile() -> None:
    env = TaskEnvelope(
        envelope_id="e1",
        trace_id="tr-1",
        payload_ref=PayloadRef(scheme="oss", uri="oss://b/item.html"),
    )
    custom_profile = DEFAULT_CLEANER_PROFILE.extend(
        extra_unit_multipliers={"w": Decimal("10000")},
        extra_datetime_formats=("%d.%m.%Y",),
    )
    ctx = FieldContext(
        envelope=env,
        pipeline="global_shop",
        cleaner_profile=custom_profile,
    )
    child = ctx.with_record(target_table="products", biz_key="p-1")
    assert child.req_int("sales", "2.5w") == 25000
    assert child.req_datetime("listed_at", "11.12.2026") == datetime(
        2026, 12, 11, 0, 0, 0, tzinfo=UTC
    )

    eu_field_profile = DEFAULT_CLEANER_PROFILE.extend(
        thousand_separators=(".",),
        decimal_separator=",",
    )
    assert child.req_decimal("eu_price", "1.299,50", profile=eu_field_profile) == Decimal(
        "1299.50"
    )


def test_field_context_flag_bool_and_map_methods() -> None:
    ctx = _make_ctx()

    assert ctx.req_flag("in_stock", "现货", true_values={"现货"}, false_values={"售罄"}) == 1
    assert (
        ctx.req_bool("is_vip", "黄金会员", true_values={"黄金会员"}, false_values={"普通"})
        is True
    )

    # Unknown value in opt_map triggers WARNING fallback to default
    status = ctx.opt_map(
        "status",
        "已废弃",
        {"在售": 1, "下架": 0, "预售": 2},
        default=0,
    )
    assert status == 0
    assert ctx.has_warnings
    assert ctx.events[-1].issue_code == "PARSE_FALLBACK"
    assert ctx.events[-1].severity == AuditSeverity.WARNING

    with pytest.raises(PermanentError):
        ctx.req_map("status", "未知", {"在售": 1, "下架": 0})
