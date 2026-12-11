"""Unit tests for composable transform operators and FieldContext derive pipelines."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from coffee_etl import (
    DEFAULT_CLEANER_PROFILE,
    AuditSeverity,
    FieldContext,
    PayloadRef,
    PermanentError,
    TaskEnvelope,
    as_bool,
    as_datetime,
    as_decimal,
    as_flag,
    as_int,
    as_text,
    compose,
    hash_with,
    map_values,
    regex_extract,
    strip_html,
    to_lower,
    to_title,
    to_upper,
)


def _make_ctx() -> FieldContext:
    return FieldContext(
        envelope=TaskEnvelope(
            envelope_id="e1",
            trace_id="tr-1",
            payload_ref=PayloadRef(scheme="oss", uri="oss://b/item.json"),
        ),
        pipeline="transform_ops",
        target_table="items",
        biz_key="item-1",
    )


def test_atomic_ops_and_compose() -> None:
    assert to_lower("  Coffee ") == "  coffee "
    assert to_upper("cn") == "CN"
    assert to_title("espresso beans") == "Espresso Beans"
    assert to_lower(None) is None

    extract_id = regex_extract(r"id=(\d+)", group=1)
    assert extract_id("https://example.com?id=9527") == "9527"
    assert extract_id("no-id") is None

    country_op = map_values({"China": "CN", "English": "EN"})
    assert country_op("china") == "CN"
    assert country_op("English") == "EN"

    url = "https://xxx.com"
    expected_md5 = hashlib.md5(url.encode()).hexdigest()
    assert hash_with("md5")(url) == expected_md5
    assert hash_with("md5")(None) is None
    assert hash_with("md5")((None, None)) is None

    expected_joint = hashlib.sha256(b"salt:shop1|sku2").hexdigest()
    assert hash_with("sha256", salt="salt:")(("shop1", "sku2")) == expected_joint

    pipeline_op = compose(strip_html, to_lower, map_values({"china": "CN"}), to_upper)
    assert pipeline_op("<span> China </span>") == "CN"
    assert pipeline_op("<span></span>") is None


def test_field_context_transforms_chain_and_derive() -> None:
    ctx = _make_ctx()

    # Chain on req_str / opt_str
    country = ctx.opt_str(
        "country",
        "<span> China </span>",
        transforms=[strip_html, map_values({"China": "CN", "English": "EN"}), to_upper],
    )
    assert country == "CN"

    # Derive url_hash from url
    url = ctx.req_str("url", "  HTTPS://XXX.COM  ", transforms=[to_lower])
    assert url == "https://xxx.com"

    url_hash = ctx.req_derive("url_hash", url, transforms=[hash_with("md5")])
    assert url_hash == hashlib.md5(b"https://xxx.com").hexdigest()

    # Custom user function failing inside transforms triggers AuditEvent + default fallback
    def risky_mask(val: str) -> str:
        if val == "bad":
            raise ValueError("mask failed")
        return val[:2] + "***"

    masked = ctx.derive("phone_mask", "bad", transforms=[risky_mask], default="***")
    assert masked == "***"
    assert ctx.has_warnings
    assert ctx.events[-1].issue_code == "PARSE_FALLBACK"
    assert ctx.events[-1].severity == AuditSeverity.WARNING

    with pytest.raises(PermanentError):
        ctx.req_derive("must_hash", None, transforms=[hash_with("md5")])


def test_parameterized_cleaner_factories_in_compose_and_derive() -> None:
    ctx = _make_ctx()
    eu_profile = DEFAULT_CLEANER_PROFILE.extend(
        thousand_separators=(".",),
        decimal_separator=",",
        extra_datetime_formats=("%d.%m.%Y",),
    )

    eu_price_op = compose(strip_html, as_decimal(profile=eu_profile))
    assert ctx.req_derive("eu_price", "<span>1.299,50</span>", transforms=[eu_price_op]) == (
        Decimal("1299.50")
    )
    assert ctx.req_derive("qty", " 2.5万+ ", transforms=[as_int()]) == 25000
    assert (
        ctx.req_derive(
            "in_stock",
            "  有货 ",
            transforms=[as_text(), as_flag(true_values={"有货"}, false_values={"缺货"})],
        )
        == 1
    )
    assert (
        ctx.req_derive(
            "is_vip",
            "VIP",
            transforms=[as_bool(true_values={"vip"}, false_values={"normal"})],
        )
        is True
    )

    tz_plus8 = timezone(timedelta(hours=8))
    dt = ctx.req_derive(
        "listed_at",
        "11.12.2026",
        transforms=[as_datetime(target_tz=tz_plus8, naive_tz=UTC, profile=eu_profile)],
    )
    assert dt == datetime(2026, 12, 11, 8, 0, 0, tzinfo=tz_plus8)
