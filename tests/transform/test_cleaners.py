"""Unit tests for stateless data cleaners."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from coffee_etl.transform.cleaners import (
    DEFAULT_CLEANER_PROFILE,
    CleanerProfile,
    clean_text,
    parse_bool,
    parse_datetime,
    parse_decimal,
    parse_flag,
    parse_int,
    parse_mapped,
    strip_html,
)


def test_clean_text_and_strip_html() -> None:
    assert clean_text("  hello   \n  world  ") == "hello world"
    assert clean_text("   ") is None
    assert clean_text(None) is None

    html = "<div>Hello <script>alert(1)</script><b>Coffee</b> &amp; Tea</div>"
    assert strip_html(html) == "Hello Coffee & Tea"
    assert strip_html("   ") is None


def test_parse_decimal_currencies_units_and_non_finite() -> None:
    assert parse_decimal("¥1,299.50") == Decimal("1299.50")
    assert parse_decimal("2.5万") == Decimal("25000.0")
    assert parse_decimal("1.2亿") == Decimal("120000000.0")
    assert parse_decimal("$ 99.00") == Decimal("99.00")
    assert parse_decimal(None) is None
    assert parse_decimal("  ") is None

    for bad in ("NaN", "Infinity", "-inf", float("nan"), float("inf"), Decimal("NaN")):
        with pytest.raises(ValueError):
            parse_decimal(bad)


def test_parse_int_and_bool() -> None:
    assert parse_int("1,200") == 1200
    assert parse_int("2万") == 20000
    assert parse_int(None) is None
    with pytest.raises(ValueError):
        parse_int("12.34")

    assert parse_bool("yes") is True
    assert parse_bool("否") is False
    assert parse_bool(None) is None
    with pytest.raises(ValueError):
        parse_bool("maybe")


def test_parse_datetime_formats_timestamps_and_timezones() -> None:
    tz_plus8 = timezone(timedelta(hours=8))

    dt_iso = parse_datetime("2026-12-11T10:00:00+08:00")
    assert dt_iso == datetime(2026, 12, 11, 2, 0, 0, tzinfo=UTC)

    dt_z = parse_datetime("2026-12-11T02:00:00Z", target_tz=tz_plus8)
    assert dt_z == datetime(2026, 12, 11, 10, 0, 0, tzinfo=tz_plus8)

    # Seconds and milliseconds timestamps
    dt_sec = parse_datetime(1700000000)
    assert dt_sec == datetime.fromtimestamp(1700000000, tz=UTC)
    dt_ms = parse_datetime("1700000000000")
    assert dt_ms == datetime.fromtimestamp(1700000000, tz=UTC)

    dt_naive = parse_datetime("2026-12-11 10:30:00", naive_tz=tz_plus8)
    assert dt_naive == datetime(2026, 12, 11, 2, 30, 0, tzinfo=UTC)

    with pytest.raises(ValueError):
        parse_datetime("not-a-date")


def test_parse_decimal_multilingual_default_units() -> None:
    assert parse_decimal("1.5k") == Decimal("1500.0")
    assert parse_decimal("2.5M") == Decimal("2500000.0")
    assert parse_decimal("1.2B") == Decimal("1200000000.0")
    assert parse_decimal("1.2億") == Decimal("120000000.0")
    assert parse_decimal("5만") == Decimal("50000")
    assert parse_decimal("USD 1,200.50") == Decimal("1200.50")
    assert parse_decimal("-$99.50") == Decimal("-99.50")


def test_cleaner_profile_extend_customizes_all_rules() -> None:
    eu_profile = DEFAULT_CLEANER_PROFILE.extend(
        extra_currency_prefixes=("CHF",),
        thousand_separators=(".", " "),
        decimal_separator=",",
        extra_non_finite_tokens={"n/a", "null"},
        extra_unit_multipliers={"w": Decimal("10000"), "mio": Decimal("1000000")},
        extra_datetime_formats=("%d.%m.%Y",),
        true_tokens=frozenset({"ja", "oui"}),
        false_tokens=frozenset({"nein", "non"}),
    )

    assert parse_decimal("CHF 1.299,50", profile=eu_profile) == Decimal("1299.50")
    assert parse_decimal("2,5w", profile=eu_profile) == Decimal("25000.0")
    assert parse_decimal("3mio", profile=eu_profile) == Decimal("3000000")
    assert parse_bool("oui", profile=eu_profile) is True
    assert parse_bool("nein", profile=eu_profile) is False
    assert parse_datetime("11.12.2026", profile=eu_profile) == datetime(
        2026, 12, 11, 0, 0, 0, tzinfo=UTC
    )
    with pytest.raises(ValueError):
        parse_decimal("N/A", profile=eu_profile)

    custom_ws = CleanerProfile(whitespace_pattern=__import__("re").compile(r"[\s\u3000]+"))
    assert clean_text("a\u3000\u3000b", profile=custom_ws) == "a b"


def test_parse_decimal_noise_prefixes_and_suffixes() -> None:
    assert parse_decimal("100k+") == Decimal("100000")
    assert parse_decimal("2.5万+") == Decimal("25000.0")
    assert parse_decimal("999+") == Decimal("999")
    assert parse_decimal("~100k") == Decimal("100000")
    assert parse_decimal("≈ $1,200+") == Decimal("1200")

    custom_noise = DEFAULT_CLEANER_PROFILE.extend(
        extra_noise_prefixes=("约",),
        extra_noise_suffixes=("views", "人付款"),
    )
    assert parse_decimal("约100k views", profile=custom_noise) == Decimal("100000")
    assert parse_decimal("2.5万+人付款", profile=custom_noise) == Decimal("25000.0")

    strict_profile = DEFAULT_CLEANER_PROFILE.extend(noise_suffixes=())
    with pytest.raises(ValueError):
        parse_decimal("100k+", profile=strict_profile)


def test_parse_flag_and_parse_mapped() -> None:
    assert parse_flag(True) == 1
    assert parse_flag(False) == 0
    assert parse_flag("是") == 1
    assert parse_flag("否") == 0
    assert parse_flag(None) is None
    assert parse_flag("有货", true_values={"有货", "现货"}, false_values={"缺货"}) == 1
    assert parse_flag("缺货", true_values={"有货", "现货"}, false_values={"缺货"}) == 0
    assert parse_bool("VIP", true_values={"vip"}, false_values={"normal"}) is True

    status_map = {"在售": 1, "下架": 0, "预售": 2}
    assert parse_mapped(" 在售 ", status_map) == 1
    assert parse_mapped("预售", status_map) == 2
    assert parse_mapped(None, status_map) is None
    with pytest.raises(ValueError):
        parse_mapped("未知状态", status_map)
