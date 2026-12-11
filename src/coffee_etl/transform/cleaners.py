"""Stateless, composable, and extensible data cleaning utilities."""

from __future__ import annotations

import math
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, tzinfo
from decimal import Decimal, InvalidOperation
from typing import Any, TypeVar

from selectolax.lexbor import LexborHTMLParser

DEFAULT_WHITESPACE_RE: re.Pattern[str] = re.compile(r"\s+")

DEFAULT_CURRENCY_PREFIXES: tuple[str, ...] = (
    "¥",
    "￥",
    "$",
    "€",
    "£",
    "₩",
    "₹",
    "USD",
    "CNY",
    "RMB",
    "EUR",
    "GBP",
    "JPY",
)

DEFAULT_THOUSAND_SEPARATORS: tuple[str, ...] = (",", "_")

DEFAULT_NON_FINITE_TOKENS: frozenset[str] = frozenset(
    {
        "nan",
        "inf",
        "infinity",
        "+nan",
        "-nan",
        "+inf",
        "-inf",
        "+infinity",
        "-infinity",
    }
)

DEFAULT_UNIT_MULTIPLIERS: dict[str, Decimal] = {
    # English / international
    "k": Decimal("1000"),
    "m": Decimal("1000000"),
    "b": Decimal("1000000000"),
    "t": Decimal("1000000000000"),
    # Simplified & Traditional Chinese / Japanese
    "千": Decimal("1000"),
    "万": Decimal("10000"),
    "萬": Decimal("10000"),
    "亿": Decimal("100000000"),
    "億": Decimal("100000000"),
    # Korean
    "천": Decimal("1000"),
    "만": Decimal("10000"),
    "억": Decimal("100000000"),
}

DEFAULT_DATETIME_FORMATS: tuple[str, ...] = (
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d",
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%d",
)

DEFAULT_TRUE_TOKENS: frozenset[str] = frozenset({"true", "1", "yes", "y", "on", "是"})
DEFAULT_FALSE_TOKENS: frozenset[str] = frozenset({"false", "0", "no", "n", "off", "否"})
DEFAULT_NOISE_PREFIXES: tuple[str, ...] = ("~", "≈")
DEFAULT_NOISE_SUFFIXES: tuple[str, ...] = ("+",)

_TIMESTAMP_RE = re.compile(r"[+-]?\d+(?:\.\d+)?")
T = TypeVar("T")


@dataclass(frozen=True)
class CleanerProfile:
    """Extensible rule profile controlling text, number, unit, boolean, and date parsing."""

    whitespace_pattern: re.Pattern[str] = DEFAULT_WHITESPACE_RE
    currency_prefixes: tuple[str, ...] = DEFAULT_CURRENCY_PREFIXES
    thousand_separators: tuple[str, ...] = DEFAULT_THOUSAND_SEPARATORS
    decimal_separator: str = "."
    non_finite_tokens: frozenset[str] = DEFAULT_NON_FINITE_TOKENS
    unit_multipliers: Mapping[str, Decimal] = field(
        default_factory=lambda: dict(DEFAULT_UNIT_MULTIPLIERS)
    )
    datetime_formats: tuple[str, ...] = DEFAULT_DATETIME_FORMATS
    true_tokens: frozenset[str] = DEFAULT_TRUE_TOKENS
    false_tokens: frozenset[str] = DEFAULT_FALSE_TOKENS
    noise_prefixes: tuple[str, ...] = DEFAULT_NOISE_PREFIXES
    noise_suffixes: tuple[str, ...] = DEFAULT_NOISE_SUFFIXES

    def extend(
        self,
        *,
        whitespace_pattern: re.Pattern[str] | None = None,
        currency_prefixes: tuple[str, ...] | None = None,
        extra_currency_prefixes: tuple[str, ...] = (),
        thousand_separators: tuple[str, ...] | None = None,
        decimal_separator: str | None = None,
        non_finite_tokens: frozenset[str] | None = None,
        extra_non_finite_tokens: frozenset[str] | set[str] = frozenset(),
        unit_multipliers: Mapping[str, Decimal] | None = None,
        extra_unit_multipliers: Mapping[str, Decimal] | None = None,
        datetime_formats: tuple[str, ...] | None = None,
        extra_datetime_formats: tuple[str, ...] = (),
        true_tokens: frozenset[str] | None = None,
        false_tokens: frozenset[str] | None = None,
        noise_prefixes: tuple[str, ...] | None = None,
        extra_noise_prefixes: tuple[str, ...] = (),
        noise_suffixes: tuple[str, ...] | None = None,
        extra_noise_suffixes: tuple[str, ...] = (),
    ) -> CleanerProfile:
        """Create a derived CleanerProfile with overridden or appended rules."""
        base_currencies = (
            currency_prefixes if currency_prefixes is not None else self.currency_prefixes
        )
        merged_currencies = tuple(dict.fromkeys((*base_currencies, *extra_currency_prefixes)))

        base_non_finite = (
            non_finite_tokens if non_finite_tokens is not None else self.non_finite_tokens
        )
        merged_non_finite = frozenset(
            {tok.lower() for tok in (*base_non_finite, *extra_non_finite_tokens)}
        )

        base_units = unit_multipliers if unit_multipliers is not None else self.unit_multipliers
        merged_units = dict(base_units)
        if extra_unit_multipliers:
            merged_units.update(extra_unit_multipliers)

        base_formats = datetime_formats if datetime_formats is not None else self.datetime_formats
        merged_formats = tuple(dict.fromkeys((*base_formats, *extra_datetime_formats)))

        base_noise_prefixes = noise_prefixes if noise_prefixes is not None else self.noise_prefixes
        merged_noise_prefixes = tuple(
            dict.fromkeys((*base_noise_prefixes, *extra_noise_prefixes))
        )

        base_noise_suffixes = noise_suffixes if noise_suffixes is not None else self.noise_suffixes
        merged_noise_suffixes = tuple(
            dict.fromkeys((*base_noise_suffixes, *extra_noise_suffixes))
        )

        return CleanerProfile(
            whitespace_pattern=(
                whitespace_pattern if whitespace_pattern is not None else self.whitespace_pattern
            ),
            currency_prefixes=merged_currencies,
            thousand_separators=(
                thousand_separators
                if thousand_separators is not None
                else self.thousand_separators
            ),
            decimal_separator=(
                decimal_separator if decimal_separator is not None else self.decimal_separator
            ),
            non_finite_tokens=merged_non_finite,
            unit_multipliers=merged_units,
            datetime_formats=merged_formats,
            true_tokens=true_tokens if true_tokens is not None else self.true_tokens,
            false_tokens=false_tokens if false_tokens is not None else self.false_tokens,
            noise_prefixes=merged_noise_prefixes,
            noise_suffixes=merged_noise_suffixes,
        )


DEFAULT_CLEANER_PROFILE = CleanerProfile()


def clean_text(
    value: Any,
    *,
    strip: bool = True,
    collapse_whitespace: bool = True,
    profile: CleanerProfile | None = None,
) -> str | None:
    """Normalize text by stripping and collapsing whitespace; returns None if empty."""
    if value is None:
        return None
    active = profile or DEFAULT_CLEANER_PROFILE
    text = value if isinstance(value, str) else str(value)
    if collapse_whitespace:
        text = active.whitespace_pattern.sub(" ", text)
    if strip:
        text = text.strip()
    return text if text else None


def strip_html(
    value: Any,
    *,
    profile: CleanerProfile | None = None,
) -> str | None:
    """Remove HTML tags, script/style blocks, and normalize whitespace."""
    if value is None:
        return None
    raw = value if isinstance(value, str) else str(value)
    if not raw.strip():
        return None
    tree = LexborHTMLParser(raw)
    tree.strip_tags(["script", "style", "noscript"])
    return clean_text(tree.text(separator=" "), profile=profile)


def _strip_noise_prefixes(text: str, prefixes: tuple[str, ...]) -> str:
    if not prefixes:
        return text
    ordered = sorted((p for p in prefixes if p), key=len, reverse=True)
    work = text.lstrip()
    while ordered:
        lowered = work.lower()
        matched = False
        for prefix in ordered:
            if lowered.startswith(prefix.lower()):
                work = work[len(prefix) :].lstrip()
                matched = True
                break
        if not matched:
            break
    return work


def _strip_noise_suffixes(text: str, suffixes: tuple[str, ...]) -> str:
    if not suffixes:
        return text
    ordered = sorted((s for s in suffixes if s), key=len, reverse=True)
    work = text.rstrip()
    while ordered:
        lowered = work.lower()
        matched = False
        for suffix in ordered:
            if lowered.endswith(suffix.lower()):
                work = work[: -len(suffix)].rstrip()
                matched = True
                break
        if not matched:
            break
    return work


def _strip_currency_prefixes(text: str, prefixes: tuple[str, ...]) -> str:
    ordered = sorted((p for p in prefixes if p), key=len, reverse=True)
    sign = ""
    work = text.lstrip()
    if work.startswith(("+", "-")):
        sign = work[0]
        work = work[1:].lstrip()

    while True:
        lowered = work.lower()
        matched = False
        for prefix in ordered:
            if lowered.startswith(prefix.lower()):
                work = work[len(prefix) :].lstrip()
                matched = True
                break
        if not matched:
            break

    if not sign:
        return work
    if work.startswith(("+", "-")):
        return work
    return f"{sign}{work}"


def parse_decimal(
    value: Any,
    *,
    profile: CleanerProfile | None = None,
) -> Decimal | None:
    """Parse currency strings, multilingual units, and numbers into Decimal.

    Rejects NaN and Infinity with ValueError.
    """
    if value is None or isinstance(value, bool):
        return None

    active = profile or DEFAULT_CLEANER_PROFILE

    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"Non-finite decimal value: {value}")
        return value

    if isinstance(value, (int, float)):
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError(f"Non-finite float value: {value}")
        return Decimal(str(value))

    text = clean_text(value, profile=active)
    if text is None:
        return None
    if text.lower() in active.non_finite_tokens:
        raise ValueError(f"Non-finite decimal string: {text}")

    cleaned = _strip_noise_prefixes(text, active.noise_prefixes)
    cleaned = _strip_noise_suffixes(cleaned, active.noise_suffixes)
    cleaned = _strip_currency_prefixes(cleaned, active.currency_prefixes)
    for sep in active.thousand_separators:
        if sep and sep != active.decimal_separator:
            cleaned = cleaned.replace(sep, "")
    if active.decimal_separator != ".":
        cleaned = cleaned.replace(active.decimal_separator, ".")
    cleaned = cleaned.strip()

    if not cleaned:
        return None
    if cleaned.lower() in active.non_finite_tokens:
        raise ValueError(f"Non-finite decimal string: {text}")

    multiplier = Decimal("1")
    lowered_cleaned = cleaned.lower()
    for suffix, factor in sorted(
        active.unit_multipliers.items(),
        key=lambda item: len(item[0]),
        reverse=True,
    ):
        if suffix and lowered_cleaned.endswith(suffix.lower()):
            cleaned = cleaned[: -len(suffix)].strip()
            multiplier = factor
            break

    try:
        dec = Decimal(cleaned) * multiplier
    except InvalidOperation as exc:
        raise ValueError(f"Cannot parse decimal from {value!r}") from exc

    if not dec.is_finite():
        raise ValueError(f"Non-finite decimal result from {value!r}")
    return dec


def parse_int(
    value: Any,
    *,
    profile: CleanerProfile | None = None,
) -> int | None:
    """Parse integer values safely (supports strings with separators/units via Decimal)."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    dec = parse_decimal(value, profile=profile)
    if dec is None:
        return None
    if dec != dec.to_integral_value():
        raise ValueError(f"Non-integral numeric value for int: {value!r}")
    return int(dec)


def parse_bool(
    value: Any,
    *,
    true_values: Iterable[str] | None = None,
    false_values: Iterable[str] | None = None,
    profile: CleanerProfile | None = None,
) -> bool | None:
    """Parse boolean representations according to custom tokens or the active CleanerProfile."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)

    active = profile or DEFAULT_CLEANER_PROFILE
    text = clean_text(value, profile=active)
    if text is None:
        return None
    lowered = text.lower()
    t_tokens = (
        {item.strip().lower() for item in true_values}
        if true_values is not None
        else active.true_tokens
    )
    f_tokens = (
        {item.strip().lower() for item in false_values}
        if false_values is not None
        else active.false_tokens
    )
    if lowered in t_tokens:
        return True
    if lowered in f_tokens:
        return False
    raise ValueError(f"Cannot parse boolean from {value!r}")


def parse_flag(
    value: Any,
    *,
    true_values: Iterable[str] | None = None,
    false_values: Iterable[str] | None = None,
    profile: CleanerProfile | None = None,
) -> int | None:
    """Convert boolean or custom domain tokens into 1 or 0 (None if empty)."""
    parsed = parse_bool(
        value,
        true_values=true_values,
        false_values=false_values,
        profile=profile,
    )
    if parsed is None:
        return None
    return 1 if parsed else 0


def parse_mapped(
    value: Any,
    mapping: Mapping[str, T],
    *,
    case_insensitive: bool = True,
    profile: CleanerProfile | None = None,
) -> T | None:
    """Map cleaned string value via `mapping`; raises ValueError if key is unknown."""
    text = clean_text(value, profile=profile)
    if text is None:
        return None
    if not case_insensitive:
        if text in mapping:
            return mapping[text]
        raise ValueError(f"Unmapped value {value!r}")

    lowered = text.lower()
    for key, target in mapping.items():
        if key.strip().lower() == lowered:
            return target
    raise ValueError(f"Unmapped value {value!r}")


def parse_datetime(
    value: Any,
    *,
    target_tz: tzinfo = UTC,
    naive_tz: tzinfo | None = None,
    profile: CleanerProfile | None = None,
) -> datetime | None:
    """Parse ISO strings, profile datetime_formats, and sec/ms timestamps into target_tz."""
    if value is None or isinstance(value, bool):
        return None

    active = profile or DEFAULT_CLEANER_PROFILE
    fallback_tz = naive_tz or target_tz

    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=fallback_tz)
        return dt.astimezone(target_tz)

    if isinstance(value, (int, float)):
        if not math.isfinite(float(value)):
            raise ValueError(f"Non-finite timestamp: {value}")
        ts = float(value)
        if abs(ts) >= 1e11:
            ts /= 1000.0
        return datetime.fromtimestamp(ts, tz=UTC).astimezone(target_tz)

    text = clean_text(value, profile=active)
    if text is None:
        return None

    if _TIMESTAMP_RE.fullmatch(text):
        ts = float(text)
        if abs(ts) >= 1e11:
            ts /= 1000.0
        return datetime.fromtimestamp(ts, tz=UTC).astimezone(target_tz)

    iso_candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        dt = datetime.fromisoformat(iso_candidate)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=fallback_tz)
        return dt.astimezone(target_tz)
    except ValueError:
        pass

    for fmt in active.datetime_formats:
        try:
            dt = datetime.strptime(text, fmt).replace(tzinfo=fallback_tz)
            return dt.astimezone(target_tz)
        except ValueError:
            continue

    raise ValueError(f"Cannot parse datetime from {value!r}")
