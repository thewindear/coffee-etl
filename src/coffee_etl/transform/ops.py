"""Composable, stateless transform operators for FieldContext pipelines."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, tzinfo
from typing import Any, Literal, TypeVar

from coffee_etl.transform.cleaners import (
    CleanerProfile,
    clean_text,
    parse_bool,
    parse_datetime,
    parse_decimal,
    parse_flag,
    parse_int,
    parse_mapped,
)

T = TypeVar("T")
TransformOp = Callable[[Any], Any]
HashAlgorithm = Literal["md5", "sha1", "sha256", "blake2b"]


def to_lower(value: Any) -> Any:
    """Convert non-None value to lowercase string."""
    if value is None:
        return None
    text = value if isinstance(value, str) else str(value)
    return text.lower()


def to_upper(value: Any) -> Any:
    """Convert non-None value to uppercase string."""
    if value is None:
        return None
    text = value if isinstance(value, str) else str(value)
    return text.upper()


def to_title(value: Any) -> Any:
    """Convert non-None value to titlecase string."""
    if value is None:
        return None
    text = value if isinstance(value, str) else str(value)
    return text.title()


def regex_extract(
    pattern: str | re.Pattern[str],
    *,
    group: int | str = 0,
) -> TransformOp:
    """Return an operator extracting a regex match group (or None if unmatched)."""
    compiled = re.compile(pattern) if isinstance(pattern, str) else pattern

    def _op(value: Any) -> Any:
        if value is None:
            return None
        text = value if isinstance(value, str) else str(value)
        match = compiled.search(text)
        if match is None:
            return None
        return match.group(group)

    return _op


def map_values(
    mapping: Mapping[str, T],
    *,
    case_insensitive: bool = True,
    profile: CleanerProfile | None = None,
) -> TransformOp:
    """Return an operator mapping domain values via `mapping` (e.g. China -> CN)."""

    def _op(value: Any) -> Any:
        return parse_mapped(
            value,
            mapping,
            case_insensitive=case_insensitive,
            profile=profile,
        )

    return _op


def hash_with(
    algorithm: HashAlgorithm = "md5",
    *,
    salt: str = "",
    sep: str = "|",
    encoding: str = "utf-8",
) -> TransformOp:
    """Return an operator hashing a single value or a tuple/list of values to hex digest."""
    hasher_factory = getattr(hashlib, algorithm)

    def _op(value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, (tuple, list)):
            items: list[Any] = list(value)  # type: ignore[arg-type]
            if all(item is None for item in items):
                return None
            joined = sep.join("" if item is None else str(item) for item in items)
        else:
            joined = str(value)

        payload = f"{salt}{joined}".encode(encoding)
        return str(hasher_factory(payload).hexdigest())

    return _op


def as_text(
    *,
    strip: bool = True,
    collapse_whitespace: bool = True,
    profile: CleanerProfile | None = None,
) -> TransformOp:
    """Return an operator normalizing text with the specified options/profile."""

    def _op(value: Any) -> Any:
        return clean_text(
            value,
            strip=strip,
            collapse_whitespace=collapse_whitespace,
            profile=profile,
        )

    return _op


def as_decimal(*, profile: CleanerProfile | None = None) -> TransformOp:
    """Return an operator parsing Decimal values with the specified profile."""

    def _op(value: Any) -> Any:
        return parse_decimal(value, profile=profile)

    return _op


def as_int(*, profile: CleanerProfile | None = None) -> TransformOp:
    """Return an operator parsing integer values with the specified profile."""

    def _op(value: Any) -> Any:
        return parse_int(value, profile=profile)

    return _op


def as_bool(
    *,
    true_values: Iterable[str] | None = None,
    false_values: Iterable[str] | None = None,
    profile: CleanerProfile | None = None,
) -> TransformOp:
    """Return an operator parsing boolean values with custom tokens/profile."""

    def _op(value: Any) -> Any:
        return parse_bool(
            value,
            true_values=true_values,
            false_values=false_values,
            profile=profile,
        )

    return _op


def as_flag(
    *,
    true_values: Iterable[str] | None = None,
    false_values: Iterable[str] | None = None,
    profile: CleanerProfile | None = None,
) -> TransformOp:
    """Return an operator converting boolean/domain tokens to 1 or 0."""

    def _op(value: Any) -> Any:
        return parse_flag(
            value,
            true_values=true_values,
            false_values=false_values,
            profile=profile,
        )

    return _op


def as_datetime(
    *,
    target_tz: tzinfo = UTC,
    naive_tz: tzinfo | None = None,
    profile: CleanerProfile | None = None,
) -> TransformOp:
    """Return an operator parsing datetimes into `target_tz`."""

    def _op(value: Any) -> Any:
        return parse_datetime(
            value,
            target_tz=target_tz,
            naive_tz=naive_tz,
            profile=profile,
        )

    return _op


def compose(*ops: TransformOp) -> TransformOp:
    """Compose multiple transform operators left-to-right, short-circuiting on None."""

    def _op(value: Any) -> Any:
        current = value
        for op in ops:
            if current is None:
                return None
            current = op(current)
        return current

    return _op
