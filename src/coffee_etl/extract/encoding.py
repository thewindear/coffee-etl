"""Encoding detection and safe decoding helpers."""

from __future__ import annotations

from charset_normalizer import from_bytes

from coffee_etl.core.contracts import Stage
from coffee_etl.core.exceptions import PermanentError


def decode_bytes(
    raw: bytes,
    *,
    hint_encoding: str | None = None,
    strict: bool = True,
) -> tuple[str, str]:
    """Decode raw bytes to (text, detected_encoding).

    Tries hint_encoding first, then strict UTF-8, then charset-normalizer detection.
    Raises PermanentError at Stage.FETCH if strict=True and decoding fails.
    """
    if not raw:
        return "", "utf-8"

    if hint_encoding:
        try:
            return raw.decode(hint_encoding), hint_encoding
        except (LookupError, UnicodeDecodeError):
            pass

    try:
        return raw.decode("utf-8"), "utf-8"
    except UnicodeDecodeError:
        pass

    best = from_bytes(raw).best()
    if best is not None and best.chaos <= 0.5:
        return str(best), best.encoding

    if not strict:
        return raw.decode("utf-8", errors="replace"), "utf-8"

    raise PermanentError(
        "Unable to decode payload bytes reliably",
        stage=Stage.FETCH,
        code="DECODE_ERROR",
    )
