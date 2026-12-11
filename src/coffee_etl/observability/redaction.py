"""Sensitive key, DSN credential, and PII redaction utilities."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, cast

from coffee_etl.core.contracts import AuditEvent

DEFAULT_SENSITIVE_KEYS: frozenset[str] = frozenset(
    {
        "password",
        "passwd",
        "pwd",
        "secret",
        "token",
        "access_token",
        "refresh_token",
        "api_key",
        "apikey",
        "authorization",
        "cookie",
        "private_key",
        "client_secret",
    }
)

_KEY_SUBSTRINGS: tuple[str, ...] = (
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "private_key",
    "authorization",
)

_DSN_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://[^:/@\s]+):([^@\s]+)@")
_PHONE_RE = re.compile(r"(?<!\d)(1[3-9]\d)\d{4}(\d{4})(?!\d)")
_EMAIL_RE = re.compile(r"([A-Za-z0-9._%+-])[A-Za-z0-9._%+-]*(@[A-Za-z0-9.-]+\.[A-Za-z]{2,})")
_ID_CARD_RE = re.compile(r"(?<!\d)([1-9]\d{5})\d{8}(\d{3}[\dXx])(?!\d)")


@dataclass(frozen=True)
class RedactionConfig:
    """Configuration controlling key masking, DSN masking, and PII redaction."""

    sensitive_keys: frozenset[str] = DEFAULT_SENSITIVE_KEYS
    placeholder: str = "***"
    redact_phone: bool = True
    redact_email: bool = True
    redact_id_card: bool = True
    custom_patterns: tuple[tuple[str | re.Pattern[str], str], ...] = ()


def _is_sensitive_key(key: str, sensitive_keys: frozenset[str]) -> bool:
    lowered = key.lower()
    if lowered in sensitive_keys:
        return True
    return any(sub in lowered for sub in _KEY_SUBSTRINGS)


def redact_dsn(value: str, placeholder: str = "***") -> str:
    """Mask password credentials inside URL/DSN connection strings."""
    return _DSN_RE.sub(rf"\1:{placeholder}@", value)


def redact_pii(text: str, config: RedactionConfig | None = None) -> str:
    """Redact DSN passwords, phone numbers, emails, ID cards, and custom patterns."""
    cfg = config or RedactionConfig()
    result = redact_dsn(text, placeholder=cfg.placeholder)
    if cfg.redact_id_card:
        result = _ID_CARD_RE.sub(r"\1********\2", result)
    if cfg.redact_phone:
        result = _PHONE_RE.sub(r"\1****\2", result)
    if cfg.redact_email:
        result = _EMAIL_RE.sub(rf"\1{cfg.placeholder}\2", result)
    for pattern, repl in cfg.custom_patterns:
        compiled = re.compile(pattern) if isinstance(pattern, str) else pattern
        result = compiled.sub(repl, result)
    return result


def _redact_value(value: Any, cfg: RedactionConfig) -> Any:
    if isinstance(value, str):
        return redact_dsn(value, placeholder=cfg.placeholder)
    if isinstance(value, Mapping):
        return redact_mapping(value, config=cfg)  # type: ignore[arg-type]
    if isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray)):
        seq_items = cast(Sequence[Any], value)
        return [_redact_value(item, cfg) for item in seq_items]
    return value


def redact_mapping(
    data: Mapping[str, Any],
    config: RedactionConfig | None = None,
) -> dict[str, Any]:
    """Recursively mask sensitive keys and DSN credentials in a mapping."""
    cfg = config or RedactionConfig()
    out: dict[str, Any] = {}
    for raw_key, value in data.items():
        key = str(raw_key)
        if _is_sensitive_key(key, cfg.sensitive_keys):
            out[key] = cfg.placeholder
        else:
            out[key] = _redact_value(value, cfg)
    return out


def redact_audit_event(
    event: AuditEvent,
    config: RedactionConfig | None = None,
) -> AuditEvent:
    """Return a copy of an AuditEvent with PII and credentials redacted."""
    cfg = config or RedactionConfig()
    updates: dict[str, Any] = {}
    if event.raw_snippet is not None:
        updates["raw_snippet"] = redact_pii(event.raw_snippet, config=cfg)
    if event.message:
        updates["message"] = redact_pii(event.message, config=cfg)
    if not updates:
        return event
    return event.model_copy(update=updates)
