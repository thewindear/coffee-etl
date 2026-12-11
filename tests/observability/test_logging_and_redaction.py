"""Tests for structlog dual-channel logging and redaction."""

from __future__ import annotations

import io
import json

from coffee_etl.core.contracts import AuditEvent, AuditScope, AuditSeverity, Stage
from coffee_etl.observability.logging import (
    configure_logging,
    get_audit_logger,
    get_system_logger,
)
from coffee_etl.observability.redaction import (
    RedactionConfig,
    redact_audit_event,
    redact_dsn,
    redact_mapping,
    redact_pii,
)


def test_dual_channel_logging_json_and_console() -> None:
    buf = io.StringIO()
    configure_logging(level="INFO", json_format=True, stream=buf)

    sys_log = get_system_logger("runtime.engine", worker="w1")
    audit_log = get_audit_logger("audit.sink")

    sys_log.info("engine_started", pipeline="orders")
    audit_log.warning("field_fallback", pipeline="orders", issue_code="NULL_FALLBACK")

    lines = [json.loads(line) for line in buf.getvalue().strip().splitlines()]
    assert len(lines) == 2

    assert lines[0]["log_type"] == "system"
    assert lines[0]["event"] == "engine_started"
    assert lines[0]["level"] == "info"
    assert "timestamp" in lines[0]

    assert lines[1]["log_type"] == "audit"
    assert lines[1]["event"] == "field_fallback"
    assert lines[1]["level"] == "warning"
    assert "timestamp" in lines[1]

    console_buf = io.StringIO()
    configure_logging(level="DEBUG", json_format=False, stream=console_buf)
    get_system_logger("test").debug("console_ok")
    assert "console_ok" in console_buf.getvalue()


def test_log_processor_redacts_keys_and_dsn() -> None:
    buf = io.StringIO()
    configure_logging(level="INFO", json_format=True, stream=buf)

    log = get_system_logger("db")
    log.info(
        "db_connect",
        dsn="postgresql+asyncpg://etl_user:SuperSecret123@db.internal:5432/prod",
        api_key="sk-live-abcdef",
        nested={"password": "p1", "custom_token": "t2", "safe": "ok"},
    )

    payload = json.loads(buf.getvalue().strip())
    assert payload["dsn"] == "postgresql+asyncpg://etl_user:***@db.internal:5432/prod"
    assert payload["api_key"] == "***"
    assert payload["nested"]["password"] == "***"
    assert payload["nested"]["custom_token"] == "***"
    assert payload["nested"]["safe"] == "ok"


def test_redaction_helpers_pii_and_custom_patterns() -> None:
    dsn = "mysql+asyncmy://admin:pa55word@10.0.0.1:3306/app"
    assert redact_dsn(dsn) == "mysql+asyncmy://admin:***@10.0.0.1:3306/app"

    raw = (
        "phone=13812345678 email=alice.smith@example.com "
        "id=11010119900101123X card=BANK-9988"
    )
    cfg = RedactionConfig(custom_patterns=((r"BANK-\d+", "BANK-***"),))
    redacted = redact_pii(raw, config=cfg)

    assert "138****5678" in redacted
    assert "13812345678" not in redacted
    assert "a***@example.com" in redacted
    assert "alice.smith@example.com" not in redacted
    assert "110101********123X" in redacted
    assert "19900101" not in redacted
    assert "BANK-***" in redacted

    mapped = redact_mapping({"secret_salt": "xyz", "items": [{"token": "abc"}, "normal"]})
    assert mapped["secret_salt"] == "***"
    assert mapped["items"][0]["token"] == "***"
    assert mapped["items"][1] == "normal"


def test_redact_audit_event() -> None:
    ev = AuditEvent(
        trace_id="t-1",
        raw_ref="file://1",
        pipeline="users",
        stage=Stage.CLEAN,
        scope=AuditScope.FIELD,
        severity=AuditSeverity.WARNING,
        issue_code="PII_WARN",
        message="Failed parsing phone 13900001111",
        field_name="phone",
        raw_snippet="user=bob@corp.com,id=310101198812120012",
    )
    sanitized = redact_audit_event(ev)
    assert sanitized.raw_snippet is not None
    assert "bob@corp.com" not in sanitized.raw_snippet
    assert "b***@corp.com" in sanitized.raw_snippet
    assert "310101********0012" in sanitized.raw_snippet
    assert "139****1111" in sanitized.message
    assert "13900001111" not in sanitized.message
