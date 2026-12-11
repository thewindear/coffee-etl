"""Tier-1 AuditSink: zero-DB-pressure structured audit logging via structlog."""

from __future__ import annotations

from typing import Any

from coffee_etl.core.contracts import AuditEvent, AuditSeverity
from coffee_etl.observability.logging import get_audit_logger
from coffee_etl.observability.redaction import RedactionConfig, redact_audit_event


class StructlogAuditSink:
    """Emit redacted AuditEvents to the structlog 'audit' channel."""

    def __init__(
        self,
        *,
        logger_name: str = "coffee_etl.audit",
        redaction_config: RedactionConfig | None = None,
    ) -> None:
        self._logger_name = logger_name
        self._redaction_config = redaction_config

    def emit_sync(self, event: AuditEvent) -> None:
        """Synchronously redact PII and emit the AuditEvent through structlog."""
        sanitized = redact_audit_event(event, config=self._redaction_config)
        logger = get_audit_logger(self._logger_name)
        payload: dict[str, Any] = sanitized.model_dump(mode="json")
        # Avoid colliding with structlog's positional 'event' message parameter
        payload.pop("message", None)

        if sanitized.severity == AuditSeverity.DEBUG:
            logger.debug(sanitized.message, **payload)
        elif sanitized.severity == AuditSeverity.INFO:
            logger.info(sanitized.message, **payload)
        elif sanitized.severity == AuditSeverity.WARNING:
            logger.warning(sanitized.message, **payload)
        else:
            logger.error(sanitized.message, **payload)

    async def emit(self, event: AuditEvent) -> None:
        """Redact PII and emit the AuditEvent through structlog."""
        self.emit_sync(event)

    async def flush(self) -> None:
        """No-op flush for streaming structlog output."""

    async def close(self) -> None:
        """No-op close for streaming structlog output."""
