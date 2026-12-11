"""Observability, dual-channel logging, redaction, and pipeline stats."""

from coffee_etl.observability.logging import (
    configure_logging,
    get_audit_logger,
    get_system_logger,
    redact_log_processor,
)
from coffee_etl.observability.redaction import (
    DEFAULT_SENSITIVE_KEYS,
    RedactionConfig,
    redact_audit_event,
    redact_dsn,
    redact_mapping,
    redact_pii,
)
from coffee_etl.observability.stats import (
    DailyPipelineStats,
    PipelineStats,
    SuccessLogMode,
)

__all__ = [
    "DEFAULT_SENSITIVE_KEYS",
    "DailyPipelineStats",
    "PipelineStats",
    "RedactionConfig",
    "SuccessLogMode",
    "configure_logging",
    "get_audit_logger",
    "get_system_logger",
    "redact_audit_event",
    "redact_dsn",
    "redact_log_processor",
    "redact_mapping",
    "redact_pii",
]
