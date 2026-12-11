"""Dual-channel structlog configuration (system vs audit) with automatic redaction."""

from __future__ import annotations

import logging
import sys
from collections.abc import MutableMapping
from typing import Any, TextIO

import orjson
import structlog

from coffee_etl.observability.redaction import RedactionConfig, redact_mapping

_LEVEL_MAP: dict[str, int] = {
    "CRITICAL": logging.CRITICAL,
    "ERROR": logging.ERROR,
    "WARNING": logging.WARNING,
    "WARN": logging.WARNING,
    "INFO": logging.INFO,
    "DEBUG": logging.DEBUG,
    "NOTSET": logging.NOTSET,
}


def _resolve_level(level: str | int) -> int:
    if isinstance(level, int):
        return level
    return _LEVEL_MAP.get(level.upper(), logging.INFO)


def _orjson_serializer(obj: Any, **_: Any) -> str:
    return orjson.dumps(obj, default=str).decode("utf-8")


def redact_log_processor(
    config: RedactionConfig | None = None,
) -> structlog.types.Processor:
    """Create a structlog processor that redacts sensitive keys and DSNs."""
    cfg = config or RedactionConfig()

    def _processor(
        _logger: Any,
        _method_name: str,
        event_dict: MutableMapping[str, Any],
    ) -> MutableMapping[str, Any]:
        return redact_mapping(event_dict, config=cfg)

    return _processor


def configure_logging(
    *,
    level: str | int = "INFO",
    json_format: bool = True,
    stream: TextIO | None = None,
    redaction_config: RedactionConfig | None = None,
) -> None:
    """Configure structlog with ISO UTC timestamps, redaction, and JSON/console rendering."""
    numeric_level = _resolve_level(level)
    renderer: structlog.types.Processor = (
        structlog.processors.JSONRenderer(serializer=_orjson_serializer)
        if json_format
        else structlog.dev.ConsoleRenderer()
    )

    processors: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        redact_log_processor(redaction_config),
        renderer,
    ]

    structlog.configure(
        processors=processors,
        wrapper_class=structlog.make_filtering_bound_logger(numeric_level),
        logger_factory=structlog.WriteLoggerFactory(file=stream or sys.stdout),
        cache_logger_on_first_use=False,
    )


def get_system_logger(
    name: str | None = None,
    **initial_values: Any,
) -> structlog.typing.FilteringBoundLogger:
    """Return a structlog logger bound with log_type='system'."""
    bound: dict[str, Any] = {"log_type": "system"}
    if name is not None:
        bound["logger_name"] = name
    bound.update(initial_values)
    logger: structlog.typing.FilteringBoundLogger = structlog.get_logger().bind(**bound)
    return logger


def get_audit_logger(
    name: str | None = None,
    **initial_values: Any,
) -> structlog.typing.FilteringBoundLogger:
    """Return a structlog logger bound with log_type='audit'."""
    bound: dict[str, Any] = {"log_type": "audit"}
    if name is not None:
        bound["logger_name"] = name
    bound.update(initial_values)
    logger: structlog.typing.FilteringBoundLogger = structlog.get_logger().bind(**bound)
    return logger
