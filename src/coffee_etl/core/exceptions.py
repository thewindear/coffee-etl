"""Structured exception hierarchy for retry vs isolation decisions."""

from __future__ import annotations

from coffee_etl.core.contracts import ErrorKind, Stage


class CoffeeETLError(Exception):
    """Base exception for all coffee-etl errors."""

    kind: ErrorKind = ErrorKind.PERMANENT

    def __init__(
        self,
        message: str,
        *,
        stage: Stage | None = None,
        code: str = "ETL_ERROR",
        cause: Exception | None = None,
    ) -> None:
        super().__init__(message)
        self.stage = stage
        self.code = code
        if cause is not None:
            self.__cause__ = cause


class TransientError(CoffeeETLError):
    """Retryable error such as network timeout, 429/503, or transient deadlock."""

    kind: ErrorKind = ErrorKind.TRANSIENT

    def __init__(
        self,
        message: str,
        *,
        stage: Stage | None = None,
        code: str = "TRANSIENT_ERROR",
        cause: Exception | None = None,
    ) -> None:
        super().__init__(message, stage=stage, code=code, cause=cause)


class PermanentError(CoffeeETLError):
    """Non-retryable error such as malformed payload, schema error, or constraint violation."""

    kind: ErrorKind = ErrorKind.PERMANENT

    def __init__(
        self,
        message: str,
        *,
        stage: Stage | None = None,
        code: str = "PERMANENT_ERROR",
        cause: Exception | None = None,
    ) -> None:
        super().__init__(message, stage=stage, code=code, cause=cause)


class BatchPartialFailureError(PermanentError):
    """Raised when batch bisect isolates failing row indices while valid rows succeeded."""

    def __init__(
        self,
        message: str,
        *,
        failed_indices: dict[int, Exception],
        stage: Stage = Stage.LOAD,
        code: str = "BATCH_PARTIAL_FAILURE",
    ) -> None:
        super().__init__(message, stage=stage, code=code)
        self.failed_indices = failed_indices


def classify_error(exc: Exception) -> ErrorKind:
    """Classify an arbitrary exception into TRANSIENT or PERMANENT."""
    if isinstance(exc, CoffeeETLError):
        return exc.kind
    return ErrorKind.PERMANENT
