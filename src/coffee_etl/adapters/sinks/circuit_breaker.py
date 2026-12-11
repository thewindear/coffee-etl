"""Downstream database circuit breaker to prevent cascading failures."""

from __future__ import annotations

import time
from collections.abc import Callable
from enum import StrEnum

from coffee_etl.core.contracts import Stage
from coffee_etl.core.exceptions import TransientError


class CircuitState(StrEnum):
    """States of the downstream circuit breaker."""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreaker:
    """Three-state circuit breaker guarding downstream database calls."""

    def __init__(
        self,
        *,
        failure_threshold: int = 5,
        recovery_timeout_sec: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if failure_threshold <= 0:
            raise ValueError("failure_threshold must be positive")
        if recovery_timeout_sec < 0:
            raise ValueError("recovery_timeout_sec must be non-negative")
        self._failure_threshold = failure_threshold
        self._recovery_timeout_sec = recovery_timeout_sec
        self._clock = clock
        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._opened_at: float | None = None
        self._half_open_probe_in_flight = False

    @property
    def state(self) -> CircuitState:
        return self._state

    @property
    def consecutive_failures(self) -> int:
        return self._consecutive_failures

    def before_call(self) -> None:
        """Check whether a downstream call may proceed; raises TransientError when open."""
        if self._state == CircuitState.CLOSED:
            return

        if self._state == CircuitState.OPEN:
            assert self._opened_at is not None
            elapsed = self._clock() - self._opened_at
            if elapsed >= self._recovery_timeout_sec:
                self._state = CircuitState.HALF_OPEN
                self._half_open_probe_in_flight = True
                return
            raise TransientError(
                "Database circuit breaker is OPEN; skipping write",
                stage=Stage.LOAD,
                code="CIRCUIT_OPEN",
            )

        # HALF_OPEN: allow only one concurrent probe at a time
        if self._half_open_probe_in_flight:
            raise TransientError(
                "Database circuit breaker is HALF_OPEN (probe in flight)",
                stage=Stage.LOAD,
                code="CIRCUIT_OPEN",
            )
        self._half_open_probe_in_flight = True

    def record_success(self) -> None:
        """Reset failures and close the circuit."""
        self._consecutive_failures = 0
        self._opened_at = None
        self._half_open_probe_in_flight = False
        self._state = CircuitState.CLOSED

    def record_failure(self) -> None:
        """Record a transient downstream failure and trip OPEN if threshold is reached."""
        self._half_open_probe_in_flight = False
        if self._state == CircuitState.HALF_OPEN:
            self._state = CircuitState.OPEN
            self._opened_at = self._clock()
            self._consecutive_failures = self._failure_threshold
            return

        self._consecutive_failures += 1
        if self._consecutive_failures >= self._failure_threshold:
            self._state = CircuitState.OPEN
            self._opened_at = self._clock()
