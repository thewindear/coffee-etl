"""Field-level extraction context with fallback, bounds checking, and AuditEvent collection."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime, tzinfo
from decimal import Decimal
from typing import Any, Literal, TypeVar

from coffee_etl.core.contracts import (
    AuditEvent,
    AuditScope,
    AuditSeverity,
    Stage,
    TaskEnvelope,
)
from coffee_etl.core.exceptions import PermanentError
from coffee_etl.transform.cleaners import (
    DEFAULT_CLEANER_PROFILE,
    CleanerProfile,
    clean_text,
    parse_bool,
    parse_datetime,
    parse_decimal,
    parse_flag,
    parse_int,
    parse_mapped,
)
from coffee_etl.transform.ops import TransformOp

OverflowPolicy = Literal["clamp_and_warn", "default_and_warn", "error"]
ErrorPolicy = Literal["default_and_warn", "error"]

T = TypeVar("T")
NumT = TypeVar("NumT", int, Decimal)


class FieldContext:
    """Per-record field extraction context recording field-level AuditEvents."""

    def __init__(
        self,
        *,
        envelope: TaskEnvelope,
        pipeline: str,
        target_table: str | None = None,
        biz_key: str | None = None,
        default_tz: tzinfo = UTC,
        cleaner_profile: CleanerProfile | None = None,
        _events: list[AuditEvent] | None = None,
    ) -> None:
        self._envelope = envelope
        self._pipeline = pipeline
        self._target_table = target_table
        self._biz_key = biz_key
        self._default_tz = default_tz
        self._cleaner_profile = cleaner_profile or DEFAULT_CLEANER_PROFILE
        self._events: list[AuditEvent] = _events if _events is not None else []

    def with_record(
        self,
        *,
        target_table: str | None = None,
        biz_key: str | None = None,
        cleaner_profile: CleanerProfile | None = None,
    ) -> FieldContext:
        """Create a child context sharing the same underlying event buffer for Fan-out rows."""
        return FieldContext(
            envelope=self._envelope,
            pipeline=self._pipeline,
            target_table=target_table if target_table is not None else self._target_table,
            biz_key=biz_key if biz_key is not None else self._biz_key,
            default_tz=self._default_tz,
            cleaner_profile=cleaner_profile or self._cleaner_profile,
            _events=self._events,
        )

    @property
    def events(self) -> tuple[AuditEvent, ...]:
        return tuple(self._events)

    @property
    def has_warnings(self) -> bool:
        return any(
            ev.severity in {AuditSeverity.WARNING, AuditSeverity.ERROR} for ev in self._events
        )

    def _record_event(
        self,
        *,
        field_name: str,
        severity: AuditSeverity,
        issue_code: str,
        message: str,
        raw_snippet: Any = None,
        resolved_value: Any = None,
        stage: Stage = Stage.CLEAN,
    ) -> None:
        self._events.append(
            AuditEvent(
                trace_id=self._envelope.trace_id,
                raw_ref=self._envelope.raw_ref,
                pipeline=self._pipeline,
                stage=stage,
                scope=AuditScope.FIELD,
                severity=severity,
                issue_code=issue_code,
                message=message,
                target_table=self._target_table,
                biz_key=self._biz_key,
                field_name=field_name,
                raw_snippet=None if raw_snippet is None else str(raw_snippet),
                resolved_value=None if resolved_value is None else str(resolved_value),
            )
        )

    def _resolve_candidate(
        self,
        field_name: str,
        value: Any,
        *,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        parser: Callable[[Any], T | None],
        required: bool,
        default: T | None,
        on_error: ErrorPolicy,
    ) -> tuple[T | None, Any]:
        candidates: list[tuple[bool, Any]] = [(False, value)]
        candidates.extend((True, fb) for fb in fallbacks)

        last_error: Exception | None = None
        last_bad_raw: Any = None

        for is_fallback, raw_cand in candidates:
            try:
                transformed = raw_cand
                for op in transforms:
                    if transformed is None:
                        break
                    transformed = op(transformed)
                parsed = parser(transformed)
            except Exception as exc:
                last_error = exc
                last_bad_raw = raw_cand
                continue

            if parsed is not None:
                if is_fallback:
                    self._record_event(
                        field_name=field_name,
                        severity=AuditSeverity.INFO,
                        issue_code="FALLBACK_USED",
                        message=f"Field '{field_name}' used fallback candidate",
                        raw_snippet=raw_cand,
                        resolved_value=parsed,
                    )
                return parsed, raw_cand

        if last_error is not None:
            if on_error == "error" or required:
                self._record_event(
                    field_name=field_name,
                    severity=AuditSeverity.ERROR,
                    issue_code="PARSE_ERROR",
                    message=f"Field '{field_name}' failed to parse: {last_error}",
                    raw_snippet=last_bad_raw,
                    stage=Stage.MAP,
                )
                raise PermanentError(
                    f"Field '{field_name}' parse error: {last_error}",
                    stage=Stage.MAP,
                    code="PARSE_ERROR",
                    cause=last_error,
                ) from last_error

            self._record_event(
                field_name=field_name,
                severity=AuditSeverity.WARNING,
                issue_code="PARSE_FALLBACK",
                message=f"Field '{field_name}' parse failed, falling back to default: {last_error}",
                raw_snippet=last_bad_raw,
                resolved_value=default,
            )
            return default, last_bad_raw

        if required:
            self._record_event(
                field_name=field_name,
                severity=AuditSeverity.ERROR,
                issue_code="MISSING_REQUIRED_FIELD",
                message=f"Required field '{field_name}' is missing or empty",
                stage=Stage.MAP,
            )
            raise PermanentError(
                f"Missing required field '{field_name}'",
                stage=Stage.MAP,
                code="MISSING_REQUIRED_FIELD",
            )

        if default is not None:
            self._record_event(
                field_name=field_name,
                severity=AuditSeverity.INFO,
                issue_code="DEFAULT_USED",
                message=f"Field '{field_name}' is empty, using default",
                resolved_value=default,
            )
        return default, value

    def _apply_numeric_bounds(
        self,
        field_name: str,
        val: NumT,
        raw_src: Any,
        *,
        min_val: NumT | None,
        max_val: NumT | None,
        default: NumT | None,
        on_overflow: OverflowPolicy,
    ) -> NumT | None:
        out_of_low = min_val is not None and val < min_val
        out_of_high = max_val is not None and val > max_val
        if not out_of_low and not out_of_high:
            return val

        if on_overflow == "error":
            self._record_event(
                field_name=field_name,
                severity=AuditSeverity.ERROR,
                issue_code="VALUE_OVERFLOW",
                message=f"Field '{field_name}' value {val} out of bounds [{min_val}, {max_val}]",
                raw_snippet=raw_src,
                stage=Stage.MAP,
            )
            raise PermanentError(
                f"Field '{field_name}' value {val} out of bounds",
                stage=Stage.MAP,
                code="VALUE_OVERFLOW",
            )

        if on_overflow == "default_and_warn":
            self._record_event(
                field_name=field_name,
                severity=AuditSeverity.WARNING,
                issue_code="VALUE_OVERFLOW_DEFAULT",
                message=(
                    f"Field '{field_name}' value {val} out of bounds [{min_val}, {max_val}], "
                    "reverted to default"
                ),
                raw_snippet=raw_src,
                resolved_value=default,
            )
            return default

        clamped: NumT = val
        if out_of_low and min_val is not None:
            clamped = min_val
        elif out_of_high and max_val is not None:
            clamped = max_val

        self._record_event(
            field_name=field_name,
            severity=AuditSeverity.WARNING,
            issue_code="VALUE_CLAMPED",
            message=(
                f"Field '{field_name}' value {val} clamped to {clamped} "
                f"(bounds [{min_val}, {max_val}])"
            ),
            raw_snippet=raw_src,
            resolved_value=clamped,
        )
        return clamped

    def derive(
        self,
        field_name: str,
        value: Any,
        *,
        transforms: Sequence[TransformOp] = (),
        default: Any = None,
        fallbacks: Sequence[Any] = (),
        on_error: ErrorPolicy = "default_and_warn",
    ) -> Any:
        """Derive a new optional field from `value` using composable `transforms`."""
        resolved, _ = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: v,
            required=False,
            default=default,
            on_error=on_error,
        )
        return resolved

    def req_derive(
        self,
        field_name: str,
        value: Any,
        *,
        transforms: Sequence[TransformOp] = (),
        fallbacks: Sequence[Any] = (),
    ) -> Any:
        """Derive a new required field from `value`; raises PermanentError if empty/failed."""
        resolved, _ = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: v,
            required=True,
            default=None,
            on_error="error",
        )
        assert resolved is not None
        return resolved

    def opt_str(
        self,
        field_name: str,
        value: Any,
        *,
        default: str | None = None,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        max_len: int | None = None,
        on_overflow: OverflowPolicy = "clamp_and_warn",
        profile: CleanerProfile | None = None,
    ) -> str | None:
        """Extract optional string with fallback, default, and max_len handling."""
        active_profile = profile or self._cleaner_profile
        resolved, raw_src = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: clean_text(v, profile=active_profile),
            required=False,
            default=default,
            on_error="default_and_warn",
        )
        if resolved is None or max_len is None or len(resolved) <= max_len:
            return resolved

        if on_overflow == "error":
            self._record_event(
                field_name=field_name,
                severity=AuditSeverity.ERROR,
                issue_code="STRING_OVERFLOW",
                message=f"Field '{field_name}' length {len(resolved)} exceeds max_len={max_len}",
                raw_snippet=raw_src,
                stage=Stage.MAP,
            )
            raise PermanentError(
                f"Field '{field_name}' exceeds max_len={max_len}",
                stage=Stage.MAP,
                code="STRING_OVERFLOW",
            )
        if on_overflow == "default_and_warn":
            self._record_event(
                field_name=field_name,
                severity=AuditSeverity.WARNING,
                issue_code="STRING_OVERFLOW_DEFAULT",
                message=f"Field '{field_name}' exceeds max_len={max_len}, reverted to default",
                raw_snippet=raw_src,
                resolved_value=default,
            )
            return default

        truncated = resolved[:max_len]
        self._record_event(
            field_name=field_name,
            severity=AuditSeverity.WARNING,
            issue_code="STRING_TRUNCATED",
            message=f"Field '{field_name}' truncated from {len(resolved)} to {max_len} chars",
            raw_snippet=raw_src,
            resolved_value=truncated,
        )
        return truncated

    def req_str(
        self,
        field_name: str,
        value: Any,
        *,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        max_len: int | None = None,
        on_overflow: OverflowPolicy = "clamp_and_warn",
        profile: CleanerProfile | None = None,
    ) -> str:
        """Extract required string; raises PermanentError if missing."""
        active_profile = profile or self._cleaner_profile
        resolved, raw_src = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: clean_text(v, profile=active_profile),
            required=True,
            default=None,
            on_error="error",
        )
        assert resolved is not None
        if max_len is None or len(resolved) <= max_len:
            return resolved

        if on_overflow == "error":
            self._record_event(
                field_name=field_name,
                severity=AuditSeverity.ERROR,
                issue_code="STRING_OVERFLOW",
                message=f"Field '{field_name}' length {len(resolved)} exceeds max_len={max_len}",
                raw_snippet=raw_src,
                stage=Stage.MAP,
            )
            raise PermanentError(
                f"Field '{field_name}' exceeds max_len={max_len}",
                stage=Stage.MAP,
                code="STRING_OVERFLOW",
            )
        truncated = resolved[:max_len]
        self._record_event(
            field_name=field_name,
            severity=AuditSeverity.WARNING,
            issue_code="STRING_TRUNCATED",
            message=f"Field '{field_name}' truncated from {len(resolved)} to {max_len} chars",
            raw_snippet=raw_src,
            resolved_value=truncated,
        )
        return truncated

    def opt_decimal(
        self,
        field_name: str,
        value: Any,
        *,
        default: Decimal | None = None,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        min_val: Decimal | None = None,
        max_val: Decimal | None = None,
        on_overflow: OverflowPolicy = "clamp_and_warn",
        on_error: ErrorPolicy = "default_and_warn",
        profile: CleanerProfile | None = None,
    ) -> Decimal | None:
        """Extract optional Decimal with currency/unit cleaning and bounds handling."""
        active_profile = profile or self._cleaner_profile
        resolved, raw_src = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: parse_decimal(v, profile=active_profile),
            required=False,
            default=default,
            on_error=on_error,
        )
        if resolved is None:
            return None
        return self._apply_numeric_bounds(
            field_name,
            resolved,
            raw_src,
            min_val=min_val,
            max_val=max_val,
            default=default,
            on_overflow=on_overflow,
        )

    def req_decimal(
        self,
        field_name: str,
        value: Any,
        *,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        min_val: Decimal | None = None,
        max_val: Decimal | None = None,
        on_overflow: OverflowPolicy = "clamp_and_warn",
        profile: CleanerProfile | None = None,
    ) -> Decimal:
        """Extract required Decimal; raises PermanentError if missing or unparseable."""
        active_profile = profile or self._cleaner_profile
        resolved, raw_src = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: parse_decimal(v, profile=active_profile),
            required=True,
            default=None,
            on_error="error",
        )
        assert resolved is not None
        bounded = self._apply_numeric_bounds(
            field_name,
            resolved,
            raw_src,
            min_val=min_val,
            max_val=max_val,
            default=None,
            on_overflow=on_overflow,
        )
        assert bounded is not None
        return bounded

    def opt_int(
        self,
        field_name: str,
        value: Any,
        *,
        default: int | None = None,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        min_val: int | None = None,
        max_val: int | None = None,
        on_overflow: OverflowPolicy = "clamp_and_warn",
        on_error: ErrorPolicy = "default_and_warn",
        profile: CleanerProfile | None = None,
    ) -> int | None:
        """Extract optional int with cleaning, fallback, and bounds handling."""
        active_profile = profile or self._cleaner_profile
        resolved, raw_src = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: parse_int(v, profile=active_profile),
            required=False,
            default=default,
            on_error=on_error,
        )
        if resolved is None:
            return None
        return self._apply_numeric_bounds(
            field_name,
            resolved,
            raw_src,
            min_val=min_val,
            max_val=max_val,
            default=default,
            on_overflow=on_overflow,
        )

    def req_int(
        self,
        field_name: str,
        value: Any,
        *,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        min_val: int | None = None,
        max_val: int | None = None,
        on_overflow: OverflowPolicy = "clamp_and_warn",
        profile: CleanerProfile | None = None,
    ) -> int:
        """Extract required int; raises PermanentError if missing or unparseable."""
        active_profile = profile or self._cleaner_profile
        resolved, raw_src = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: parse_int(v, profile=active_profile),
            required=True,
            default=None,
            on_error="error",
        )
        assert resolved is not None
        bounded = self._apply_numeric_bounds(
            field_name,
            resolved,
            raw_src,
            min_val=min_val,
            max_val=max_val,
            default=None,
            on_overflow=on_overflow,
        )
        assert bounded is not None
        return bounded

    def opt_datetime(
        self,
        field_name: str,
        value: Any,
        *,
        default: datetime | None = None,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        target_tz: tzinfo | None = None,
        naive_tz: tzinfo | None = None,
        on_error: ErrorPolicy = "default_and_warn",
        profile: CleanerProfile | None = None,
    ) -> datetime | None:
        """Extract optional timezone-aware datetime."""
        tz = target_tz or self._default_tz
        active_profile = profile or self._cleaner_profile
        resolved, _ = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: parse_datetime(
                v, target_tz=tz, naive_tz=naive_tz, profile=active_profile
            ),
            required=False,
            default=default,
            on_error=on_error,
        )
        return resolved

    def req_datetime(
        self,
        field_name: str,
        value: Any,
        *,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        target_tz: tzinfo | None = None,
        naive_tz: tzinfo | None = None,
        profile: CleanerProfile | None = None,
    ) -> datetime:
        """Extract required timezone-aware datetime; raises PermanentError if missing."""
        tz = target_tz or self._default_tz
        active_profile = profile or self._cleaner_profile
        resolved, _ = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: parse_datetime(
                v, target_tz=tz, naive_tz=naive_tz, profile=active_profile
            ),
            required=True,
            default=None,
            on_error="error",
        )
        assert resolved is not None
        return resolved

    def opt_bool(
        self,
        field_name: str,
        value: Any,
        *,
        default: bool | None = None,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        true_values: Iterable[str] | None = None,
        false_values: Iterable[str] | None = None,
        on_error: ErrorPolicy = "default_and_warn",
        profile: CleanerProfile | None = None,
    ) -> bool | None:
        """Extract optional bool."""
        active_profile = profile or self._cleaner_profile
        resolved, _ = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: parse_bool(
                v,
                true_values=true_values,
                false_values=false_values,
                profile=active_profile,
            ),
            required=False,
            default=default,
            on_error=on_error,
        )
        return resolved

    def req_bool(
        self,
        field_name: str,
        value: Any,
        *,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        true_values: Iterable[str] | None = None,
        false_values: Iterable[str] | None = None,
        profile: CleanerProfile | None = None,
    ) -> bool:
        """Extract required bool; raises PermanentError if missing or unparseable."""
        active_profile = profile or self._cleaner_profile
        resolved, _ = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: parse_bool(
                v,
                true_values=true_values,
                false_values=false_values,
                profile=active_profile,
            ),
            required=True,
            default=None,
            on_error="error",
        )
        assert resolved is not None
        return resolved

    def opt_flag(
        self,
        field_name: str,
        value: Any,
        *,
        default: int | None = None,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        true_values: Iterable[str] | None = None,
        false_values: Iterable[str] | None = None,
        on_error: ErrorPolicy = "default_and_warn",
        profile: CleanerProfile | None = None,
    ) -> int | None:
        """Extract optional 0/1 flag from boolean or custom tokens."""
        active_profile = profile or self._cleaner_profile
        resolved, _ = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: parse_flag(
                v,
                true_values=true_values,
                false_values=false_values,
                profile=active_profile,
            ),
            required=False,
            default=default,
            on_error=on_error,
        )
        return resolved

    def req_flag(
        self,
        field_name: str,
        value: Any,
        *,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        true_values: Iterable[str] | None = None,
        false_values: Iterable[str] | None = None,
        profile: CleanerProfile | None = None,
    ) -> int:
        """Extract required 0/1 flag; raises PermanentError if missing or unparseable."""
        active_profile = profile or self._cleaner_profile
        resolved, _ = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: parse_flag(
                v,
                true_values=true_values,
                false_values=false_values,
                profile=active_profile,
            ),
            required=True,
            default=None,
            on_error="error",
        )
        assert resolved is not None
        return resolved

    def opt_map(
        self,
        field_name: str,
        value: Any,
        mapping: Mapping[str, T],
        *,
        default: T | None = None,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        case_insensitive: bool = True,
        on_error: ErrorPolicy = "default_and_warn",
        profile: CleanerProfile | None = None,
    ) -> T | None:
        """Map optional string value via a lookup dict with fallback and warning audit."""
        active_profile = profile or self._cleaner_profile
        resolved, _ = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: parse_mapped(
                v,
                mapping,
                case_insensitive=case_insensitive,
                profile=active_profile,
            ),
            required=False,
            default=default,
            on_error=on_error,
        )
        return resolved

    def req_map(
        self,
        field_name: str,
        value: Any,
        mapping: Mapping[str, T],
        *,
        fallbacks: Sequence[Any] = (),
        transforms: Sequence[TransformOp] = (),
        case_insensitive: bool = True,
        profile: CleanerProfile | None = None,
    ) -> T:
        """Map required string value via a lookup dict; raises PermanentError on miss."""
        active_profile = profile or self._cleaner_profile
        resolved, _ = self._resolve_candidate(
            field_name,
            value,
            fallbacks=fallbacks,
            transforms=transforms,
            parser=lambda v: parse_mapped(
                v,
                mapping,
                case_insensitive=case_insensitive,
                profile=active_profile,
            ),
            required=True,
            default=None,
            on_error="error",
        )
        assert resolved is not None
        return resolved
