"""Unit tests for core contracts and enums."""

from __future__ import annotations

import pytest
from pydantic import BaseModel, ValidationError

from coffee_etl.core.contracts import (
    MAX_RAW_SNIPPET_LEN,
    AuditEvent,
    AuditScope,
    AuditSeverity,
    ErrorKind,
    PayloadRef,
    Stage,
    TableModel,
    TaskEnvelope,
    WriteMode,
    resolve_table_name,
)


def test_enums_values_and_validation() -> None:
    assert Stage.FETCH == "fetch"
    assert Stage.LOAD == "load"
    assert WriteMode.MERGE_BY_SELECT == "merge_by_select"
    assert ErrorKind.TRANSIENT == "transient"
    assert ErrorKind.PERMANENT == "permanent"

    with pytest.raises(ValueError):
        Stage("unknown_stage")
    with pytest.raises(ValueError):
        WriteMode("truncate_all")


def test_task_envelope_claim_check_and_size_estimation() -> None:
    ref = PayloadRef(scheme="oss", uri="oss://bucket/raw/item_1.html", size_bytes=2048)
    env = TaskEnvelope(payload_ref=ref)

    assert env.raw_ref == "oss://bucket/raw/item_1.html"
    assert env.payload_ref.inline_bytes is None
    assert env.estimated_size_bytes == 2048

    env_explicit = TaskEnvelope(payload_ref=ref, size_bytes=4096, raw_ref="custom-ref")
    assert env_explicit.raw_ref == "custom-ref"
    assert env_explicit.estimated_size_bytes == 4096

    inline_ref = PayloadRef(scheme="inline", uri="mem://1", inline_bytes=b"abcde")
    env_inline = TaskEnvelope(payload_ref=inline_ref)
    assert env_inline.estimated_size_bytes == 5

    empty_ref = PayloadRef(scheme="http", uri="https://example.com/1")
    assert TaskEnvelope(payload_ref=empty_ref).estimated_size_bytes == 1


def test_audit_event_truncates_raw_snippet_and_validates_scope() -> None:
    long_text = "x" * (MAX_RAW_SNIPPET_LEN + 50)
    field_event = AuditEvent(
        trace_id="t1",
        raw_ref="oss://bucket/a.html",
        pipeline="taobao_html",
        stage=Stage.CLEAN,
        scope=AuditScope.FIELD,
        severity=AuditSeverity.WARNING,
        issue_code="OVERFLOW",
        message="price overflow",
        target_table="products",
        biz_key="sku_1",
        field_name="price",
        raw_snippet=long_text,
        resolved_value="999",
    )
    assert field_event.raw_snippet is not None
    assert len(field_event.raw_snippet) == MAX_RAW_SNIPPET_LEN
    assert field_event.raw_snippet.endswith("...")

    record_event = AuditEvent(
        trace_id="t1",
        raw_ref="oss://bucket/a.html",
        pipeline="taobao_html",
        stage=Stage.FETCH,
        scope=AuditScope.RECORD,
        severity=AuditSeverity.ERROR,
        issue_code="DOWNLOAD_FAILED",
        message="timeout",
    )
    assert record_event.field_name is None

    with pytest.raises(ValidationError):
        AuditEvent(
            trace_id="t1",
            raw_ref="oss://bucket/a.html",
            pipeline="taobao_html",
            stage=Stage.FETCH,
            scope=AuditScope.RECORD,
            severity=AuditSeverity.ERROR,
            issue_code="BAD",
            message="record scope must not set field_name",
            field_name="price",
        )


def test_resolve_table_name() -> None:
    class Product(TableModel):
        __table_name__ = "t_products"
        id: int

    class PlainRow(BaseModel):
        id: int

    assert resolve_table_name(Product(id=1)) == "t_products"
    assert resolve_table_name(PlainRow(id=1)) == "plainrow"
