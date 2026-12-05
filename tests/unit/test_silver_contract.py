"""Consumer contract and SRS circuit-breaker boundaries without a Spark runtime."""

import json
from datetime import UTC, datetime

import pytest

from digital_payments_lakehouse.silver.contract import (
    circuit_breaker_tripped,
    validate_payload,
)


def payload(**changes):
    event = {
        "event_id": "evt-1",
        "transaction_id": "tx-1",
        "event_type": "COMPLETED",
        "event_time": "2026-10-24T00:30:00+07:00",
        "ingestion_time": "2026-10-24T00:30:01+07:00",
        "user_id": "usr-1",
        "merchant_id": "mer-1",
        "payment_channel": "BANK_A",
        "payment_method": "BANK_TRANSFER",
        "amount_minor": 100000,
        "currency": "VND",
        "status_reason": None,
        "producer_version": "v1.0",
    }
    event.update(changes)
    return json.dumps(event)


def test_valid_additive_field_and_utc_normalization():
    result = validate_payload(payload(new_optional_field={"nested": True}))
    assert result["errors"] == []
    assert result["event"]["event_time"] == datetime(2026, 10, 23, 17, 30, tzinfo=UTC)
    assert result["event"]["amount_minor"] == 100000
    assert result["event"]["event_type"] == "COMPLETED"


@pytest.mark.parametrize("amount", [-1, 1.5, 1.0, "100000", True, 2**63, None])
def test_money_rejects_invalid_types_negative_and_bigint_overflow(amount):
    result = validate_payload(payload(amount_minor=amount))
    assert result["event"] is None
    assert any(code.startswith("amount_minor:") for code in result["errors"])


@pytest.mark.parametrize("amount", [0, 2**63 - 1])
def test_money_accepts_signed_bigint_boundaries(amount):
    assert validate_payload(payload(amount_minor=amount))["errors"] == []


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("event_id", None),
        ("transaction_id", "   "),
        ("user_id", 42),
        ("event_type", "BAD_STATE"),
        ("payment_channel", "UNKNOWN"),
        ("payment_method", "CASH"),
        ("event_time", "not-a-date"),
        ("event_time", "2026-10-24T00:30:00"),
        ("ingestion_time", "2026-10-24T00:30:00"),
        ("currency", "vnd"),
    ],
)
def test_required_fields_enums_and_aware_timestamps(field, value):
    result = validate_payload(payload(**{field: value}))
    assert result["event"] is None
    assert any(code.startswith(f"{field}:") for code in result["errors"])


@pytest.mark.parametrize("raw", [None, "{broken", "null", "[]", '"text"'])
def test_malformed_or_non_object_json(raw):
    result = validate_payload(raw)
    assert result["event"] is None
    assert result["errors"]


def test_missing_field_and_multiple_errors_are_reported_without_raw_input():
    raw = json.loads(payload(amount_minor=-1, event_type="INVALID"))
    del raw["event_id"]
    errors = validate_payload(json.dumps(raw))["errors"]
    assert len(errors) == 3
    assert "event_id:missing" in errors
    assert all("INVALID" not in code for code in errors)


@pytest.mark.parametrize(
    ("total", "invalid", "expected"),
    [
        (0, 0, False),
        (49, 49, False),
        (50, 2, False),
        (50, 3, True),
        (100, 5, False),
        (100, 6, True),
        (100, 0, False),
    ],
)
def test_circuit_breaker_matches_srs(total, invalid, expected):
    assert circuit_breaker_tripped(total, invalid) is expected


@pytest.mark.parametrize(
    "kwargs",
    [
        {"threshold": -0.1},
        {"threshold": 1.1},
        {"threshold": float("nan")},
        {"min_batch_size": 0},
        {"total": 1, "invalid": 2},
    ],
)
def test_invalid_gate_configuration_fails(kwargs):
    with pytest.raises(ValueError):
        circuit_breaker_tripped(**({"total": 0, "invalid": 0} | kwargs))
