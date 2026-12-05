"""Strict consumer validation; producer models deliberately allow injected faults."""

from __future__ import annotations

from datetime import UTC
from decimal import Decimal
from typing import Annotated

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
)

from simulator.models import EventType, PaymentChannel, PaymentMethod

NonEmptyString = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class SilverPaymentEvent(BaseModel):
    """Known S1 fields; extra JSON fields remain available in Bronze raw_payload."""

    model_config = ConfigDict(strict=True, extra="ignore")

    event_id: NonEmptyString
    transaction_id: NonEmptyString
    event_type: EventType
    event_time: AwareDatetime
    ingestion_time: AwareDatetime
    user_id: NonEmptyString
    merchant_id: NonEmptyString
    payment_channel: PaymentChannel
    payment_method: PaymentMethod
    amount_minor: int = Field(ge=0, le=2**63 - 1)
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    status_reason: str | None = None
    producer_version: NonEmptyString


def validate_payload(raw_payload: str | None) -> dict:
    """Return a Spark-UDF-compatible struct without collecting rows on the driver.

    Strict JSON-mode validation accepts ISO timestamps and enum string values,
    but rejects quoted/float/bool amounts and numeric identifiers. Unexpected
    infrastructure/programming errors propagate and fail the job.
    """
    if raw_payload is None:
        return {"event": None, "errors": ["payload:missing"]}
    try:
        event = SilverPaymentEvent.model_validate_json(raw_payload)
    except ValidationError as exc:
        errors = sorted(
            {
                f"{'.'.join(map(str, error['loc'])) or 'payload'}:{error['type']}"
                for error in exc.errors(include_input=False, include_url=False)
            }
        )
        return {"event": None, "errors": errors}

    # mode='json' would serialize money/timestamps; Spark needs native Python types.
    result = event.model_dump()
    for name in ("event_type", "payment_channel", "payment_method"):
        result[name] = result[name].value
    for name in ("event_time", "ingestion_time"):
        result[name] = result[name].astimezone(UTC)
    return {"event": result, "errors": []}


def circuit_breaker_tripped(
    total: int, invalid: int, threshold: float = 0.05, min_batch_size: int = 50
) -> bool:
    """Strictly greater than threshold: exactly 5% is allowed by the SRS."""
    if total < 0 or not 0 <= invalid <= total:
        raise ValueError("Counts must satisfy 0 <= invalid <= total")
    rate = Decimal(str(threshold))
    if not rate.is_finite() or not 0 <= rate <= 1 or min_batch_size < 1:
        raise ValueError("Threshold must be in [0, 1]; min_batch_size must be >= 1")
    return total >= min_batch_size and Decimal(invalid) > rate * total
