from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.models import PaymentCurrency, PaymentStatus
from app.schemas import PaymentCreate, PaymentDetail


def test_payment_create_accepts_valid_payload():
    payload = PaymentCreate(
        amount=Decimal("1200.50"),
        currency=PaymentCurrency.RUB,
        description="Order #1001",
        metadata={"order_id": "1001"},
        webhook_url="https://example.com/webhook",
    )

    assert payload.amount == Decimal("1200.50")
    assert payload.currency == PaymentCurrency.RUB
    assert payload.metadata == {"order_id": "1001"}


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("amount", Decimal("0")),
        ("currency", "GBP"),
        ("description", ""),
        ("webhook_url", "not-a-url"),
    ],
)
def test_payment_create_rejects_invalid_payload(field, value):
    data = {
        "amount": Decimal("1200.50"),
        "currency": "RUB",
        "description": "Order #1001",
        "metadata": {},
        "webhook_url": "https://example.com/webhook",
    }
    data[field] = value

    with pytest.raises(ValidationError):
        PaymentCreate(**data)


def test_payment_detail_reads_metadata_from_model_attribute_alias():
    payment_id = uuid4()
    created_at = datetime.now(UTC)
    model = type(
        "PaymentModel",
        (),
        {
            "id": payment_id,
            "amount": Decimal("10.00"),
            "currency": PaymentCurrency.USD,
            "description": "Order",
            "metadata_": {"source": "test"},
            "status": PaymentStatus.pending,
            "idempotency_key": "key-1",
            "webhook_url": "https://example.com/webhook",
            "created_at": created_at,
            "processed_at": None,
        },
    )()

    detail = PaymentDetail.model_validate(model)

    assert detail.metadata == {"source": "test"}
    assert detail.model_dump(mode="json")["metadata"] == {"source": "test"}

