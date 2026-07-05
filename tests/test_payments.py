from decimal import Decimal

import pytest

from app.models import PaymentCurrency
from app.schemas import PaymentCreate
from app.services import payments
from app.services.payments import (
    IdempotencyConflictError,
    build_payment_request_hash,
    create_payment,
)


def test_build_payment_request_hash_is_stable_for_equivalent_payloads():
    first = _payment_create(metadata={"order_id": "1001", "source": "manual"})
    second = _payment_create(metadata={"source": "manual", "order_id": "1001"})

    assert build_payment_request_hash(first) == build_payment_request_hash(second)


def test_build_payment_request_hash_changes_when_payload_changes():
    first = _payment_create(description="Order #1001")
    second = _payment_create(description="Order #1002")

    assert build_payment_request_hash(first) != build_payment_request_hash(second)


@pytest.mark.asyncio
async def test_create_payment_returns_existing_for_same_idempotency_payload(monkeypatch):
    payload = _payment_create()
    existing = type("PaymentModel", (), {"request_hash": build_payment_request_hash(payload)})()

    async def fake_get_payment_by_idempotency_key(_session, _key):
        return existing

    monkeypatch.setattr(
        payments, "get_payment_by_idempotency_key", fake_get_payment_by_idempotency_key
    )

    assert await create_payment(object(), payload, "key-1") is existing


@pytest.mark.asyncio
async def test_create_payment_rejects_reused_idempotency_key_with_different_payload(monkeypatch):
    original = _payment_create(description="Original")
    changed = _payment_create(description="Changed")
    existing = type("PaymentModel", (), {"request_hash": build_payment_request_hash(original)})()

    async def fake_get_payment_by_idempotency_key(_session, _key):
        return existing

    monkeypatch.setattr(
        payments, "get_payment_by_idempotency_key", fake_get_payment_by_idempotency_key
    )

    with pytest.raises(IdempotencyConflictError):
        await create_payment(object(), changed, "key-1")


def _payment_create(**overrides):
    data = {
        "amount": Decimal("1200.50"),
        "currency": PaymentCurrency.RUB,
        "description": "Order #1001",
        "metadata": {"order_id": "1001"},
        "webhook_url": "https://example.com/webhook",
    }
    data.update(overrides)
    return PaymentCreate(**data)
