from decimal import Decimal

import pytest
from sqlalchemy.exc import IntegrityError

from app.models import PaymentCurrency, PaymentStatus
from app.schemas import PaymentCreate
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

    assert await create_payment(_FakeUnitOfWork(existing=existing), payload, "key-1") is existing


@pytest.mark.asyncio
async def test_create_payment_allows_existing_without_request_hash(monkeypatch):
    payload = _payment_create()
    existing = type("PaymentModel", (), {"request_hash": None})()

    assert await create_payment(_FakeUnitOfWork(existing=existing), payload, "key-1") is existing


@pytest.mark.asyncio
async def test_create_payment_rejects_reused_idempotency_key_with_different_payload(monkeypatch):
    original = _payment_create(description="Original")
    changed = _payment_create(description="Changed")
    existing = type("PaymentModel", (), {"request_hash": build_payment_request_hash(original)})()

    with pytest.raises(IdempotencyConflictError):
        await create_payment(_FakeUnitOfWork(existing=existing), changed, "key-1")


@pytest.mark.asyncio
async def test_create_payment_reraises_integrity_error_when_existing_payment_is_missing(
    monkeypatch,
):
    uow = _FakeUnitOfWork(existing=None, flush_error=IntegrityError("insert payment", {}, None))

    with pytest.raises(IntegrityError):
        await create_payment(uow, _payment_create(), "key-1")

    assert uow.payments.idempotency_key_calls == 2
    assert uow.rolled_back is True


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


class _FakeUnitOfWork:
    def __init__(self, existing=None, flush_error=None):
        self.payments = _FakePaymentRepository(existing)
        self.outbox = _FakeOutboxRepository()
        self.flush_error = flush_error
        self.rolled_back = False
        self.committed = False
        self.refreshed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return None

    async def flush(self):
        if self.flush_error is not None:
            raise self.flush_error

    async def commit(self):
        self.committed = True

    async def rollback(self):
        self.rolled_back = True

    async def refresh(self, _instance):
        self.refreshed = True


class _FakePaymentRepository:
    def __init__(self, existing):
        self.existing = existing
        self.added = []
        self.idempotency_key_calls = 0

    async def get_by_idempotency_key(self, _key):
        self.idempotency_key_calls += 1
        return self.existing

    def add(self, payment):
        payment.id = "payment-1"
        payment.status = PaymentStatus.pending
        self.added.append(payment)


class _FakeOutboxRepository:
    def __init__(self):
        self.created_payment_ids = []

    def add_payment_created(self, payment_id):
        self.created_payment_ids.append(payment_id)
