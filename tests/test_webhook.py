from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import httpx
import pytest

from app.models import PaymentCurrency, PaymentStatus
from app.webhook import (
    build_webhook_payload,
    mark_delivery_delivered,
    mark_delivery_retry_or_failed,
    send_webhook_with_retry,
)


def test_build_webhook_payload_serializes_payment():
    payment = _payment(status=PaymentStatus.succeeded)

    payload = build_webhook_payload(payment)

    assert payload == {
        "payment_id": str(payment.id),
        "status": "succeeded",
        "amount": "1200.50",
        "currency": "RUB",
        "description": "Order #1001",
        "metadata": {"order_id": "1001"},
        "created_at": payment.created_at.isoformat(),
        "processed_at": payment.processed_at.isoformat(),
    }


@pytest.mark.asyncio
async def test_send_webhook_retries_until_success(monkeypatch):
    calls = []

    class FakeAsyncClient:
        def __init__(self, timeout):
            self.timeout = timeout

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return None

        async def post(self, url, json):
            calls.append((url, json))
            if len(calls) == 1:
                return _response(500, url)
            return _response(204, url)

    async def fake_sleep(_delay):
        return None

    monkeypatch.setattr("app.webhook.httpx.AsyncClient", FakeAsyncClient)
    monkeypatch.setattr("app.webhook.asyncio.sleep", fake_sleep)

    await send_webhook_with_retry(_payment(), attempts=2)

    assert len(calls) == 2
    assert calls[0][0] == "https://example.com/webhook"


@pytest.mark.asyncio
async def test_send_webhook_raises_after_all_attempts(monkeypatch):
    class FakeAsyncClient:
        def __init__(self, timeout):
            self.timeout = timeout

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return None

        async def post(self, url, json):
            return _response(500, url)

    async def fake_sleep(_delay):
        return None

    monkeypatch.setattr("app.webhook.httpx.AsyncClient", FakeAsyncClient)
    monkeypatch.setattr("app.webhook.asyncio.sleep", fake_sleep)

    with pytest.raises(httpx.HTTPStatusError):
        await send_webhook_with_retry(_payment(), attempts=2)


def _payment(status=PaymentStatus.pending):
    return type(
        "PaymentModel",
        (),
        {
            "id": uuid4(),
            "amount": Decimal("1200.50"),
            "currency": PaymentCurrency.RUB,
            "description": "Order #1001",
            "metadata_": {"order_id": "1001"},
            "status": status,
            "webhook_url": "https://example.com/webhook",
            "created_at": datetime(2026, 6, 30, 10, 0, tzinfo=UTC),
            "processed_at": datetime(2026, 6, 30, 10, 1, tzinfo=UTC),
        },
    )()


def _response(status_code, url):
    return httpx.Response(status_code, request=httpx.Request("POST", url))


def test_mark_delivery_delivered_updates_delivery_state():
    delivery = _delivery()

    mark_delivery_delivered(delivery)

    assert delivery.status == "delivered"
    assert delivery.attempts == 1
    assert delivery.last_error is None
    assert delivery.delivered_at is not None


def test_mark_delivery_retry_or_failed_schedules_retry(monkeypatch):
    delivery = _delivery()
    monkeypatch.setattr("app.webhook.settings.webhook_max_attempts", 5)
    monkeypatch.setattr("app.webhook.settings.webhook_retry_base_seconds", 2)

    mark_delivery_retry_or_failed(delivery, RuntimeError("temporary error"))

    assert delivery.status == "pending"
    assert delivery.attempts == 1
    assert delivery.last_error == "temporary error"
    assert delivery.next_attempt_at > delivery.created_at


def test_mark_delivery_retry_or_failed_marks_failed_after_max_attempts(monkeypatch):
    delivery = _delivery(attempts=4)
    monkeypatch.setattr("app.webhook.settings.webhook_max_attempts", 5)

    mark_delivery_retry_or_failed(delivery, RuntimeError("permanent error"))

    assert delivery.status == "failed"
    assert delivery.attempts == 5
    assert delivery.last_error == "permanent error"


def _delivery(attempts=0):
    now = datetime(2026, 6, 30, 10, 0, tzinfo=UTC)
    return type(
        "WebhookDeliveryModel",
        (),
        {
            "attempts": attempts,
            "status": "pending",
            "last_error": None,
            "created_at": now,
            "updated_at": now,
            "next_attempt_at": now,
            "delivered_at": None,
        },
    )()
