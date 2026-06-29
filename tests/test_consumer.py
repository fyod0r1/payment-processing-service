import pytest

from app import consumer
from app.messaging import PAYMENTS_DLX, PAYMENTS_RETRY_EXCHANGE


@pytest.mark.asyncio
async def test_retry_or_dead_letter_publishes_to_next_retry_queue(monkeypatch):
    published = []

    async def fake_publish(payload, **kwargs):
        published.append((payload, kwargs))

    monkeypatch.setattr(consumer.broker, "publish", fake_publish)

    await consumer._retry_or_dead_letter(
        {"payment_id": "payment-1"},
        _message(headers={"retry_attempt": 1}),
        RuntimeError("temporary error"),
    )

    assert published == [
        (
            {"payment_id": "payment-1"},
            {
                "exchange": PAYMENTS_RETRY_EXCHANGE,
                "routing_key": "payments.retry.2",
                "persist": True,
                "headers": {"retry_attempt": 2},
            },
        )
    ]


@pytest.mark.asyncio
async def test_retry_or_dead_letter_publishes_to_dlq_after_three_retries(monkeypatch):
    published = []

    async def fake_publish(payload, **kwargs):
        published.append((payload, kwargs))

    monkeypatch.setattr(consumer.broker, "publish", fake_publish)

    await consumer._retry_or_dead_letter(
        {"payment_id": "payment-1"},
        _message(headers={"retry_attempt": 3}),
        RuntimeError("permanent error"),
    )

    payload, kwargs = published[0]
    assert payload["payment_id"] == "payment-1"
    assert payload["error"] == "permanent error"
    assert "failed_at" in payload
    assert kwargs == {
        "exchange": PAYMENTS_DLX,
        "routing_key": "payments.failed",
        "persist": True,
        "headers": {"retry_attempt": 4},
    }


def _message(headers):
    return type("Message", (), {"headers": headers})()

