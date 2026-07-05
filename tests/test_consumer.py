import pytest

from app.messaging import PAYMENTS_DLX, PAYMENTS_RETRY_EXCHANGE
from app.models import PaymentStatus
from app.services.payment_consumer import app as consumer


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


@pytest.mark.asyncio
async def test_process_message_skips_when_payment_is_not_claimed(monkeypatch):
    finalized = []

    async def fake_claim_payment(_payment_id):
        return None

    async def fake_finalize_payment(payment_id, status):
        finalized.append((payment_id, status))

    monkeypatch.setattr(consumer, "_claim_payment", fake_claim_payment)
    monkeypatch.setattr(consumer, "_finalize_payment", fake_finalize_payment)

    await consumer._process_message({"payment_id": "00000000-0000-0000-0000-000000000001"})

    assert finalized == []


@pytest.mark.asyncio
async def test_process_message_finalizes_claimed_payment(monkeypatch):
    finalized = []
    payment = object()

    async def fake_claim_payment(_payment_id):
        return payment

    async def fake_process_payment():
        return PaymentStatus.succeeded

    async def fake_finalize_payment(payment_id, status):
        finalized.append((str(payment_id), status))

    monkeypatch.setattr(consumer, "_claim_payment", fake_claim_payment)
    monkeypatch.setattr(consumer, "process_payment", fake_process_payment)
    monkeypatch.setattr(consumer, "_finalize_payment", fake_finalize_payment)

    await consumer._process_message({"payment_id": "00000000-0000-0000-0000-000000000001"})

    assert finalized == [("00000000-0000-0000-0000-000000000001", PaymentStatus.succeeded)]


@pytest.mark.asyncio
async def test_process_message_releases_claimed_payment_on_gateway_error(monkeypatch):
    released = []
    payment = object()

    async def fake_claim_payment(_payment_id):
        return payment

    async def fake_process_payment():
        raise RuntimeError("gateway unavailable")

    async def fake_release_payment(payment_id):
        released.append(str(payment_id))

    monkeypatch.setattr(consumer, "_claim_payment", fake_claim_payment)
    monkeypatch.setattr(consumer, "process_payment", fake_process_payment)
    monkeypatch.setattr(consumer, "_release_payment", fake_release_payment)

    with pytest.raises(RuntimeError, match="gateway unavailable"):
        await consumer._process_message({"payment_id": "00000000-0000-0000-0000-000000000001"})

    assert released == ["00000000-0000-0000-0000-000000000001"]
