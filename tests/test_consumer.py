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


@pytest.mark.asyncio
async def test_retry_or_dead_letter_starts_retry_when_header_is_missing(monkeypatch):
    published = []

    async def fake_publish(payload, **kwargs):
        published.append((payload, kwargs))

    monkeypatch.setattr(consumer.broker, "publish", fake_publish)

    await consumer._retry_or_dead_letter(
        {"payment_id": "payment-1"},
        _message(headers={}),
        RuntimeError("temporary error"),
    )

    assert published[0][1]["routing_key"] == "payments.retry.1"
    assert published[0][1]["headers"] == {"retry_attempt": 1}


def _message(headers):
    return type("Message", (), {"headers": headers})()


@pytest.mark.asyncio
async def test_process_message_skips_when_payment_is_not_claimed(monkeypatch):
    gateway_calls = []

    async def fake_load_pending_payment(_uow, _payment_id):
        return None

    async def fake_process_payment():
        gateway_calls.append("called")
        return PaymentStatus.succeeded

    monkeypatch.setattr(consumer, "_load_pending_payment", fake_load_pending_payment)
    monkeypatch.setattr(consumer, "process_payment", fake_process_payment)
    monkeypatch.setattr(consumer, "SqlAlchemyUnitOfWork", _unit_of_work_factory)

    await consumer._process_message({"payment_id": "00000000-0000-0000-0000-000000000001"})

    assert gateway_calls == []


@pytest.mark.asyncio
async def test_process_message_finalizes_payment_and_sends_webhook(monkeypatch):
    webhook_calls = []
    payment = type("PaymentModel", (), {"status": PaymentStatus.pending, "processed_at": None})()

    async def fake_load_pending_payment(_uow, _payment_id):
        return payment

    async def fake_process_payment():
        return PaymentStatus.succeeded

    async def fake_send_webhook(sent_payment):
        webhook_calls.append(sent_payment)

    monkeypatch.setattr(consumer, "_load_pending_payment", fake_load_pending_payment)
    monkeypatch.setattr(consumer, "process_payment", fake_process_payment)
    monkeypatch.setattr(consumer, "send_webhook", fake_send_webhook)
    monkeypatch.setattr(consumer, "SqlAlchemyUnitOfWork", _unit_of_work_factory)

    await consumer._process_message({"payment_id": "00000000-0000-0000-0000-000000000001"})

    assert payment.status == PaymentStatus.succeeded
    assert payment.processed_at is not None
    assert webhook_calls == [payment]


@pytest.mark.asyncio
async def test_process_message_propagates_gateway_error(monkeypatch):
    payment = type("PaymentModel", (), {"status": PaymentStatus.pending, "processed_at": None})()

    async def fake_load_pending_payment(_uow, _payment_id):
        return payment

    async def fake_process_payment():
        raise RuntimeError("gateway unavailable")

    monkeypatch.setattr(consumer, "_load_pending_payment", fake_load_pending_payment)
    monkeypatch.setattr(consumer, "process_payment", fake_process_payment)
    monkeypatch.setattr(consumer, "SqlAlchemyUnitOfWork", _unit_of_work_factory)

    with pytest.raises(RuntimeError, match="gateway unavailable"):
        await consumer._process_message({"payment_id": "00000000-0000-0000-0000-000000000001"})

    assert payment.status == PaymentStatus.pending


@pytest.mark.asyncio
async def test_process_message_propagates_webhook_error(monkeypatch):
    payment = type("PaymentModel", (), {"status": PaymentStatus.pending, "processed_at": None})()

    async def fake_load_pending_payment(_uow, _payment_id):
        return payment

    async def fake_process_payment():
        return PaymentStatus.succeeded

    async def fake_send_webhook(_payment):
        raise RuntimeError("webhook unavailable")

    monkeypatch.setattr(consumer, "_load_pending_payment", fake_load_pending_payment)
    monkeypatch.setattr(consumer, "process_payment", fake_process_payment)
    monkeypatch.setattr(consumer, "send_webhook", fake_send_webhook)
    monkeypatch.setattr(consumer, "SqlAlchemyUnitOfWork", _unit_of_work_factory)

    with pytest.raises(RuntimeError, match="webhook unavailable"):
        await consumer._process_message({"payment_id": "00000000-0000-0000-0000-000000000001"})


@pytest.mark.asyncio
async def test_load_pending_payment_returns_none_for_final_payment():
    payment = type("PaymentModel", (), {"status": PaymentStatus.succeeded})()

    loaded = await consumer._load_pending_payment(
        _FakeUnitOfWork(payment),
        "00000000-0000-0000-0000-000000000001",
    )

    assert loaded is None


@pytest.mark.asyncio
async def test_load_pending_payment_raises_for_missing_payment():
    with pytest.raises(LookupError, match="not found"):
        await consumer._load_pending_payment(
            _FakeUnitOfWork(None),
            "00000000-0000-0000-0000-000000000001",
        )


def _unit_of_work_factory():
    return _FakeUnitOfWork()


class _FakeUnitOfWork:
    def __init__(self, payment=None):
        self.payments = _FakePaymentRepository(payment)
        self.committed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return None

    async def flush(self):
        return None

    async def commit(self):
        self.committed = True


class _FakePaymentRepository:
    def __init__(self, payment):
        self.payment = payment

    async def get_pending_for_update(self, payment_id):
        if self.payment is None:
            raise LookupError(f"Payment {payment_id} not found")
        if self.payment.status != PaymentStatus.pending:
            return None
        return self.payment
