from datetime import UTC, datetime

import pytest

from app.services import outbox


@pytest.mark.asyncio
async def test_publish_outbox_batch_marks_message_published(monkeypatch):
    message = _message()
    published = []
    session = _FakeOutboxSession([message])

    async def fake_publish(payload, **kwargs):
        published.append((payload, kwargs))

    monkeypatch.setattr(outbox, "SessionLocal", lambda: session)
    monkeypatch.setattr(outbox.broker, "publish", fake_publish)

    processed = await outbox.publish_outbox_batch()

    assert processed == 1
    assert session.committed is True
    assert message.published_at is not None
    assert message.attempts == 1
    assert message.last_error is None
    assert published[0][0] == {"payment_id": "payment-1"}
    assert published[0][1]["routing_key"] == "payments.new"
    assert published[0][1]["headers"] == {"outbox_id": "101", "retry_attempt": 0}


@pytest.mark.asyncio
async def test_publish_outbox_batch_keeps_unpublished_on_broker_error(monkeypatch):
    message = _message()
    session = _FakeOutboxSession([message])

    async def fake_publish(_payload, **_kwargs):
        raise RuntimeError("rabbit unavailable")

    monkeypatch.setattr(outbox, "SessionLocal", lambda: session)
    monkeypatch.setattr(outbox.broker, "publish", fake_publish)

    processed = await outbox.publish_outbox_batch()

    assert processed == 1
    assert session.committed is True
    assert message.published_at is None
    assert message.attempts == 1
    assert message.last_error == "rabbit unavailable"


def _message():
    return type(
        "OutboxMessageModel",
        (),
        {
            "id": 101,
            "payload": {"payment_id": "payment-1"},
            "created_at": datetime(2026, 7, 1, tzinfo=UTC),
            "published_at": None,
            "attempts": 0,
            "last_error": None,
        },
    )()


class _FakeOutboxSession:
    def __init__(self, messages):
        self.messages = messages
        self.committed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return None

    async def execute(self, _statement):
        return _FakeResult(self.messages)

    async def commit(self):
        self.committed = True


class _FakeResult:
    def __init__(self, messages):
        self.messages = messages

    def scalars(self):
        return self.messages
