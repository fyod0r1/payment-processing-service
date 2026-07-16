import os
import uuid
from decimal import Decimal

import pytest
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.models import OutboxMessage, Payment, PaymentCurrency, PaymentStatus
from app.schemas import PaymentCreate
from app.services.payments import IdempotencyConflictError, create_payment
from app.unit_of_work import SqlAlchemyUnitOfWork

pytestmark = pytest.mark.integration


def _integration_database_url() -> str:
    if os.getenv("RUN_INTEGRATION_TESTS") != "1":
        pytest.skip("set RUN_INTEGRATION_TESTS=1 and TEST_DATABASE_URL to run")
    database_url = os.getenv("TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("TEST_DATABASE_URL is required for non-destructive integration tests")
    return database_url


@pytest.mark.asyncio
async def test_create_payment_persists_payment_and_outbox_event_in_postgres():
    engine = create_async_engine(_integration_database_url())
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    idempotency_key = f"integration-{uuid.uuid4()}"
    payload = _payment_create()
    payment_id = None

    try:
        payment = await create_payment(
            SqlAlchemyUnitOfWork(session_factory),
            payload,
            idempotency_key,
        )
        payment_id = payment.id

        async with session_factory() as session:
            stored_payment = await session.get(Payment, payment_id)
            assert stored_payment is not None
            assert stored_payment.status == PaymentStatus.pending
            assert stored_payment.idempotency_key == idempotency_key
            assert stored_payment.request_hash is not None

            result = await session.execute(
                select(OutboxMessage).where(
                    OutboxMessage.payload["payment_id"].astext == str(payment_id)
                )
            )
            outbox_message = result.scalar_one()
            assert outbox_message.event_type == "payment.created"
            assert outbox_message.published_at is None

        same_payment = await create_payment(
            SqlAlchemyUnitOfWork(session_factory),
            payload,
            idempotency_key,
        )
        assert same_payment.id == payment_id

        with pytest.raises(IdempotencyConflictError):
            await create_payment(
                SqlAlchemyUnitOfWork(session_factory),
                _payment_create(description="Different payload"),
                idempotency_key,
            )
    finally:
        if payment_id is not None:
            async with session_factory() as session:
                await session.execute(
                    delete(OutboxMessage).where(
                        OutboxMessage.payload["payment_id"].astext == str(payment_id)
                    )
                )
                await session.execute(delete(Payment).where(Payment.id == payment_id))
                await session.commit()
        await engine.dispose()


def _payment_create(**overrides):
    data = {
        "amount": Decimal("1200.50"),
        "currency": PaymentCurrency.RUB,
        "description": "Integration order",
        "metadata": {"source": "integration"},
        "webhook_url": "https://example.com/webhook",
    }
    data.update(overrides)
    return PaymentCreate(**data)
