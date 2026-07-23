import uuid
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import OutboxMessage, Payment, PaymentStatus


class PaymentRepositoryProtocol(Protocol):
    """Persistence operations for payments, without transaction ownership."""

    def add(self, payment: Payment) -> None: ...

    async def get(self, payment_id: uuid.UUID) -> Payment | None: ...

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None: ...

    async def get_pending_for_update(self, payment_id: uuid.UUID) -> Payment | None: ...


class OutboxRepositoryProtocol(Protocol):
    """Persistence operations for outbox messages, without publish ownership."""

    def add_payment_created(self, payment_id: uuid.UUID) -> None: ...

    async def list_unpublished_for_publish(self, limit: int) -> list[OutboxMessage]: ...


class PaymentRepository:
    """SQLAlchemy implementation of payment queries and persistence operations."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, payment: Payment) -> None:
        self._session.add(payment)

    async def get(self, payment_id: uuid.UUID) -> Payment | None:
        return await self._session.get(Payment, payment_id)

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None:
        result = await self._session.execute(
            select(Payment).where(Payment.idempotency_key == idempotency_key)
        )
        return result.scalar_one_or_none()

    async def get_pending_for_update(self, payment_id: uuid.UUID) -> Payment | None:
        result = await self._session.execute(
            select(Payment).where(Payment.id == payment_id).with_for_update()
        )
        payment = result.scalar_one_or_none()
        if payment is None:
            raise LookupError(f"Payment {payment_id} not found")
        if payment.status != PaymentStatus.pending:
            return None
        return payment


class OutboxRepository:
    """SQLAlchemy implementation of outbox queries and persistence operations."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add_payment_created(self, payment_id: uuid.UUID) -> None:
        self._session.add(
            OutboxMessage(
                event_type="payment.created",
                payload={"payment_id": str(payment_id)},
            )
        )

    async def list_unpublished_for_publish(self, limit: int) -> list[OutboxMessage]:
        result = await self._session.execute(
            select(OutboxMessage)
            .where(OutboxMessage.published_at.is_(None))
            .order_by(OutboxMessage.created_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return list(result.scalars())
