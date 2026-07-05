import hashlib
import json
import uuid

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import OutboxMessage, Payment, PaymentStatus
from app.schemas import PaymentCreate


class IdempotencyConflictError(Exception):
    pass


async def create_payment(
    session: AsyncSession,
    data: PaymentCreate,
    idempotency_key: str,
) -> Payment:
    request_hash = build_payment_request_hash(data)
    existing = await get_payment_by_idempotency_key(session, idempotency_key)
    if existing is not None:
        if existing.request_hash is not None and existing.request_hash != request_hash:
            raise IdempotencyConflictError
        return existing

    try:
        payment = Payment(
            amount=data.amount,
            currency=data.currency,
            description=data.description,
            metadata_=data.metadata,
            status=PaymentStatus.pending,
            idempotency_key=idempotency_key,
            request_hash=request_hash,
            webhook_url=str(data.webhook_url),
        )
        session.add(payment)
        await session.flush()

        session.add(
            OutboxMessage(
                event_type="payment.created",
                payload={"payment_id": str(payment.id)},
            )
        )
        await session.commit()
        await session.refresh(payment)
        return payment
    except IntegrityError as exc:
        await session.rollback()
        existing = await get_payment_by_idempotency_key(session, idempotency_key)
        if existing is None:
            raise
        if existing.request_hash is not None and existing.request_hash != request_hash:
            raise IdempotencyConflictError from exc
        return existing


async def get_payment(session: AsyncSession, payment_id: uuid.UUID) -> Payment | None:
    return await session.get(Payment, payment_id)


async def get_payment_by_idempotency_key(
    session: AsyncSession,
    idempotency_key: str,
) -> Payment | None:
    result = await session.execute(
        select(Payment).where(Payment.idempotency_key == idempotency_key)
    )
    return result.scalar_one_or_none()


def build_payment_request_hash(data: PaymentCreate) -> str:
    payload = data.model_dump(mode="json")
    canonical_payload = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical_payload.encode("utf-8")).hexdigest()
