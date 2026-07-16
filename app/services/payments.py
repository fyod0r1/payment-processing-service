import hashlib
import json
import uuid

from sqlalchemy.exc import IntegrityError

from app.models import Payment, PaymentStatus
from app.schemas import PaymentCreate
from app.unit_of_work import UnitOfWork


class IdempotencyConflictError(Exception):
    pass


async def create_payment(
    uow: UnitOfWork,
    data: PaymentCreate,
    idempotency_key: str,
) -> Payment:
    request_hash = build_payment_request_hash(data)
    async with uow:
        existing = await uow.payments.get_by_idempotency_key(idempotency_key)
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
            uow.payments.add(payment)
            await uow.flush()

            uow.outbox.add_payment_created(payment.id)
            await uow.commit()
            await uow.refresh(payment)
            return payment
        except IntegrityError as exc:
            await uow.rollback()
            existing = await uow.payments.get_by_idempotency_key(idempotency_key)
            if existing is None:
                raise
            if existing.request_hash is not None and existing.request_hash != request_hash:
                raise IdempotencyConflictError from exc
            return existing


async def get_payment(uow: UnitOfWork, payment_id: uuid.UUID) -> Payment | None:
    async with uow:
        return await uow.payments.get(payment_id)


def build_payment_request_hash(data: PaymentCreate) -> str:
    payload = data.model_dump(mode="json")
    canonical_payload = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical_payload.encode("utf-8")).hexdigest()
