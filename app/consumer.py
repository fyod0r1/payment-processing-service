import logging
import uuid
from datetime import UTC, datetime
from typing import Any

from faststream import FastStream
from faststream.rabbit import RabbitMessage
from sqlalchemy import update

from app.db import SessionLocal
from app.gateway import process_payment
from app.messaging import (
    PAYMENTS_DLQ,
    PAYMENTS_DLX,
    PAYMENTS_EXCHANGE,
    PAYMENTS_NEW_QUEUE,
    PAYMENTS_RETRY_EXCHANGE,
    broker,
)
from app.models import Payment, PaymentStatus, WebhookDelivery
from app.webhook import build_webhook_payload

logger = logging.getLogger(__name__)
app = FastStream(broker)


@broker.subscriber(PAYMENTS_NEW_QUEUE, PAYMENTS_EXCHANGE)
async def handle_new_payment(event: dict[str, Any], message: RabbitMessage) -> None:
    try:
        await _process_message(event)
    except Exception as exc:
        logger.exception("Payment message processing failed")
        await _retry_or_dead_letter(event, message, exc)


@broker.subscriber(PAYMENTS_DLQ, PAYMENTS_DLX)
async def handle_dead_letter(event: dict[str, Any]) -> None:
    logger.error("Payment message moved to DLQ: %s", event)


async def _process_message(event: dict[str, Any]) -> None:
    payment_id = uuid.UUID(event["payment_id"])

    claimed = await _claim_payment(payment_id)
    if claimed is None:
        return

    try:
        status = await process_payment()
    except Exception:
        await _release_payment(payment_id)
        raise

    await _finalize_payment(payment_id, status)


async def _claim_payment(payment_id: uuid.UUID) -> Payment | None:
    async with SessionLocal() as session:
        result = await session.execute(
            update(Payment)
            .where(Payment.id == payment_id, Payment.status == PaymentStatus.pending)
            .values(status=PaymentStatus.processing)
            .returning(Payment)
        )
        payment = result.scalar_one_or_none()
        await session.commit()

    if payment is not None:
        return payment

    async with SessionLocal() as session:
        existing = await session.get(Payment, payment_id)
        if existing is None:
            raise LookupError(f"Payment {payment_id} not found")
        if existing.status == PaymentStatus.processing:
            await _release_payment(payment_id)
            raise RuntimeError(f"Payment {payment_id} processing was interrupted")
        return None


async def _release_payment(payment_id: uuid.UUID) -> None:
    async with SessionLocal() as session:
        await session.execute(
            update(Payment)
            .where(Payment.id == payment_id, Payment.status == PaymentStatus.processing)
            .values(status=PaymentStatus.pending)
        )
        await session.commit()


async def _finalize_payment(payment_id: uuid.UUID, status: PaymentStatus) -> None:
    async with SessionLocal() as session:
        payment = await session.get(Payment, payment_id)
        if payment is None:
            raise LookupError(f"Payment {payment_id} not found")

        if payment.status != PaymentStatus.processing:
            return

        payment.status = status
        payment.processed_at = datetime.now(UTC)
        await session.flush()

        session.add(
            WebhookDelivery(
                payment_id=payment.id,
                webhook_url=payment.webhook_url,
                payload=build_webhook_payload(payment),
            )
        )
        await session.commit()


async def _retry_or_dead_letter(
    event: dict[str, Any],
    message: RabbitMessage,
    exc: Exception,
) -> None:
    headers = message.headers or {}
    attempt = int(headers.get("retry_attempt", 0)) + 1

    if attempt <= 3:
        await broker.publish(
            event,
            exchange=PAYMENTS_RETRY_EXCHANGE,
            routing_key=f"payments.retry.{attempt}",
            persist=True,
            headers={"retry_attempt": attempt},
        )
        return

    event_with_error = {
        **event,
        "error": str(exc),
        "failed_at": datetime.now(UTC).isoformat(),
    }
    await broker.publish(
        event_with_error,
        exchange=PAYMENTS_DLX,
        routing_key="payments.failed",
        persist=True,
        headers={"retry_attempt": attempt},
    )
