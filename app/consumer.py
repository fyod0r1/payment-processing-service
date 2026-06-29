import logging
import uuid
from datetime import UTC, datetime
from typing import Any

from faststream import FastStream
from faststream.rabbit import RabbitMessage
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import SessionLocal
from app.gateway import process_payment
from app.messaging import (
    PAYMENTS_DLX,
    PAYMENTS_DLQ,
    PAYMENTS_EXCHANGE,
    PAYMENTS_NEW_QUEUE,
    PAYMENTS_RETRY_EXCHANGE,
    broker,
)
from app.models import Payment, PaymentStatus
from app.webhook import send_webhook_with_retry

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

    async with SessionLocal() as session:
        payment = await session.get(Payment, payment_id)
        if payment is None:
            raise LookupError(f"Payment {payment_id} not found")

        if payment.status == PaymentStatus.pending:
            payment.status = await process_payment()
            payment.processed_at = datetime.now(UTC)
            await session.commit()
            await session.refresh(payment)

        await send_webhook_with_retry(payment)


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
