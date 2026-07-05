import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from app.config import settings
from app.models import Payment, WebhookDelivery, WebhookDeliveryStatus


def build_webhook_payload(payment: Payment) -> dict[str, Any]:
    return {
        "payment_id": str(payment.id),
        "status": payment.status.value,
        "amount": str(payment.amount),
        "currency": payment.currency.value,
        "description": payment.description,
        "metadata": payment.metadata_,
        "created_at": payment.created_at.isoformat(),
        "processed_at": payment.processed_at.isoformat() if payment.processed_at else None,
    }


async def send_webhook_with_retry(payment: Payment, attempts: int = 3) -> None:
    payload = build_webhook_payload(payment)
    last_error: Exception | None = None

    async with httpx.AsyncClient(timeout=settings.webhook_timeout_seconds) as client:
        for attempt in range(1, attempts + 1):
            try:
                response = await client.post(payment.webhook_url, json=payload)
                response.raise_for_status()
                return
            except Exception as exc:
                last_error = exc
                if attempt < attempts:
                    await asyncio.sleep(2 ** (attempt - 1))

    if last_error is not None:
        raise last_error


async def send_webhook_payload(webhook_url: str, payload: dict[str, Any]) -> None:
    async with httpx.AsyncClient(timeout=settings.webhook_timeout_seconds) as client:
        response = await client.post(webhook_url, json=payload)
        response.raise_for_status()


def mark_delivery_retry_or_failed(delivery: WebhookDelivery, exc: Exception) -> None:
    delivery.attempts += 1
    delivery.last_error = str(exc)
    delivery.updated_at = datetime.now(UTC)

    if delivery.attempts >= settings.webhook_max_attempts:
        delivery.status = WebhookDeliveryStatus.failed
        return

    delay_seconds = settings.webhook_retry_base_seconds * (2 ** (delivery.attempts - 1))
    delivery.status = WebhookDeliveryStatus.pending
    delivery.next_attempt_at = datetime.now(UTC) + timedelta(seconds=delay_seconds)


def mark_delivery_delivered(delivery: WebhookDelivery) -> None:
    now = datetime.now(UTC)
    delivery.attempts += 1
    delivery.status = WebhookDeliveryStatus.delivered
    delivery.last_error = None
    delivery.updated_at = now
    delivery.delivered_at = now
