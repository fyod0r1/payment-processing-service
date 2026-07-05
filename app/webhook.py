from typing import Any

import httpx

from app.config import settings
from app.models import Payment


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


async def send_webhook(payment: Payment) -> None:
    await send_webhook_payload(payment.webhook_url, build_webhook_payload(payment))


async def send_webhook_payload(webhook_url: str, payload: dict[str, Any]) -> None:
    async with httpx.AsyncClient(timeout=settings.webhook_timeout_seconds) as client:
        response = await client.post(webhook_url, json=payload)
        response.raise_for_status()
