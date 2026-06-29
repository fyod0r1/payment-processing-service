import asyncio
from datetime import datetime
from decimal import Decimal
from typing import Any

import httpx

from app.config import settings
from app.models import Payment, PaymentStatus


def _json_safe(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, PaymentStatus):
        return value.value
    return value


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

