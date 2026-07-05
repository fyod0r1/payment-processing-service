import asyncio
import logging
from datetime import UTC, datetime

from sqlalchemy import select

from app.config import settings
from app.db import SessionLocal
from app.models import WebhookDelivery, WebhookDeliveryStatus
from app.webhook import mark_delivery_delivered, mark_delivery_retry_or_failed, send_webhook_payload

logger = logging.getLogger(__name__)


async def process_due_webhook_deliveries(limit: int | None = None) -> int:
    batch_size = limit or settings.webhook_worker_batch_size

    async with SessionLocal() as session:
        result = await session.execute(
            select(WebhookDelivery)
            .where(
                WebhookDelivery.status == WebhookDeliveryStatus.pending,
                WebhookDelivery.next_attempt_at <= datetime.now(UTC),
            )
            .order_by(WebhookDelivery.next_attempt_at, WebhookDelivery.created_at)
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        )
        deliveries = list(result.scalars())

        for delivery in deliveries:
            try:
                await send_webhook_payload(delivery.webhook_url, delivery.payload)
                mark_delivery_delivered(delivery)
            except Exception as exc:
                logger.exception("Failed to deliver webhook %s", delivery.id)
                mark_delivery_retry_or_failed(delivery, exc)

        await session.commit()
        return len(deliveries)


async def run_webhook_worker(stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        await process_due_webhook_deliveries()
        try:
            await asyncio.wait_for(
                stop_event.wait(), timeout=settings.webhook_worker_poll_interval_seconds
            )
        except TimeoutError:
            pass
