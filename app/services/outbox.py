import asyncio
import logging
from datetime import UTC, datetime
from typing import Any, cast

from sqlalchemy import select

from app.config import settings
from app.db import SessionLocal
from app.messaging import PAYMENTS_EXCHANGE, broker
from app.models import OutboxMessage

logger = logging.getLogger(__name__)


async def publish_outbox_batch(limit: int = 100) -> int:
    async with SessionLocal() as session:
        result = await session.execute(
            select(OutboxMessage)
            .where(OutboxMessage.published_at.is_(None))
            .order_by(OutboxMessage.created_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        messages = list(result.scalars())

        for message in messages:
            try:
                await broker.publish(
                    message.payload,
                    exchange=PAYMENTS_EXCHANGE,
                    routing_key="payments.new",
                    persist=True,
                    headers={"outbox_id": str(message.id), "retry_attempt": 0},
                )
                message.published_at = datetime.now(UTC)
                message.attempts += 1
                message.last_error = None
            except Exception as exc:
                message.attempts += 1
                message.last_error = str(exc)
                logger.exception("Failed to publish outbox message %s", message.id)

        await session.commit()
        return len(messages)


async def run_outbox_publisher(stop_event: asyncio.Event) -> None:
    await broker.connect()
    try:
        while not stop_event.is_set():
            await publish_outbox_batch()
            try:
                await asyncio.wait_for(
                    stop_event.wait(), timeout=settings.outbox_poll_interval_seconds
                )
            except TimeoutError:
                pass
    finally:
        await cast(Any, broker).close()
