import asyncio

import aio_pika
from aiormq.exceptions import AMQPConnectionError

from app.config import settings


async def declare_rabbit_topology() -> None:
    connection = await _connect_with_retry()
    async with connection:
        channel = await connection.channel()

        payments_exchange = await channel.declare_exchange(
            "payments", aio_pika.ExchangeType.DIRECT, durable=True
        )
        retry_exchange = await channel.declare_exchange(
            "payments.retry", aio_pika.ExchangeType.DIRECT, durable=True
        )
        dlx = await channel.declare_exchange(
            "payments.dlx", aio_pika.ExchangeType.DIRECT, durable=True
        )

        payments_new = await channel.declare_queue(
            "payments.new",
            durable=True,
            arguments={
                "x-dead-letter-exchange": "payments.dlx",
                "x-dead-letter-routing-key": "payments.failed",
            },
        )
        await payments_new.bind(payments_exchange, routing_key="payments.new")

        payments_failed = await channel.declare_queue("payments.failed", durable=True)
        await payments_failed.bind(dlx, routing_key="payments.failed")

        for attempt, ttl_ms in ((1, 2_000), (2, 4_000), (3, 8_000)):
            retry_queue = await channel.declare_queue(
                f"payments.retry.{attempt}",
                durable=True,
                arguments={
                    "x-message-ttl": ttl_ms,
                    "x-dead-letter-exchange": "payments",
                    "x-dead-letter-routing-key": "payments.new",
                },
            )
            await retry_queue.bind(retry_exchange, routing_key=f"payments.retry.{attempt}")


async def _connect_with_retry(attempts: int = 30, delay_seconds: float = 2.0):
    last_error: Exception | None = None
    for _ in range(attempts):
        try:
            return await aio_pika.connect_robust(settings.rabbitmq_url)
        except (AMQPConnectionError, ConnectionError, OSError) as exc:
            last_error = exc
            await asyncio.sleep(delay_seconds)
    if last_error is not None:
        raise last_error
    raise RuntimeError("RabbitMQ connection was not attempted")


if __name__ == "__main__":
    asyncio.run(declare_rabbit_topology())
