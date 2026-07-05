import os

import aio_pika
import pytest

from app import topology

pytestmark = pytest.mark.integration


def _integration_rabbitmq_url() -> str:
    if os.getenv("RUN_INTEGRATION_TESTS") != "1":
        pytest.skip("set RUN_INTEGRATION_TESTS=1 and TEST_RABBITMQ_URL to run")
    rabbitmq_url = os.getenv("TEST_RABBITMQ_URL")
    if not rabbitmq_url:
        pytest.skip("TEST_RABBITMQ_URL is required for RabbitMQ integration tests")
    return rabbitmq_url


@pytest.mark.asyncio
async def test_rabbitmq_topology_can_be_declared_and_inspected(monkeypatch):
    rabbitmq_url = _integration_rabbitmq_url()
    monkeypatch.setattr(topology.settings, "rabbitmq_url", rabbitmq_url)

    await topology.declare_rabbit_topology()

    connection = await aio_pika.connect_robust(rabbitmq_url)
    async with connection:
        channel = await connection.channel()
        for exchange_name in ("payments", "payments.retry", "payments.dlx"):
            await channel.declare_exchange(
                exchange_name,
                aio_pika.ExchangeType.DIRECT,
                durable=True,
                passive=True,
            )
        for queue_name in (
            "payments.new",
            "payments.retry.1",
            "payments.retry.2",
            "payments.retry.3",
            "payments.failed",
        ):
            await channel.declare_queue(queue_name, durable=True, passive=True)
