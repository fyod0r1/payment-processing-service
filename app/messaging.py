from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from app.config import settings

PAYMENTS_EXCHANGE = RabbitExchange("payments", type=ExchangeType.DIRECT, durable=True)
PAYMENTS_DLX = RabbitExchange("payments.dlx", type=ExchangeType.DIRECT, durable=True)
PAYMENTS_RETRY_EXCHANGE = RabbitExchange("payments.retry", type=ExchangeType.DIRECT, durable=True)

PAYMENTS_NEW_QUEUE = RabbitQueue(
    "payments.new",
    durable=True,
    routing_key="payments.new",
    arguments={
        "x-dead-letter-exchange": "payments.dlx",
        "x-dead-letter-routing-key": "payments.failed",
    },
)
PAYMENTS_DLQ = RabbitQueue("payments.failed", durable=True, routing_key="payments.failed")

RETRY_QUEUES = [
    RabbitQueue(
        "payments.retry.1",
        durable=True,
        routing_key="payments.retry.1",
        arguments={
            "x-message-ttl": 2_000,
            "x-dead-letter-exchange": "payments",
            "x-dead-letter-routing-key": "payments.new",
        },
    ),
    RabbitQueue(
        "payments.retry.2",
        durable=True,
        routing_key="payments.retry.2",
        arguments={
            "x-message-ttl": 4_000,
            "x-dead-letter-exchange": "payments",
            "x-dead-letter-routing-key": "payments.new",
        },
    ),
    RabbitQueue(
        "payments.retry.3",
        durable=True,
        routing_key="payments.retry.3",
        arguments={
            "x-message-ttl": 8_000,
            "x-dead-letter-exchange": "payments",
            "x-dead-letter-routing-key": "payments.new",
        },
    ),
]

broker = RabbitBroker(settings.rabbitmq_url)
