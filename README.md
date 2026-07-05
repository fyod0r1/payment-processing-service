# Payment Processing Service

Asynchronous payment processing service built with FastAPI, SQLAlchemy 2.0,
PostgreSQL, RabbitMQ, and FastStream.

## Original Assignment

The assignment was to build an asynchronous payment processing service.

The service had to expose an HTTP API for creating and reading payments. A
created payment should not be processed inside the HTTP request. Instead, the
API should accept the request, persist the payment, return `202 Accepted`, and
let a background consumer process it later.

Required payment fields:

- unique payment ID;
- amount as decimal;
- currency: `RUB`, `USD`, or `EUR`;
- description;
- arbitrary JSON metadata;
- status: `pending`, `succeeded`, or `failed`;
- idempotency key from the request;
- webhook URL for result notification;
- timestamps.

Required API:

- `POST /api/v1/payments`
  - accepts `Idempotency-Key` header;
  - accepts amount, currency, description, metadata, and `webhook_url`;
  - returns `202 Accepted`, `payment_id`, status, and `created_at`.
- `GET /api/v1/payments/{payment_id}`
  - returns the current payment state.

Required asynchronous flow:

1. Publish new payment work to RabbitMQ queue `payments.new`.
2. Consumer receives the message.
3. Consumer emulates payment gateway processing with a 2-5 second delay.
4. Gateway emulation returns success about 90% of the time and failure about
   10% of the time.
5. Consumer updates payment status to `succeeded` or `failed`.
6. Consumer sends a webhook to the stored webhook URL.
7. Technical failures are retried.
8. After 3 failed attempts, the message goes to a Dead Letter Queue.

Required technical topics:

- Outbox pattern;
- idempotency key support;
- Dead Letter Queue after retries;
- API protection with `X-API-Key`;
- FastAPI and Pydantic v2;
- SQLAlchemy 2.0 async ORM;
- PostgreSQL;
- RabbitMQ with FastStream;
- Alembic migrations;
- Docker and Docker Compose with `postgres`, `rabbitmq`, `api`, and `consumer`;
- README documentation.

## Features

- `POST /api/v1/payments` creates a payment and returns `202 Accepted`.
- `GET /api/v1/payments/{payment_id}` returns the current payment state.
- API endpoints are protected with `X-API-Key`.
- `Idempotency-Key` prevents duplicate payment creation.
- Reusing the same idempotency key with a different payload returns `409 Conflict`.
- The API writes the payment and outbox event in one DB transaction.
- The consumer reads `payments.new`, emulates gateway processing, updates payment
  status, sends the webhook, and uses RabbitMQ retry/DLQ on technical failures.

## Run

```bash
docker compose up --build
```

Services:

- `postgres`
- `rabbitmq`
- `api`
- `consumer`

API: `http://localhost:8000`
RabbitMQ Management UI: `http://localhost:15672` (`guest` / `guest`)
PostgreSQL from host: `localhost:5433`

## Service Structure

The project is one bounded context with explicit runtime entrypoints:

- `app.services.api.app` - FastAPI HTTP API.
- `app.services.payment_consumer.app` - RabbitMQ/FastStream payment consumer.

Compatibility wrappers remain for older imports:

- `app.main`
- `app.consumer`

Shared code lives in `app.models`, `app.schemas`, `app.db`, `app.config`,
`app.messaging`, `app.topology`, and domain services under `app.services`.

## Architecture

On payment creation, the API stores a `payments` row and an `outbox` row in the
same transaction. The outbox publisher publishes `payment.created` to RabbitMQ
with routing key `payments.new`.

The consumer handles the full assignment flow:

1. Receive a message from `payments.new`.
2. Load the payment.
3. Skip payments that are already `succeeded` or `failed`.
4. Emulate gateway processing.
5. Set payment status to `succeeded` or `failed`.
6. Set `processed_at`.
7. Send a webhook to `payment.webhook_url`.
8. Commit the DB transaction after webhook success.

If gateway processing or webhook sending raises, the message is republished to
RabbitMQ retry queues. After 3 retry attempts it is published to DLQ
`payments.failed`.

The active payment statuses are exactly:

- `pending`
- `succeeded`
- `failed`

The cleanup migration converts old `processing` rows back to `pending` and
recreates the PostgreSQL `payment_status` enum with only these three values.

## Production Alternative

A DB-backed webhook delivery table and a separate webhook worker are often a
better production design when the system needs webhook audit history,
independent retry, operational visibility, or decoupling client availability
from the payment message lifecycle.

That design is not active here because the assignment explicitly asks for one
consumer to perform the full flow and because RabbitMQ retry/DLQ behavior is
part of the evaluation criteria. In a real project, this tradeoff should be
clarified with product and architecture stakeholders.

## Tests

```bash
python -m pip install -e ".[dev]"
python -m pytest -q
python -m ruff check .
python -m ruff format --check .
python -m mypy app
```

## Example

```bash
curl -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: change-me" \
  -H "Idempotency-Key: order-1001" \
  -d '{
    "amount": "1200.50",
    "currency": "RUB",
    "description": "Order #1001",
    "metadata": {"order_id": "1001"},
    "webhook_url": "https://webhook.site/example"
  }'
```

```bash
curl http://localhost:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: change-me"
```

## Environment

| Name | Default | Purpose |
| --- | --- | --- |
| `API_KEY` | `change-me` | API key for `X-API-Key` |
| `DATABASE_URL` | `postgresql+asyncpg://...` | PostgreSQL DSN |
| `RABBITMQ_URL` | `amqp://guest:guest@rabbitmq:5672/` | RabbitMQ DSN |
| `OUTBOX_POLL_INTERVAL_SECONDS` | `1` | Outbox polling interval |
| `WEBHOOK_TIMEOUT_SECONDS` | `5` | Webhook HTTP timeout |
