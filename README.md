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

Database access is isolated behind an explicit persistence layer:

- `app.repositories` - query and persistence operations for payments and outbox
  messages.
- `app.unit_of_work.UnitOfWork` - transaction boundary used by application
  services.
- `app.unit_of_work.SqlAlchemyUnitOfWork` - SQLAlchemy-backed implementation
  used by FastAPI handlers, the outbox publisher, and the RabbitMQ consumer.

Repository boundaries:

- repositories encapsulate SQLAlchemy query details and add ORM objects to the
  current session;
- repositories do not commit, rollback, close sessions, publish RabbitMQ
  messages, call webhooks, or decide business flow;
- repository methods are named for use cases the application needs, such as
  `get_by_idempotency_key`, `get_pending_for_update`, and
  `list_unpublished_for_publish`, instead of exposing raw `select()` builders.

Unit-of-work boundaries:

- the unit of work owns the session lifecycle and transaction controls;
- all repositories exposed by one unit of work share the same session, so a
  payment row and its outbox row can be persisted atomically;
- application services decide when to `flush`, `commit`, `rollback`, and
  `refresh`, while the SQLAlchemy implementation performs those operations.

Application services depend on the unit-of-work interface instead of directly
depending on `AsyncSession`, `select()`, or `SessionLocal`. This keeps SQLAlchemy
specifics at the infrastructure boundary and lets unit tests exercise business
scenarios through fake repositories/unit-of-work objects.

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

Fast local checks:

```bash
python -m pip install -e ".[dev]"
python -m pytest -q
python -m ruff check .
python -m ruff format --check .
python -m mypy app
```

The default pytest run is safe for local development and CI without external
services. Integration and e2e tests are opt-in so they do not accidentally touch
shared infrastructure.

Integration tests for PostgreSQL and RabbitMQ:

```bash
docker compose up -d postgres rabbitmq

$env:RUN_INTEGRATION_TESTS = "1"
$env:TEST_DATABASE_URL = "postgresql+asyncpg://payments:payments@localhost:5433/payments"
$env:TEST_RABBITMQ_URL = "amqp://guest:guest@localhost:5672/"
python -m pytest -q -m integration
```

What they cover:

- creating a payment in real PostgreSQL;
- writing the matching outbox event;
- returning the existing payment for the same idempotency key and payload;
- returning `409` behavior for the same idempotency key and different payload;
- declaring and passively inspecting the RabbitMQ topology.

End-to-end compose test:

```bash
docker compose up -d --build

$env:RUN_E2E_TESTS = "1"
$env:E2E_API_URL = "http://localhost:8000"
$env:E2E_API_KEY = "change-me"
$env:E2E_WEBHOOK_HOST_FOR_CONTAINERS = "host.docker.internal"
python -m pytest -q -m e2e
```

What it covers:

- create payment through the public HTTP API;
- receive webhook in a local test HTTP server;
- verify webhook payload matches the final `GET /payments/{payment_id}` state.

The integration/e2e tests are designed to be safe for pre-deploy checks when
they point at disposable test infrastructure. They create unique payments and
clean up their own PostgreSQL rows where practical. They should not be pointed
at a production database.

Unit tests also cover corner cases around:

- idempotency hash compatibility and conflict handling;
- `IntegrityError` race handling;
- outbox publish success and broker failure;
- retry header defaults and DLQ payloads;
- skipping already-final payments;
- missing payment messages;
- webhook failure propagation.

## Load Testing

A lightweight load script is available at `scripts/load_test.py`. It starts a
local webhook sink by default, sends concurrent `POST /api/v1/payments`
requests, records acceptance latency, and can poll created payments until they
reach a final status.

Example:

```bash
docker compose up -d --build

python scripts/load_test.py `
  --api-url http://localhost:8000 `
  --api-key change-me `
  --requests 20 `
  --concurrency 5 `
  --poll-final `
  --poll-timeout-seconds 120
```

Latest local run on this development machine:

```text
requests=20
concurrency=5
status_counts={"202": 20}
latency_ms_min=15.81
latency_ms_avg=67.06
latency_ms_p50=41.47
latency_ms_p95=177.02
latency_ms_max=192.01
final_status_counts={"failed": 1, "missing": 0, "pending": 0, "succeeded": 19}
webhooks_received=20
```

Interpretation: the API accepted all requests quickly because it only commits
the payment and outbox rows on the request path. Gateway emulation and webhook
delivery happened asynchronously in the consumer.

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
