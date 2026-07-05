# Payment Processing Service

Асинхронный сервис процессинга платежей на FastAPI, SQLAlchemy 2.0, PostgreSQL,
RabbitMQ и FastStream.

## Возможности

- `POST /api/v1/payments` создает платеж и возвращает `202 Accepted`.
- `GET /api/v1/payments/{payment_id}` возвращает состояние платежа.
- Защита всех endpoint через статический ключ `X-API-Key`.
- Идемпотентность создания платежей через обязательный `Idempotency-Key`.
- Outbox pattern: платеж и событие создаются в одной транзакции, отдельный publisher
  доставляет событие в RabbitMQ.
- Consumer обрабатывает очередь `payments.new`, эмулирует платежный шлюз, обновляет БД
  и создает запись доставки webhook.
- Отдельный webhook worker доставляет webhook, хранит попытки и финальный статус доставки.
- Retry с экспоненциальной задержкой и DLQ `payments.failed` после 3 неуспешных попыток.

## Запуск

```bash
docker compose up --build
```

API будет доступен на `http://localhost:8000`.
RabbitMQ Management UI: `http://localhost:15672` (`guest` / `guest`).
PostgreSQL доступен с хоста на `localhost:5433`, внутри compose-сети сервисы
используют `postgres:5432`.

## Структура сервисов

Проект хранит несколько runtime-процессов в одной кодовой базе, потому что это один
bounded context `payment-processing-service` с общей схемой БД, миграциями и моделями.
Границы процессов вынесены в явные entrypoint-пакеты:

- `app.services.api.app` - FastAPI HTTP API.
- `app.services.payment_consumer.app` - RabbitMQ/FastStream consumer платежей.
- `app.services.webhook_worker.app` - worker доставки webhook.

Общий код находится в `app.models`, `app.schemas`, `app.db`, `app.config`,
`app.messaging`, `app.topology` и domain-service модулях в `app.services`.
Подробное объяснение решения: `docs/architecture.md`.

## Тесты

```bash
python -m pip install -e ".[dev]"
python -m pytest
python -m ruff check .
python -m ruff format --check .
python -m mypy app
```

## Примеры

Создать платеж:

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

Получить платеж:

```bash
curl http://localhost:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: change-me"
```

## Переменные окружения

| Имя | Значение по умолчанию | Назначение |
| --- | --- | --- |
| `API_KEY` | `change-me` | Ключ для заголовка `X-API-Key` |
| `DATABASE_URL` | `postgresql+asyncpg://...` | DSN PostgreSQL |
| `RABBITMQ_URL` | `amqp://guest:guest@rabbitmq:5672/` | DSN RabbitMQ |
| `OUTBOX_POLL_INTERVAL_SECONDS` | `1` | Интервал опроса outbox |
| `WEBHOOK_TIMEOUT_SECONDS` | `5` | Timeout HTTP-запроса webhook |
| `WEBHOOK_WORKER_POLL_INTERVAL_SECONDS` | `1` | Интервал опроса webhook deliveries |
| `WEBHOOK_WORKER_BATCH_SIZE` | `50` | Размер batch для webhook worker |
| `WEBHOOK_MAX_ATTEMPTS` | `5` | Максимум попыток доставки webhook |
| `WEBHOOK_RETRY_BASE_SECONDS` | `2` | Базовая задержка retry webhook |

## Архитектура

При создании платежа API открывает транзакцию, сохраняет строку в `payments` и строку
в `outbox`. Фоновый publisher читает неопубликованные записи `outbox` через
`FOR UPDATE SKIP LOCKED`, публикует событие в exchange `payments` с routing key
`payments.new` и помечает запись как опубликованную.

Consumer получает событие, проверяет платеж в БД и обрабатывает только статус
`pending`. Он атомарно переводит платеж в `processing`, поэтому несколько consumer не
должны обработать один платеж дважды. После эмуляции шлюза consumer записывает финальный
статус, `processed_at` и создает запись в `webhook_deliveries`.

Webhook worker отдельно читает due-записи `webhook_deliveries` через
`FOR UPDATE SKIP LOCKED`, отправляет POST на `webhook_url` и помечает доставку как
`delivered`. Если endpoint клиента недоступен, worker планирует повторную попытку с
экспоненциальной задержкой. После исчерпания попыток доставка получает статус `failed`,
но финальный статус платежа уже не зависит от доступности webhook endpoint.

Технические ошибки обработки сообщения отправляются в retry-очереди
`payments.retry.1`, `payments.retry.2`, `payments.retry.3` с TTL 2, 4 и 8 секунд.
После истечения TTL RabbitMQ возвращает сообщение в `payments.new`. После третьей
повторной попытки сообщение публикуется в DLQ `payments.failed`.

Повторный `POST` с тем же `Idempotency-Key` и тем же payload возвращает существующий
платеж. Если тот же ключ используется с другим payload, API возвращает `409 Conflict`.
