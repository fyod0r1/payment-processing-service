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
  и отправляет webhook.
- Retry с экспоненциальной задержкой и DLQ `payments.failed` после 3 неуспешных попыток.

## Запуск

```bash
docker compose up --build
```

API будет доступен на `http://localhost:8000`.
RabbitMQ Management UI: `http://localhost:15672` (`guest` / `guest`).
PostgreSQL доступен с хоста на `localhost:5433`, внутри compose-сети сервисы
используют `postgres:5432`.

## Тесты

```bash
python -m pip install -e ".[dev]"
python -m pytest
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

## Архитектура

При создании платежа API открывает транзакцию, сохраняет строку в `payments` и строку
в `outbox`. Фоновый publisher читает неопубликованные записи `outbox` через
`FOR UPDATE SKIP LOCKED`, публикует событие в exchange `payments` с routing key
`payments.new` и помечает запись как опубликованную.

Consumer получает событие, проверяет платеж в БД и обрабатывает только статус
`pending`. Это делает обработчик идемпотентным к повторной доставке. После эмуляции
шлюза он записывает финальный статус и `processed_at`, затем отправляет webhook.

Технические ошибки обработки сообщения отправляются в retry-очереди
`payments.retry.1`, `payments.retry.2`, `payments.retry.3` с TTL 2, 4 и 8 секунд.
После истечения TTL RabbitMQ возвращает сообщение в `payments.new`. После третьей
повторной попытки сообщение публикуется в DLQ `payments.failed`.
