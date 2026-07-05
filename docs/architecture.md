# Architecture Notes

## Почему несколько процессов живут в одной кодовой базе

Проект оформлен как одна кодовая база с несколькими runtime-процессами:

- `api` - HTTP API для приема и чтения платежей.
- `payment_consumer` - обработчик payment-событий из RabbitMQ.
- `webhook_worker` - отдельный worker для доставки webhook.

Это осознанное решение, потому что все процессы относятся к одному bounded context:
`payment-processing-service`. Они работают с одной схемой данных, одними миграциями,
одними моделями платежа и одним жизненным циклом релиза.

Разносить эти процессы по разным репозиториям сейчас было бы преждевременно: пришлось бы
синхронизировать общие модели, схемы сообщений, миграции и версии shared-библиотеки. Для
тестового задания и небольшого production-сервиса монорепозиторий с несколькими
entrypoint-процессами проще, прозрачнее и дешевле в сопровождении.

## Как разделены границы в коде

В `app/services/` лежат явные entrypoint-пакеты процессов:

- `app.services.api.app` - FastAPI application.
- `app.services.payment_consumer.app` - FastStream consumer application.
- `app.services.webhook_worker.app` - webhook delivery worker.

Общий код остается на уровне `app/` и в domain/service модулях:

- `app.models` - SQLAlchemy-модели и enum.
- `app.schemas` - Pydantic-схемы API.
- `app.db` - engine и session factory.
- `app.config` - настройки окружения.
- `app.messaging` и `app.topology` - RabbitMQ exchanges, queues и topology setup.
- `app.services.payments` - use case создания и чтения платежей.
- `app.services.outbox` - публикация outbox-событий.
- `app.services.webhook_deliveries` - обработка webhook delivery-записей.

Старые модули `app.main`, `app.consumer` и `app.webhook_worker` оставлены как тонкие
compatibility wrappers, чтобы существующие импорты и привычные команды не ломались.
Новые команды запуска в `docker-compose.yml` используют явные service entrypoints.

## Когда стоило бы разделять на разные репозитории

Разделение на отдельные репозитории или независимые deployable packages стало бы
оправданным, если появятся:

- разные команды-владельцы для API, consumer и webhook delivery;
- независимые release cycles;
- разные базы данных или разные bounded contexts;
- разные требования к масштабированию и зависимостям;
- необходимость публиковать общий контракт как отдельный versioned package.

До появления этих факторов текущая структура дает более понятный компромисс: один
репозиторий, одна схема данных, один набор тестов, но явные runtime-границы в коде.
