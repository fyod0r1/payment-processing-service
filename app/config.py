from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "payment-processing-service"
    api_key: str = Field(default="change-me")
    database_url: str = "postgresql+asyncpg://payments:payments@localhost:5432/payments"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    outbox_poll_interval_seconds: float = 1.0
    webhook_timeout_seconds: float = 5.0
    webhook_worker_poll_interval_seconds: float = 1.0
    webhook_worker_batch_size: int = 50
    webhook_max_attempts: int = 5
    webhook_retry_base_seconds: float = 2.0

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
