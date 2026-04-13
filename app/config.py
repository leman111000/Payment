from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    database_url: str = "postgresql+asyncpg://postgres:postgres@postgres:5432/payments"
    rabbitmq_url: str = "amqp://guest:guest@rabbitmq:5672/"
    api_key: str = "test-api-key"
    payments_exchange: str = "payments"
    payments_queue: str = "payments.new"
    payments_dlx: str = "payments.dlx"
    payments_dlq: str = "payments.dead"
    outbox_poll_interval: float = 1.0

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8"}


settings = Settings()
