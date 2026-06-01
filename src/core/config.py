"""Settings tipado."""
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    redis_url: str = "redis://localhost:6379"
    db_path: str = "rpa.db"
    stream_name: str = "jobs:rpa"
    consumer_group: str = "workers"
    dlq_name: str = "jobs:dlq"
    max_workers: int = 4
    max_retries: int = 3
    visibility_ms: int = 5 * 60 * 1000  # 5 min


settings = Settings()
