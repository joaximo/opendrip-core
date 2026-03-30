from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    redis_url: str = "redis://redis:6379/0"
    redis_broker_url: str = ""

    @model_validator(mode="after")
    def _default_broker_url(self):
        if not self.redis_broker_url:
            self.redis_broker_url = self.redis_url
        return self
    sentry_dsn: str = ""
    log_level: str = "INFO"
    history_file: str = "/data/history.jsonl"
    worker_concurrency: int = 4
    max_slippage_percent: float = 2.0
    health_check_port: int = 8080
    health_check_enabled: bool = True
    user_id: str = "default"
    config_path: str = "config.yaml"
