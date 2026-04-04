from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    redis_url: str = "redis://redis:6379/0"
    redis_broker_url: str = ""
    sentry_dsn: str = ""
    log_level: str = "INFO"
    history_file: str = "/data/history.jsonl"
    worker_concurrency: int = 4
    redis_max_connections: int = 0  # 0 = auto-calculate from worker_concurrency
    max_slippage_percent: float = 2.0
    health_check_port: int = 8080
    health_check_host: str = "127.0.0.1"
    health_check_enabled: bool = True
    user_id: str = "default"
    config_path: str = "config.json"
    config_hot_reload: bool = True  # Set False in Docker (config.json is :ro)

    @field_validator("redis_broker_url", mode="after")
    @classmethod
    def _default_broker_url(cls, v: str) -> str:
        if not v:
            # Will be resolved against redis_url after model construction
            return v
        return v


# Singleton instance — Settings reads .env on instantiation.
# Using a single instance avoids re-parsing the file on every call.
settings = Settings()

# Resolve the broker URL default after singleton creation
if not settings.redis_broker_url:
    object.__setattr__(settings, "redis_broker_url", settings.redis_url)
