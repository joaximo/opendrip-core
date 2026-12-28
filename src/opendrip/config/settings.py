import warnings

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    redis_url: str = "redis://redis:6379/0"
    redis_password: str = ""  # Used by docker-compose for requirepass; must also be embedded in redis_url
    redis_broker_url: str = ""
    sentry_dsn: str = ""
    log_level: str = "INFO"
    history_file: str = "/data/history.jsonl"
    worker_concurrency: int = 4
    redis_max_connections: int = 0  # 0 = auto-calculate from worker_concurrency
    max_slippage_percent: float = 2.0
    dry_run: bool = False  # Simulate buys with live prices; never send an order
    health_check_port: int = 8080
    health_check_host: str = "0.0.0.0"  # Bind on all interfaces — required for K8s probes and external monitors
    health_check_enabled: bool = True
    user_id: str = "default"  # Fallback for self-hosted; SaaS should override via env
    config_path: str = "config.json"
    config_hot_reload: bool = True  # Set False in Docker (config.json is :ro)
    circuit_breaker_exchange_threshold: int = 5  # Failures before opening exchange-level circuit
    circuit_breaker_user_threshold: int = 7  # Failures before opening user-level circuit
    circuit_breaker_timeout: int = 300  # Seconds before attempting half-open

    @field_validator("redis_broker_url", mode="after")
    @classmethod
    def _default_broker_url(cls, v: str) -> str:
        if not v:
            return v
        return v


# Singleton instance — Settings reads .env on instantiation.
settings = Settings()

# Resolve the broker URL default after singleton creation
if not settings.redis_broker_url:
    object.__setattr__(settings, "redis_broker_url", settings.redis_url)

# Warn if user_id is not configured — slot keys will collide if multiple
# instances share a Redis without distinct user_id values.
# Only warn if user_id is explicitly set to empty string (not the default "default").
if not settings.user_id:
    warnings.warn(
        "USER_ID is not set. All tasks will use an empty user_id namespace. "
        "Set USER_ID in your .env to avoid slot key collisions if multiple "
        "instances share a Redis instance.",
        RuntimeWarning,
        stacklevel=1,
    )
