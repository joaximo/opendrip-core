from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    redis_url: str = "redis://redis:6379/0"
    sentry_dsn: str = ""
    log_level: str = "INFO"
    history_file: str = "/data/history.jsonl"
