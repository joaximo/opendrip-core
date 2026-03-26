from datetime import date

from pydantic import BaseModel, field_validator


class ExchangeConfig(BaseModel):
    exchange: str                       # ccxt exchange ID (e.g., "binance")
    api_key: str
    api_secret: str
    sandbox: bool = False


class ScheduleConfig(BaseModel):
    exchange: str                       # References key in exchanges dict
    pair: str                           # e.g., "BTC/USDT"
    amount: float                       # Amount in quote currency
    frequency: str                      # daily | weekly | biweekly | monthly
    day_of_week: int = 0
    day_of_month: int = 1
    time: str = "09:00"
    start_date: date | None = None      # Only buy on/after this date (YYYY-MM-DD)

    @field_validator("frequency")
    @classmethod
    def validate_frequency(cls, v: str) -> str:
        allowed = {"daily", "weekly", "biweekly", "monthly"}
        if v not in allowed:
            raise ValueError(f"frequency must be one of {allowed}")
        return v

    @field_validator("day_of_week")
    @classmethod
    def validate_day_of_week(cls, v: int) -> int:
        if not 0 <= v <= 6:
            raise ValueError("day_of_week must be between 0 (Monday) and 6 (Sunday)")
        return v

    @field_validator("time")
    @classmethod
    def validate_time(cls, v: str) -> str:
        parts = v.split(":")
        if len(parts) != 2:
            raise ValueError("time must be in HH:MM format")
        try:
            hour, minute = int(parts[0]), int(parts[1])
        except ValueError:
            raise ValueError("time must be in HH:MM format")
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            raise ValueError("time hour must be 0-23 and minute must be 0-59")
        return v

    @field_validator("day_of_month")
    @classmethod
    def validate_day_of_month(cls, v: int) -> int:
        if not 1 <= v <= 28:
            raise ValueError("day_of_month must be between 1 and 28")
        return v


class AppConfig(BaseModel):
    exchanges: dict[str, ExchangeConfig]
    schedules: dict[str, ScheduleConfig]
