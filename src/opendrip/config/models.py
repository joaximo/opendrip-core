import random
from datetime import date

import structlog
from pydantic import BaseModel, ConfigDict, field_validator, model_validator

_log = structlog.get_logger()


class ExchangeConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str  # ccxt exchange ID (e.g., "binance")
    api_key: str
    api_secret: str
    passphrase: str | None = None  # Required by some exchanges (e.g., KuCoin, Coinbase)


class ScheduleConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    exchange_id: str  # References id in exchanges list
    pair: str  # e.g., "BTC/USDT"
    amount: float  # Amount in quote currency
    every: int | None = None  # Interval count (>= 1)
    unit: str | None = None  # hours | days | weeks | months
    days_of_week: list[int] | None = None  # e.g., [0, 2, 4] for Mon/Wed/Fri
    day_of_week: int = 0  # For unit=weeks: 0=Monday, 6=Sunday
    day_of_month: int = 1  # For unit=months: 1-31
    start_date: date | None = None  # Reference date for interval math (YYYY-MM-DD)

    @field_validator("amount")
    @classmethod
    def validate_amount(cls, v: float) -> float:
        if v <= 0:
            raise ValueError("amount must be greater than 0")
        return v

    @field_validator("every")
    @classmethod
    def validate_every(cls, v: int | None) -> int | None:
        if v is not None and v < 1:
            raise ValueError("every must be >= 1")
        return v

    @field_validator("unit")
    @classmethod
    def validate_unit(cls, v: str | None) -> str | None:
        if v is not None:
            allowed = {"hours", "days", "weeks", "months"}
            if v not in allowed:
                raise ValueError(f"unit must be one of {allowed}")
        return v

    @field_validator("days_of_week")
    @classmethod
    def validate_days_of_week(cls, v: list[int] | None) -> list[int] | None:
        if v is not None:
            if len(v) == 0:
                raise ValueError("days_of_week must not be empty")
            for day in v:
                if not 0 <= day <= 6:
                    raise ValueError("each day in days_of_week must be between 0 (Monday) and 6 (Sunday)")
        return v

    @field_validator("day_of_week")
    @classmethod
    def validate_day_of_week(cls, v: int) -> int:
        if not 0 <= v <= 6:
            raise ValueError("day_of_week must be between 0 (Monday) and 6 (Sunday)")
        return v

    @field_validator("day_of_month")
    @classmethod
    def validate_day_of_month(cls, v: int) -> int:
        if not 1 <= v <= 31:
            raise ValueError("day_of_month must be between 1 and 31 (months without that day are skipped)")
        return v

    @model_validator(mode="after")
    def validate_schedule_mode(self) -> ScheduleConfig:
        """Enforce exactly one schedule mode: (every + unit) or days_of_week."""
        has_interval = self.every is not None or self.unit is not None
        has_days = self.days_of_week is not None

        if has_interval and has_days:
            raise ValueError("cannot set both (every + unit) and days_of_week — pick one mode")
        if not has_interval and not has_days:
            raise ValueError("must set either (every + unit) or days_of_week")
        if has_interval and (self.every is None or self.unit is None):
            raise ValueError("every and unit must both be set together")
        if has_days and self.start_date is not None:
            raise ValueError(
                "start_date is not supported with days_of_week mode (days_of_week already specifies exact days)"
            )
        return self

    @property
    def key(self) -> str:
        """Stable identifier used for Redis slot keys and history records.

        Derived from the schedule's defining fields so no explicit name is
        needed in the config. Two schedules with the same exchange_id, pair,
        and interval/days_of_week would collide — that is a user config error.
        """
        pair_safe = self.pair.replace("/", "-")
        if self.days_of_week is not None:
            days = ",".join(str(d) for d in sorted(self.days_of_week))
            return f"{self.exchange_id}:{pair_safe}:dow:{days}"
        return f"{self.exchange_id}:{pair_safe}:{self.every}:{self.unit}"

    @property
    def is_sub_daily(self) -> bool:
        return self.unit == "hours"


class AppConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    uuid: str
    buy_time: str | None = None  # Global buy time (HH:MM). Auto-assigned if omitted.
    exchanges: list[ExchangeConfig]
    schedules: list[ScheduleConfig]

    @field_validator("buy_time")
    @classmethod
    def validate_buy_time(cls, v: str | None) -> str | None:
        if v is None:
            return None
        parts = v.split(":")
        if len(parts) != 2:
            raise ValueError("buy_time must be in HH:MM format")
        try:
            hour, minute = int(parts[0]), int(parts[1])
        except ValueError as exc:
            raise ValueError("buy_time must be in HH:MM format") from exc
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            raise ValueError("buy_time hour must be 0-23 and minute must be 0-59")
        return v

    @model_validator(mode="after")
    def assign_buy_time(self) -> AppConfig:
        """Assign a random buy_time if not explicitly provided.

        Spreads users across the full 24-hour day to avoid thundering-herd
        load on exchange APIs. In self-hosted mode this is set once in
        config.json; in SaaS mode it will be assigned at user creation.
        """
        if self.buy_time is None:
            self.buy_time = f"{random.randint(0, 23):02d}:{random.randint(0, 59):02d}"  # noqa: S311
            _log.warning(
                "buy_time_auto_assigned",
                buy_time=self.buy_time,
                hint="Set buy_time explicitly in config.json to prevent it changing on reload",
            )
        return self

    @model_validator(mode="after")
    def validate_exchange_references(self) -> AppConfig:
        exchange_ids = {ec.id for ec in self.exchanges}
        for schedule in self.schedules:
            if schedule.exchange_id not in exchange_ids:
                raise ValueError(
                    f"Schedule for '{schedule.pair}' references exchange '{schedule.exchange_id}' "
                    f"which is not defined in the exchanges section"
                )
        return self
