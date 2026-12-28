"""`python -m opendrip preview`: show what every schedule would buy right now.

Uses public market data only: no API keys, no Redis, and no orders.
"""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import ccxt

from opendrip.config.json_config import load_config
from opendrip.config.models import ScheduleConfig
from opendrip.crypto.exchange import SUPPORTED_EXCHANGES
from opendrip.crypto.order import simulate_market_buy
from opendrip.scheduling.beat import should_fire

EXAMPLE_CONFIG = "config.example.json"
_WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_MAX_LOOKAHEAD_DAYS = 5 * 366


def next_buy(schedule: ScheduleConfig, buy_time: str, now: datetime) -> datetime | None:
    """Return the next time this schedule fires, or None if it doesn't in the next 5 years."""
    slot = now.replace(minute=int(buy_time.split(":")[1]), second=0, microsecond=0)
    if slot <= now:
        slot += timedelta(hours=1)
    for _ in range(_MAX_LOOKAHEAD_DAYS * 24):
        started = schedule.start_date is None or slot.date() >= schedule.start_date
        if started and should_fire(schedule, slot, buy_time):
            return slot
        slot += timedelta(hours=1)
    return None


def _describe(schedule: ScheduleConfig) -> str:
    if schedule.days_of_week is not None:
        return ", ".join(_WEEKDAYS[day] for day in sorted(set(schedule.days_of_week)))
    unit = schedule.unit.removesuffix("s")
    text = f"every {unit}" if schedule.every == 1 else f"every {schedule.every} {unit}s"
    if schedule.unit == "weeks":
        text += f" ({_WEEKDAYS[schedule.day_of_week]})"
    if schedule.unit == "months":
        text += f" (day {schedule.day_of_month})"
    return text


def _open_public_exchange(exchange_id: str) -> ccxt.Exchange | Exception:
    """Return a client with markets loaded and no credentials, or the error that prevented it."""
    try:
        if exchange_id not in SUPPORTED_EXCHANGES:
            raise ValueError(f"Exchange '{exchange_id}' is not supported by ccxt")
        exchange = getattr(ccxt, exchange_id)({"enableRateLimit": True})
        exchange.load_markets()
        return exchange
    except Exception as exc:
        return exc


def _error_text(exc: Exception) -> str:
    text = " ".join(str(exc).split())
    return f"{type(exc).__name__}: {text[:150]}"


def run_preview(config_path: str) -> int:
    """Print a table with one simulated buy per schedule. Returns the exit code."""
    if not Path(config_path).exists() and Path(EXAMPLE_CONFIG).exists():
        print(f"No {config_path} found, using the example schedules.\n")
        config_path = EXAMPLE_CONFIG
    try:
        config = load_config(config_path)
    except (OSError, ValueError) as exc:  # includes invalid JSON and pydantic errors
        print(f"Can't load {config_path}: {exc}")
        return 1

    exchange_ids = sorted({schedule.exchange_id for schedule in config.schedules})
    with ThreadPoolExecutor() as pool:
        exchanges = dict(zip(exchange_ids, pool.map(_open_public_exchange, exchange_ids), strict=True))

    now = datetime.now(timezone.utc)
    rows = [("EXCHANGE", "SCHEDULE", "SPEND", "BUYS ABOUT", "FEE", "NEXT BUY (UTC)")]
    errors = []
    for schedule in config.schedules:
        base, _, quote = schedule.pair.partition("/")
        bought, fee = "error", "-"
        try:
            exchange = exchanges[schedule.exchange_id]
            if isinstance(exchange, Exception):
                raise exchange
            order = simulate_market_buy(exchange, schedule.pair, schedule.amount)
            bought = f"{order['filled']:.8f}".rstrip("0").rstrip(".") + f" {base}"
            if order["fee"] is not None:
                fee = f"{order['fee']['cost']:.2f} {quote}"
        except Exception as exc:
            errors.append(f"{schedule.exchange_id} {schedule.pair}: {_error_text(exc)}")
        when = next_buy(schedule, config.buy_time, now)
        rows.append((
            schedule.exchange_id,
            _describe(schedule),
            f"{schedule.amount:g} {quote}",
            bought,
            fee,
            f"{when:%a %Y-%m-%d %H:%M}" if when else "never",
        ))

    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    for row in rows:
        print("  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip())
    for error in dict.fromkeys(errors):
        print(f"\nError: {error}")
    print("\nSimulated with live prices. No orders were placed and no API keys were used.")
    return 1 if errors else 0
