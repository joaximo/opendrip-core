from datetime import datetime, timedelta, timezone

import ccxt
import structlog
from celery import Task

from opendrip.config.yaml_config import load_config
from opendrip.crypto.exchange import create_exchange, get_balance
from opendrip.crypto.order import place_market_buy
from opendrip.history.writer import append_execution, read_history
from opendrip.scheduling.app import celery_app

logger = structlog.get_logger()

# Config is loaded once per worker process and cached
_config = None


def _get_config():
    global _config
    if _config is None:
        _config = load_config()
    return _config


@celery_app.task(
    bind=True,
    max_retries=3,
    default_retry_delay=60,         # Wait 60s before first retry
    retry_backoff=True,             # Exponential backoff: 60s, 120s, 240s
    retry_backoff_max=600,          # Cap at 10 minutes
    retry_jitter=True,              # Randomness to prevent thundering herd
    acks_late=True,
)
def execute_buy(self: Task, schedule_name: str) -> dict:
    """
    Execute a single recurring buy for the given schedule.

    Flow:
    1. Load schedule + exchange config from parsed config
    2. Connect to exchange via ccxt
    3. Validate: check balance, check pair, check min order
    4. Place market buy order
    5. Append execution record to history.jsonl
    """
    log = logger.bind(schedule=schedule_name, task_id=self.request.id)
    log.info("execute_buy_started")

    config = _get_config()

    # Load schedule config
    schedule = config.schedules.get(schedule_name)
    if schedule is None:
        log.warning("schedule_not_found")
        return {"status": "skipped", "reason": "schedule not found in config"}

    # Load exchange config
    exchange_conf = config.exchanges.get(schedule.exchange)
    if exchange_conf is None:
        log.error("exchange_not_found", exchange=schedule.exchange)
        return {"status": "failed", "reason": f"exchange '{schedule.exchange}' not in config"}

    # Start date gate — skip if today is before the configured start date
    if schedule.start_date is not None:
        today = datetime.now(timezone.utc).date()
        if today < schedule.start_date:
            log.info("start_date_not_reached", start_date=schedule.start_date.isoformat())
            return {"status": "skipped", "reason": f"start_date {schedule.start_date} not yet reached"}

    # Biweekly skip logic
    if schedule.frequency == "biweekly":
        recent = read_history(limit=10)
        for record in recent:
            if record.get("schedule") == schedule_name and record.get("status") == "success":
                executed = datetime.fromisoformat(record["executed_at"])
                if datetime.now(timezone.utc) - executed < timedelta(days=10):
                    log.info("biweekly_skip", reason="executed less than 10 days ago")
                    return {"status": "skipped", "reason": "biweekly — already executed recently"}

    try:
        # Connect to exchange
        exchange = create_exchange(
            exchange_conf.exchange,
            exchange_conf.api_key,
            exchange_conf.api_secret,
            sandbox=exchange_conf.sandbox,
        )

        # Validate balance
        quote_currency = schedule.pair.split("/")[1]  # "USDT" from "BTC/USDT"
        balance = get_balance(exchange, quote_currency)

        if balance["free"] < schedule.amount:
            error_msg = f"Insufficient {quote_currency} balance: {balance['free']} < {schedule.amount}"
            log.warning("insufficient_balance", available=balance["free"], required=schedule.amount)
            _record_execution(schedule_name, exchange_conf.exchange, schedule, status="failed", error=error_msg)
            return {"status": "failed", "reason": error_msg}

        # Place order
        order = place_market_buy(exchange, schedule.pair, schedule.amount)
        log.info("order_placed", order_id=order.get("id"), pair=schedule.pair)

        # Record success
        _record_execution(schedule_name, exchange_conf.exchange, schedule, status="success", order=order)

        return {"status": "success", "order_id": order.get("id")}

    except (ccxt.RateLimitExceeded, ccxt.NetworkError, ccxt.ExchangeNotAvailable) as exc:
        # Transient errors — retry with backoff
        log.warning("transient_error_retrying", error=str(exc), attempt=self.request.retries)
        _record_execution(schedule_name, exchange_conf.exchange, schedule, status="retrying", error=str(exc))
        raise self.retry(exc=exc)

    except ccxt.InsufficientFunds as exc:
        log.error("insufficient_funds", error=str(exc))
        _record_execution(schedule_name, exchange_conf.exchange, schedule, status="failed", error=str(exc))
        return {"status": "failed", "reason": str(exc)}

    except ccxt.AuthenticationError as exc:
        log.error("authentication_failed", error=str(exc))
        _record_execution(schedule_name, exchange_conf.exchange, schedule, status="failed", error=f"Auth failed: {exc}")
        return {"status": "failed", "reason": "authentication error — check API keys"}

    except (ccxt.ExchangeError, ccxt.BaseError) as exc:
        log.error("exchange_error", error=str(exc))
        _record_execution(schedule_name, exchange_conf.exchange, schedule, status="failed", error=str(exc))
        return {"status": "failed", "reason": str(exc)}

    except Exception as exc:
        log.exception("unexpected_error", error=str(exc))
        _record_execution(schedule_name, exchange_conf.exchange, schedule, status="failed", error=f"Unexpected: {exc}")
        if self.request.retries < 1:
            raise self.retry(exc=exc)
        return {"status": "failed", "reason": str(exc)}


def _record_execution(schedule_name, exchange_name, schedule, status, error=None, order=None):
    """Append execution record to history.jsonl."""
    append_execution({
        "schedule": schedule_name,
        "exchange": exchange_name,
        "pair": schedule.pair,
        "amount_fiat": schedule.amount,
        "amount_crypto": order.get("filled") if order else None,
        "price": order.get("average") if order else None,
        "fee": order.get("fee", {}).get("cost") if order else None,
        "fee_currency": order.get("fee", {}).get("currency") if order else None,
        "status": status,
        "error": error,
        "order_id": order.get("id") if order else None,
        "executed_at": datetime.now(timezone.utc).isoformat(),
    })
