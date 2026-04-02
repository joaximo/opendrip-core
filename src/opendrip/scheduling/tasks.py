import time
from datetime import datetime, timezone

import ccxt
import redis
import structlog
from celery import Task
from celery.exceptions import SoftTimeLimitExceeded

from opendrip.config.yaml_config import load_config
from opendrip.config.settings import settings
from opendrip.crypto.exchange import create_exchange
from opendrip.crypto.order import place_market_buy
from opendrip.history.writer import append_execution
from opendrip.metrics import (
    BUY_TOTAL,
    BUY_DURATION_SECONDS,
    DISPATCH_TOTAL,
    DISPATCH_SCHEDULES_FIRED,
    CIRCUIT_BREAKER_STATE,
    HISTORY_WRITE_FAILED,
)
from opendrip.scheduling.app import celery_app

logger = structlog.get_logger()

import threading
import json
import yaml

# Config is loaded once per worker process and reloaded when file changes.
# Lock guards the reload check against concurrent access (future thread-based workers).
_config = None
_config_mtime = None
_config_lock = threading.RLock()
_redis = None
_redis_lock = threading.Lock()

DLQ_QUEUE = "buys.dlq"

# Slot-based idempotency constants
SLOT_CLAIM_TTL = 3600  # seconds — claim lock lives up to 1 hour (covers retries)
CIRCUIT_TIMEOUT = 300  # seconds — circuit breaker stays open for 5 minutes
CIRCUIT_THRESHOLD = 5  # consecutive failures to trip the circuit
HALF_OPEN_TTL = 60  # seconds — probe lock in half-open state


def _slot_keys(user_id: str, schedule_name: str, scheduled_at: str, is_sub_daily: bool) -> tuple[str, str]:
    """Return (claim_key, done_key) for the given schedule slot.

    claim_key is a short-lived lock (one worker at a time).
    done_key is set on success and lives until the next slot — the permanent dedup guard.
    """
    if is_sub_daily:
        # Hour granularity: "2026-03-26T14"
        time_slot = scheduled_at[:13]
    else:
        # Day granularity: "2026-03-26"
        time_slot = scheduled_at[:10]
    claim_key = f"slot:{user_id}:{schedule_name}:{time_slot}:claim"
    done_key = f"slot:{user_id}:{schedule_name}:{time_slot}:done"
    return claim_key, done_key


def _slot_done_ttl(schedule) -> int:
    """Return the TTL (seconds) for the done_key based on schedule type."""
    if schedule.is_sub_daily:
        return min(schedule.every * 3600, 86400)
    if schedule.unit == "weeks":
        return schedule.every * 7 * 86400
    if schedule.unit == "months":
        return schedule.every * 30 * 86400
    return 86400  # days, days_of_week: 24 hours


def _send_to_dlq(task: Task, error: str, reason: str) -> None:
    """Publish a failed task's payload to the dead-letter queue for admin review.

    The DLQ message contains enough context to understand what failed and
    potentially retry the buy manually. It is NOT re-consumed by workers
    automatically — it requires an admin tool or manual intervention.
    """
    try:
        r = _get_redis()
        payload = json.dumps(
            {
                "task_id": task.request.id,
                "user_id": task.request.args[0] if task.request.args else None,
                "schedule": task.request.args[1] if task.request.args else None,
                "scheduled_at": task.request.args[2] if len(task.request.args) > 2 else None,
                "error": error,
                "reason": reason,
                "retries": task.request.retries,
                "failed_at": datetime.now(timezone.utc).isoformat(),
            },
            default=str,
        )
        r.lpush(DLQ_QUEUE, payload)
        logger.info("sent_to_dlq", task_id=task.request.id, error=reason)
    except Exception:
        logger.exception("dlq_publish_failed")


def _get_redis() -> redis.Redis:
    global _redis
    if _redis is None:
        with _redis_lock:
            if _redis is None:
                max_conn = settings.redis_max_connections
                if max_conn <= 0:
                    max_conn = max(settings.worker_concurrency * 6, 24)
                _redis = redis.Redis.from_url(
                    settings.redis_url,
                    decode_responses=True,
                    max_connections=max_conn,
                )
    return _redis


def _get_config():
    """Load config from YAML, caching in-process and reloading when the file changes.

    In self-hosted mode the file is read from disk with mtime-based invalidation.
    In SaaS mode this will be replaced by a DB query with TTL cache.
    """
    global _config, _config_mtime
    from pathlib import Path

    if not settings.config_hot_reload:
        # Docker / read-only config: load once, never check mtime
        with _config_lock:
            if _config is None:
                config_path = Path(settings.config_path)
                _config = load_config(str(config_path))
                _config_mtime = None
                logger.info("config_loaded", path=str(config_path))
        return _config

    config_path = Path(settings.config_path)
    try:
        current_mtime = config_path.stat().st_mtime
    except FileNotFoundError:
        current_mtime = None

    with _config_lock:
        if _config is None or current_mtime != _config_mtime:
            old_buy_time = _config.buy_time if _config else None
            new_config = load_config(str(config_path))
            # If buy_time wasn't explicitly set in YAML and we had an old value,
            # preserve it so auto-assigned buy_time doesn't change on every reload.
            if old_buy_time is not None:
                with open(config_path) as f:
                    raw = yaml.safe_load(f)
                if raw.get("buy_time") is None:
                    new_config.buy_time = old_buy_time
            _config = new_config
            _config_mtime = current_mtime
            logger.info("config_loaded", path=str(config_path), mtime=current_mtime)
    return _config


def _circuit_is_open(exchange_name: str) -> bool:
    """Return True if this task should fast-fail (circuit OPEN or HALF-OPEN non-probe).

    In HALF-OPEN state exactly one probe is elected via SET NX on cb:half-open.
    The probe returns False (allowed through); all other concurrent tasks return True.
    """
    r = _get_redis()

    # OPEN — cb:opened key is still alive
    if r.exists(f"cb:opened:{exchange_name}"):
        return True

    # CLOSED — no failure history at all
    if not r.exists(f"cb:failures:{exchange_name}"):
        return False

    # HALF-OPEN — cb:opened expired but failures record still exists.
    # Elect exactly one probe via atomic SET NX.
    is_probe = r.set(f"cb:half-open:{exchange_name}", "1", nx=True, ex=HALF_OPEN_TTL)
    if is_probe:
        logger.info("circuit_half_open_probe", exchange=exchange_name)
        return False  # this task is the designated probe — allow through
    return True  # another probe is already running — fast-fail


def _cb_record_failure(exchange_name: str) -> None:
    """Record a transient failure.

    In HALF-OPEN state (probe failed): re-opens the circuit immediately and
    clears the probe lock so a future probe can be elected after the next timeout.

    In CLOSED state: increments the failure counter and opens the circuit if the
    threshold is reached.
    """
    r = _get_redis()

    # Probe failure — re-open immediately without touching the counter.
    # Use a Lua script to atomically check-and-delete the half-open key
    # and set the opened key, preventing a TOCTOU race where two tasks
    # both see the half-open key and both attempt to re-open.
    half_open_key = f"cb:half-open:{exchange_name}"
    opened_key = f"cb:opened:{exchange_name}"
    lua_probe = """
    if redis.call('exists', KEYS[1]) == 1 then
        redis.call('del', KEYS[1])
        redis.call('set', KEYS[2], ARGV[1], 'ex', ARGV[2])
        return 1
    end
    return 0
    """
    is_probe = r.eval(lua_probe, 2, half_open_key, opened_key, str(time.time()), CIRCUIT_TIMEOUT)
    if is_probe:
        CIRCUIT_BREAKER_STATE.labels(exchange=exchange_name).set(1)
        logger.warning("circuit_reopened_after_probe", exchange=exchange_name)
        return

    # Normal failure in CLOSED state
    failures_key = f"cb:failures:{exchange_name}"
    pipe = r.pipeline()
    pipe.incr(failures_key)
    pipe.expire(failures_key, CIRCUIT_TIMEOUT * 2)  # must outlive cb:opened for half-open detection
    count, _ = pipe.execute()
    if count >= CIRCUIT_THRESHOLD:
        r.set(f"cb:opened:{exchange_name}", str(time.time()), ex=CIRCUIT_TIMEOUT)
        CIRCUIT_BREAKER_STATE.labels(exchange=exchange_name).set(1)
        logger.warning("circuit_opened", exchange=exchange_name, failures=count)


def _cb_record_success(exchange_name: str) -> None:
    """Reset the circuit breaker after a successful order (including probe success)."""
    r = _get_redis()
    r.delete(
        f"cb:failures:{exchange_name}",
        f"cb:opened:{exchange_name}",
        f"cb:half-open:{exchange_name}",
    )
    CIRCUIT_BREAKER_STATE.labels(exchange=exchange_name).set(0)


def _frequency_type(schedule) -> str:
    """Return a bounded frequency label for Prometheus metrics."""
    return schedule.unit if schedule.unit else "days_of_week"


DISPATCH_LOCK_TTL = 55  # seconds — less than the 60s beat interval


@celery_app.task(bind=True)
def dispatch_schedules(self: Task) -> dict:
    """
    Dispatcher task — fires every minute via Celery Beat.
    Reads config and enqueues execute_buy for each schedule
    that should fire in the current minute.
    """
    from opendrip.scheduling.beat import should_fire

    config = _get_config()

    # Use Beat's intended ETA as the reference time, not the wall clock.
    # If the dispatcher sits in the queue under load and executes late, wall
    # clock time would point to the wrong minute and should_fire() would miss
    # every schedule that was due. self.request.eta is the time Beat planned
    # for this tick; fall back to now() only when called outside of Beat.
    now = self.request.eta or datetime.now(timezone.utc)

    # If eta is stale (>60s in the past), fall back to wall clock to avoid
    # evaluating schedules against a minute that has already passed.
    # 60s is more lenient than Beat's 60s interval, giving room for
    # worker queue delays while still catching minute-granularity schedules.
    if self.request.eta is not None:
        drift = (now - datetime.now(timezone.utc)).total_seconds()
        if drift < -60:
            now = datetime.now(timezone.utc)

    user_id = settings.user_id
    dispatched = []

    # Distributed dispatch lock: prevent overlapping ticks from enqueuing
    # duplicate tasks for the same schedule in the same minute.
    r = _get_redis()
    minute_key = now.strftime("%Y-%m-%dT%H:%M")
    dispatch_lock = f"dispatch:{user_id}:{minute_key}"
    if not r.set(dispatch_lock, "1", nx=True, ex=DISPATCH_LOCK_TTL):
        logger.info("dispatch_lock_skip", minute=minute_key)
        return {"dispatched": [], "reason": "another tick is already running"}

    DISPATCH_TOTAL.inc()
    scheduled_at = now.isoformat()
    for name, schedule in config.schedules.items():
        try:
            if should_fire(schedule, now, config.buy_time):
                exchange_conf = config.exchanges.get(schedule.exchange)
                if exchange_conf is None:
                    logger.error("dispatcher_exchange_not_found", schedule=name, exchange=schedule.exchange)
                    continue
                exchange_name = exchange_conf.exchange
                execute_buy.apply_async(
                    args=[user_id, name, scheduled_at],
                    queue=f"buys.{exchange_name}",
                )
                dispatched.append(name)
                DISPATCH_SCHEDULES_FIRED.labels(
                    exchange=exchange_name,
                    frequency_type=schedule.unit if schedule.unit else "days_of_week",
                ).inc()
        except Exception:
            logger.exception("dispatcher_schedule_error", schedule=name)
            continue

    logger.info("dispatcher_tick", dispatched=dispatched, count=len(dispatched))
    return {"dispatched": dispatched}


@celery_app.task(
    bind=True,
    ignore_result=True,
    max_retries=3,
    default_retry_delay=60,  # Wait 60s before first retry
    retry_backoff=True,  # Exponential backoff: 60s, 120s, 240s
    retry_backoff_max=300,  # Cap at 5 minutes
    retry_jitter=True,  # Randomness to prevent thundering herd
    time_limit=120,  # Hard kill after 2 minutes
    soft_time_limit=90,  # Raise SoftTimeLimitExceeded after 90 seconds
)
def execute_buy(self: Task, user_id: str, schedule_name: str, scheduled_at: str) -> dict:
    """
    Execute a single recurring buy for the given schedule.

    Flow:
    1. Load schedule + exchange config from parsed config
    2. Connect to exchange via ccxt
    3. Validate: check balance, check pair, check min order
    4. Place market buy order
    5. Append execution record to history.jsonl
    """
    log = logger.bind(user_id=user_id, schedule=schedule_name, task_id=self.request.id)
    log.info("execute_buy_started")

    config = _get_config()

    # Initialize to None so the SoftTimeLimitExceeded handler can safely
    # reference them even if the timeout fires before the real assignment.
    exchange_conf = None
    schedule = None

    # Load schedule config
    schedule = config.schedules.get(schedule_name)
    if schedule is None:
        log.warning("schedule_not_found")
        try:
            append_execution(
                {
                    "user_id": user_id,
                    "schedule": schedule_name,
                    "status": "skipped",
                    "error": "schedule not found in config",
                    "executed_at": datetime.now(timezone.utc).isoformat(),
                }
            )
        except Exception:
            logger.exception("record_execution_failed", schedule=schedule_name, status="skipped")
        return {"status": "skipped", "reason": "schedule not found in config"}

    # Load exchange config
    exchange_conf = config.exchanges.get(schedule.exchange)
    if exchange_conf is None:
        log.error("exchange_not_found", exchange=schedule.exchange)
        try:
            append_execution(
                {
                    "user_id": user_id,
                    "schedule": schedule_name,
                    "exchange": schedule.exchange,
                    "status": "failed",
                    "error": f"exchange '{schedule.exchange}' not in config",
                    "executed_at": datetime.now(timezone.utc).isoformat(),
                }
            )
        except Exception:
            logger.exception("record_execution_failed", schedule=schedule_name, status="failed")
        return {"status": "failed", "reason": f"exchange '{schedule.exchange}' not in config"}

    # Start date gate — skip if today is before the configured start date
    if schedule.start_date is not None:
        today = datetime.now(timezone.utc).date()
        if today < schedule.start_date:
            log.info("start_date_not_reached", start_date=schedule.start_date.isoformat())
            return {"status": "skipped", "reason": f"start_date {schedule.start_date} not yet reached"}

    r = _get_redis()
    claim_key, done_key = _slot_keys(user_id, schedule_name, scheduled_at, schedule.is_sub_daily)
    done_ttl = _slot_done_ttl(schedule)

    # done_key: set only after a successful order — permanent dedup guard for this slot.
    # Stable across retries because it carries no task ID, just "buy happened".
    if r.exists(done_key):
        log.info("slot_done_skip", key=done_key)
        return {"status": "skipped", "reason": "buy already completed for this slot"}

    # claim_key: short-lived lock — one worker at a time, released on every failure
    # so retries can re-acquire. Prevents concurrent duplicate execution.
    if not r.set(claim_key, "1", nx=True, ex=SLOT_CLAIM_TTL):
        log.info("slot_claimed_skip", key=claim_key)
        return {"status": "skipped", "reason": "slot already claimed by another worker"}

    # Circuit breaker — fast-fail if this exchange is known to be down.
    # Release claim so the slot isn't permanently locked; the buy is simply missed.
    if _circuit_is_open(exchange_conf.exchange):
        r.delete(claim_key)
        log.warning("circuit_open_skip", exchange=exchange_conf.exchange)
        _record_execution(
            user_id,
            schedule_name,
            exchange_conf.exchange,
            schedule,
            status="skipped",
            error="circuit open — exchange unavailable",
        )
        BUY_TOTAL.labels(
            exchange=exchange_conf.exchange, frequency_type=_frequency_type(schedule), status="skipped"
        ).inc()
        return {"status": "skipped", "reason": f"circuit open for {exchange_conf.exchange}"}

    # Track whether we have entered the critical section (order submitted to exchange).
    # Used by the SoftTimeLimitExceeded handler to decide whether to release the claim.
    order_submitted = False

    try:
        # Time the entire critical section: exchange creation + validation + order.
        # This includes the cost of _get_markets() on cache miss, which can add
        # seconds and is important to capture in the metric.
        with BUY_DURATION_SECONDS.labels(exchange=exchange_conf.exchange).time():
            # Connect to exchange
            exchange = create_exchange(
                exchange_conf.exchange,
                exchange_conf.api_key,
                exchange_conf.api_secret,
                passphrase=exchange_conf.passphrase,
                sandbox=exchange_conf.sandbox,
            )

            # Validate minimum order size
            symbol_info = exchange.markets.get(schedule.pair)
            if symbol_info is None:
                error_msg = f"Trading pair '{schedule.pair}' not available on {exchange.id}"
                log.error("pair_not_found", pair=schedule.pair, exchange=exchange.id)
                _record_execution(
                    user_id, schedule_name, exchange_conf.exchange, schedule, status="failed", error=error_msg
                )
                r.delete(claim_key)
                return {"status": "failed", "reason": error_msg}

            min_cost = symbol_info.get("limits", {}).get("cost", {}).get("min")
            if min_cost and schedule.amount < min_cost:
                error_msg = f"Amount {schedule.amount} below {exchange.id} minimum {min_cost} for {schedule.pair}"
                log.warning("below_min_order", amount=schedule.amount, min_cost=min_cost, pair=schedule.pair)
                _record_execution(
                    user_id, schedule_name, exchange_conf.exchange, schedule, status="failed", error=error_msg
                )
                r.delete(claim_key)
                return {"status": "failed", "reason": error_msg}

            # Place order.
            order = place_market_buy(
                exchange,
                schedule.pair,
                schedule.amount,
                max_slippage_percent=settings.max_slippage_percent,
            )
            # The order has been placed — from this point the order may
            # have reached the exchange. If a post-placement error occurs,
            # keep the claim key to prevent duplicate buys on retry.
            order_submitted = True
        log.info("order_placed", order_id=order.get("id"), pair=schedule.pair)
        _cb_record_success(exchange_conf.exchange)

        # Mark slot as done (dedup guard) and release the claim.
        r.set(done_key, "1", ex=done_ttl)
        r.delete(claim_key)

        _record_execution(user_id, schedule_name, exchange_conf.exchange, schedule, status="success", order=order)
        BUY_TOTAL.labels(
            exchange=exchange_conf.exchange, frequency_type=_frequency_type(schedule), status="success"
        ).inc()

        return {"status": "success", "order_id": order.get("id")}

    except ccxt.RateLimitExceeded as exc:
        # Exchange is actively throttling — back off aggressively (300s, 600s, 600s).
        # If the order was already submitted, keep the claim to prevent a duplicate
        # buy on retry. The order may have reached the exchange despite the rate limit.
        _cb_record_failure(exchange_conf.exchange)
        if not order_submitted:
            r.delete(claim_key)
        if self.request.retries < self.max_retries:
            countdown = min(300 * (2**self.request.retries), 600)
            log.warning("rate_limit_retrying", error=str(exc), attempt=self.request.retries, countdown=countdown)
            _record_execution(
                user_id, schedule_name, exchange_conf.exchange, schedule, status="retrying", error=str(exc)
            )
            raise self.retry(exc=exc, countdown=countdown)
        else:
            log.error("rate_limit_max_retries", error=str(exc), attempts=self.request.retries + 1)
            _record_execution(
                user_id,
                schedule_name,
                exchange_conf.exchange,
                schedule,
                status="failed",
                error=f"Max retries exceeded (rate limited): {exc}",
            )
            _send_to_dlq(self, str(exc), "rate_limit_max_retries")
            return {"status": "failed", "reason": f"max retries exceeded (rate limited): {exc}"}

    except (ccxt.NetworkError, ccxt.ExchangeNotAvailable) as exc:
        # Transient network/availability errors — shorter backoff (60s, 120s, 240s).
        # If the order was already submitted, keep the claim to prevent a duplicate
        # buy on retry. The order may have reached the exchange despite the error.
        _cb_record_failure(exchange_conf.exchange)
        if not order_submitted:
            r.delete(claim_key)
        if self.request.retries < self.max_retries:
            log.warning("transient_error_retrying", error=str(exc), attempt=self.request.retries)
            _record_execution(
                user_id, schedule_name, exchange_conf.exchange, schedule, status="retrying", error=str(exc)
            )
            raise self.retry(exc=exc)
        else:
            log.error("max_retries_exceeded", error=str(exc), attempts=self.request.retries + 1)
            _record_execution(
                user_id,
                schedule_name,
                exchange_conf.exchange,
                schedule,
                status="failed",
                error=f"Max retries exceeded: {exc}",
            )
            _send_to_dlq(self, str(exc), "transient_error_max_retries")
            return {"status": "failed", "reason": f"max retries exceeded: {exc}"}

    except ccxt.InsufficientFunds as exc:
        log.error("insufficient_funds", error=str(exc))
        _record_execution(user_id, schedule_name, exchange_conf.exchange, schedule, status="failed", error=str(exc))
        r.delete(claim_key)
        return {"status": "failed", "reason": str(exc)}

    except ccxt.AuthenticationError:
        # Do not log str(exc) — some exchanges echo request headers in auth errors,
        # which may contain the API key.
        log.error("authentication_failed", exchange=exchange_conf.exchange)
        _record_execution(
            user_id,
            schedule_name,
            exchange_conf.exchange,
            schedule,
            status="failed",
            error="Authentication failed — check API keys",
        )
        r.delete(claim_key)
        return {"status": "failed", "reason": "authentication error — check API keys"}

    except (ccxt.ExchangeError, ccxt.BaseError) as exc:
        log.error("exchange_error", error=str(exc))
        _record_execution(user_id, schedule_name, exchange_conf.exchange, schedule, status="failed", error=str(exc))
        if not order_submitted:
            r.delete(claim_key)
        return {"status": "failed", "reason": str(exc)}

    except SoftTimeLimitExceeded:
        exchange_name = exchange_conf.exchange if exchange_conf else "unknown"
        log.error("task_soft_timeout", limit_seconds=90, exchange=exchange_name)
        if order_submitted:
            # Order may have reached the exchange — keep claim to prevent a duplicate
            # buy if Beat somehow re-fires this slot. Claim TTL (1h) acts as the guard.
            # Missing this slot is preferable to buying twice.
            _record_execution(
                user_id,
                schedule_name,
                exchange_name,
                schedule,
                status="failed",
                error="Task timed out after 90s (order may have been submitted)",
            )
            return {"status": "failed", "reason": "task timed out after order submission"}
        else:
            # Order was never sent — release claim and retry. The exchange/Redis was
            # slow during setup; the buy itself was never attempted.
            r.delete(claim_key)
            if self.request.retries < self.max_retries:
                _record_execution(
                    user_id,
                    schedule_name,
                    exchange_name,
                    schedule,
                    status="retrying",
                    error="Task timed out after 90s (before order submission)",
                )
                raise self.retry(exc=SoftTimeLimitExceeded(), countdown=60)
            _record_execution(
                user_id,
                schedule_name,
                exchange_name,
                schedule,
                status="failed",
                error="Task timed out after 90s (max retries reached)",
            )
            _send_to_dlq(self, "SoftTimeLimitExceeded", "timeout_max_retries")
            return {"status": "failed", "reason": "task timed out (max retries reached)"}

    except Exception as exc:
        log.exception("unexpected_error", error=str(exc))
        _record_execution(
            user_id, schedule_name, exchange_conf.exchange, schedule, status="failed", error=f"Unexpected: {exc}"
        )
        if not order_submitted:
            r.delete(claim_key)
        if self.request.retries < self.max_retries:
            raise self.retry(exc=exc)
        _send_to_dlq(self, str(exc), "unexpected_error_max_retries")
        return {"status": "failed", "reason": str(exc)}


def _record_execution(
    user_id, schedule_name, exchange_name, schedule, status, error=None, order=None, executed_at=None
):
    """Append execution record to history.jsonl.

    All exceptions are caught and logged — a history write failure must never
    crash the task or prevent the buy result from being returned.
    """
    try:
        fee_data = (order.get("fee") or {}) if order else {}
        fee_amount = fee_data.get("cost") if fee_data else None
        fee_percentage = None
        if fee_amount is not None and order and order.get("cost") and order["cost"] > 0:
            fee_percentage = round(fee_amount / order["cost"] * 100, 4)

        append_execution(
            {
                "user_id": user_id,
                "schedule": schedule_name,
                "exchange": exchange_name,
                "pair": schedule.pair if schedule else None,
                "amount_fiat": schedule.amount if schedule else None,
                "amount_crypto": order.get("filled") if order else None,
                "price": order.get("average") if order else None,
                "fee_amount": fee_amount,
                "fee_percentage": fee_percentage,
                "fee_currency": fee_data.get("currency") if fee_data else None,
                "slippage_pct": order.get("slippage_pct") if order else None,
                "status": status,
                "error": error,
                "order_id": order.get("id") if order else None,
                "executed_at": executed_at or datetime.now(timezone.utc).isoformat(),
            }
        )
    except Exception:
        logger.exception("record_execution_failed", schedule=schedule_name, status=status)
        HISTORY_WRITE_FAILED.inc()
