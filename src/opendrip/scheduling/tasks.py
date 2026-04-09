import time
from datetime import datetime, timezone

import ccxt
import structlog
from celery import Task
from celery.exceptions import SoftTimeLimitExceeded

from opendrip.config.json_config import load_config
from opendrip.config.models import AppConfig, ExchangeConfig, ScheduleConfig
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
from opendrip.redis import get_redis
from opendrip.scheduling.app import celery_app

logger = structlog.get_logger()

import json
import threading

# Config is loaded once per worker process and reloaded when file changes.
# Lock guards the reload check against concurrent access (future thread-based workers).
_config = None
_config_mtime = None
_config_lock = threading.RLock()
_config_index = {}  # (hour, minute) -> [schedule indices]

DLQ_QUEUE = "buys.dlq"

# Slot-based idempotency constants
SLOT_CLAIM_TTL = 180  # seconds — claim lock covers execution window + small delays
CIRCUIT_TIMEOUT = settings.circuit_breaker_timeout  # configurable via CIRCUIT_BREAKER_TIMEOUT env var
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
        return schedule.every * 32 * 86400  # 32 days covers 31-day months + clock skew buffer
    return 86400  # days, days_of_week: 24 hours


def _build_time_index(config) -> dict[tuple[int, int], list[int]]:
    """Build a lookup index keyed by (hour, minute) -> list of schedule indices.

    Non-hourly schedules have a fixed fire time (buy_time), so they map to exactly
    one (hour, minute) key. Hourly schedules can fire at any hour, so they are added
    to all 24 (h, buy_minute) keys — should_fire() does the exact elapsed-hours check.

    For SaaS, this would be replaced by a DB query: WHERE fire_minute=? (plus
    server-side filtering for hourly intervals).
    """
    index: dict[tuple[int, int], list[int]] = {}
    buy_hour, buy_minute = map(int, config.buy_time.split(":"))

    for i, schedule in enumerate(config.schedules):
        if schedule.days_of_week is not None:
            # days_of_week schedules fire every matching day at buy_time
            key = (buy_hour, buy_minute)
            index.setdefault(key, []).append(i)
        elif schedule.unit == "hours":
            # Hourly schedules can fire at any hour — the exact elapsed-hours check
            # is done by should_fire() at dispatch time. Add to all (h, buy_minute)
            # slots so the dispatcher always considers them, regardless of which hour
            # it is. This costs 24 extra index entries per hourly schedule but avoids
            # the previous bug where key=(every, buy_minute) only matched one hour.
            for h in range(24):
                index.setdefault((h, buy_minute), []).append(i)
        else:
            # Daily, weekly, monthly — all fire at buy_time
            key = (buy_hour, buy_minute)
            index.setdefault(key, []).append(i)

    return index


def _load_schedule_and_exchange(config, schedule_name: str) -> tuple[ScheduleConfig, ExchangeConfig] | None:
    """Load schedule and exchange config by schedule name. Returns None if not found."""
    schedule = next((s for s in config.schedules if s.key == schedule_name), None)
    if schedule is None:
        return None
    exchange_conf = next((e for e in config.exchanges if e.id == schedule.exchange_id), None)
    if exchange_conf is None:
        return None
    return schedule, exchange_conf


def _validate_schedule_date(schedule: ScheduleConfig) -> bool:
    """Check if schedule's start_date has been reached. Returns False if not yet."""
    if schedule.start_date is not None:
        today = datetime.now(timezone.utc).date()
        if today < schedule.start_date:
            return False
    return True


def _execute_order(
    exchange_conf: ExchangeConfig,
    schedule: ScheduleConfig,
    log,
) -> tuple[dict, bool]:
    """Execute the order and return (order_result, order_submitted).

    Raises exceptions on failure.
    """
    exchange = create_exchange(
        exchange_conf.id,
        exchange_conf.api_key,
        exchange_conf.api_secret,
        passphrase=exchange_conf.passphrase,
    )

    symbol_info = exchange.markets.get(schedule.pair)
    if symbol_info is None:
        raise ValueError(f"Trading pair '{schedule.pair}' not available on {exchange.id}")

    min_cost = symbol_info.get("limits", {}).get("cost", {}).get("min")
    if min_cost and schedule.amount < min_cost:
        raise ValueError(f"Amount {schedule.amount} below {exchange.id} minimum {min_cost} for {schedule.pair}")

    order = place_market_buy(
        exchange,
        schedule.pair,
        schedule.amount,
        max_slippage_percent=settings.max_slippage_percent,
    )
    return order, True


def _send_to_dlq(task: Task, exchange_name: str, error: str, reason: str) -> None:
    """Record a permanent failure (after max retries) for admin review.

    Uses Prometheus counters for aggregate monitoring and structured logging
    for individual task inspection. Individual task details are searchable
    via log aggregation tools (Loki, Datadog, etc.).
    """
    from opendrip.metrics import DLQ_TOTAL

    DLQ_TOTAL.labels(exchange=exchange_name, reason=reason).inc()
    logger.error(
        "task_sent_to_dlq",
        task_id=task.request.id,
        user_id=task.request.args[0] if task.request.args else None,
        schedule=task.request.args[1] if task.request.args else None,
        scheduled_at=task.request.args[2] if len(task.request.args) > 2 else None,
        exchange=exchange_name,
        error=error,
        reason=reason,
        retries=task.request.retries,
        failed_at=datetime.now(timezone.utc).isoformat(),
    )


def _get_redis():
    """Get Redis client from shared pool."""
    return get_redis()


def _get_config():
    """Load config from JSON, caching in-process and reloading when the file changes.

    In self-hosted mode the file is read from disk with mtime-based invalidation.
    In SaaS mode this will be replaced by a DB query with TTL cache.
    """
    global _config, _config_mtime, _config_index
    from pathlib import Path

    if not settings.config_hot_reload:
        # Docker / read-only config: load once, never check mtime
        with _config_lock:
            if _config is None:
                config_path = Path(settings.config_path)
                _config = load_config(str(config_path))
                _config_mtime = None
                _config_index = _build_time_index(_config)
                logger.info("config_loaded", path=str(config_path))
        return _config

    config_path = Path(settings.config_path)
    try:
        current_mtime = config_path.stat().st_mtime
    except FileNotFoundError:
        current_mtime = None

    with _config_lock:
        if _config is None or current_mtime != _config_mtime:
            try:
                old_buy_time = _config.buy_time if _config else None
                with open(config_path) as f:
                    raw = json.load(f)
                new_config = AppConfig(**raw)
                # If buy_time wasn't explicitly set in JSON and we had an old value,
                # preserve it so auto-assigned buy_time doesn't change on every reload.
                # Use the same raw dict — avoids a second file read and the race where
                # a deploy tool could modify the file between two reads.
                if old_buy_time is not None and raw.get("buy_time") is None:
                    new_config.buy_time = old_buy_time
                _config = new_config
                _config_mtime = current_mtime
                _config_index = _build_time_index(_config)
                logger.info("config_loaded", path=str(config_path), mtime=current_mtime)
            except Exception:
                if _config is None:
                    # No previous config to fall back to — propagate so the task
                    # fails cleanly with a clear error rather than crashing callers
                    # with AttributeError when they access None.schedules.
                    raise
                logger.exception("config_reload_failed", path=str(config_path))
                # Keep last known good config — better than crashing in-flight tasks
    return _config


def _circuit_is_open(user_id: str, exchange_name: str) -> bool:
    """Return True if this task should fast-fail.

    Hybrid circuit breaker with two levels:
    1. Exchange-level: trips when exchange is down (affects ALL users)
    2. User-level: trips when this user's API has issues (affects ONLY this user)

    Check order: exchange-level first, then user-level. Both must be closed to proceed.
    """
    r = _get_redis()

    if _circuit_is_open_exchange(r, exchange_name):
        return True

    if _circuit_is_open_user(r, user_id, exchange_name):
        return True

    return False


def _circuit_is_open_exchange(r, exchange_name: str) -> bool:
    """Check exchange-level circuit breaker."""
    if r.exists(f"cb:exchange:{exchange_name}:opened"):
        return True

    # Only enter half-open mode if the accumulated failure count is at or above
    # threshold. Without this check, any single failure creates a :failures key
    # (count=1) that would incorrectly activate the probe gate, blocking all
    # workers from an exchange that is actually healthy.
    count = r.get(f"cb:exchange:{exchange_name}:failures")
    if count is None or int(count) < settings.circuit_breaker_exchange_threshold:
        return False

    # :opened has expired but failures >= threshold — half-open recovery window.
    # Allow one probe through; block all others until the probe resolves.
    is_probe = r.set(f"cb:exchange:{exchange_name}:half-open", "1", nx=True, ex=HALF_OPEN_TTL)
    if is_probe:
        logger.info("circuit_exchange_half_open_probe", exchange=exchange_name)
        return False
    return True


def _circuit_is_open_user(r, user_id: str, exchange_name: str) -> bool:
    """Check user-level circuit breaker for this specific user+exchange."""
    if r.exists(f"cb:user:{user_id}:{exchange_name}:opened"):
        return True

    count = r.get(f"cb:user:{user_id}:{exchange_name}:failures")
    if count is None or int(count) < settings.circuit_breaker_user_threshold:
        return False

    is_probe = r.set(f"cb:user:{user_id}:{exchange_name}:half-open", "1", nx=True, ex=HALF_OPEN_TTL)
    if is_probe:
        logger.info("circuit_user_half_open_probe", user_id=user_id, exchange=exchange_name)
        return False
    return True


def _is_exchange_level_error(exc: Exception) -> bool:
    """Classify error as exchange-level (affects all users) vs user-level (affects only this user)."""
    return isinstance(exc, (ccxt.ExchangeNotAvailable, ccxt.NetworkError))


def _cb_record_failure(user_id: str, exchange_name: str, is_exchange_level: bool) -> None:
    """Record a failure at either exchange-level or user-level."""
    r = _get_redis()
    threshold = (
        settings.circuit_breaker_exchange_threshold if is_exchange_level else settings.circuit_breaker_user_threshold
    )

    if is_exchange_level:
        _cb_record_failure_at_level(
            r,
            f"cb:exchange:{exchange_name}:half-open",
            f"cb:exchange:{exchange_name}:opened",
            f"cb:exchange:{exchange_name}:failures",
            exchange_name,
            threshold,
            "exchange",
        )
    else:
        _cb_record_failure_at_level(
            r,
            f"cb:user:{user_id}:{exchange_name}:half-open",
            f"cb:user:{user_id}:{exchange_name}:opened",
            f"cb:user:{user_id}:{exchange_name}:failures",
            exchange_name,
            threshold,
            "user",
            user_id=user_id,
        )


def _cb_record_failure_at_level(
    r,
    half_open_key: str,
    opened_key: str,
    failures_key: str,
    exchange_name: str,
    threshold: int,
    level: str,
    user_id: str = None,
) -> None:
    """Record failure at a specific circuit breaker level."""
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
        log_kwargs = {"exchange": exchange_name}
        if user_id:
            log_kwargs["user_id"] = user_id
        logger.warning(f"circuit_{level}_reopened_after_probe", **log_kwargs)
        return

    pipe = r.pipeline()
    pipe.incr(failures_key)
    pipe.expire(failures_key, CIRCUIT_TIMEOUT * 2)
    count, _ = pipe.execute()
    if count >= threshold:
        r.set(opened_key, str(time.time()), ex=CIRCUIT_TIMEOUT)
        CIRCUIT_BREAKER_STATE.labels(exchange=exchange_name).set(1)
        log_kwargs = {"exchange": exchange_name, "failures": count}
        if user_id:
            log_kwargs["user_id"] = user_id
        logger.warning(f"circuit_{level}_opened", **log_kwargs)


def _cb_record_success(user_id: str, exchange_name: str) -> None:
    """Reset both exchange-level and user-level circuit breakers.

    Exchange-level reset is safe here. When the exchange circuit is open
    (:opened exists), all workers are blocked — no task can reach this
    point. The only path through is the half-open probe (one worker allowed
    after :opened expires with failures >= threshold). If that probe
    succeeds, the exchange is back: resetting the circuit is correct.
    When the exchange circuit is fully closed, the exchange key deletes are
    no-ops (the keys do not exist).
    """
    r = _get_redis()
    r.delete(
        f"cb:exchange:{exchange_name}:failures",
        f"cb:exchange:{exchange_name}:opened",
        f"cb:exchange:{exchange_name}:half-open",
        f"cb:user:{user_id}:{exchange_name}:failures",
        f"cb:user:{user_id}:{exchange_name}:opened",
        f"cb:user:{user_id}:{exchange_name}:half-open",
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
    exchanges_by_id = {ec.id: ec for ec in config.exchanges}

    # Use time-bucket index to get candidate schedules (O(1) lookup vs O(n) scan)
    # For SaaS, this would be: db.get_schedules_for_minute(now.hour, now.minute)
    # If index is empty (e.g., in tests without config_hot_reload), fall back to iterating all.
    if _config_index:
        candidate_indices = _config_index.get((now.hour, now.minute), [])
    else:
        candidate_indices = list(range(len(config.schedules)))

    for idx in candidate_indices:
        schedule = config.schedules[idx]
        schedule_key = schedule.key
        try:
            if should_fire(schedule, now, config.buy_time):
                exchange_conf = exchanges_by_id.get(schedule.exchange_id)
                if exchange_conf is None:
                    logger.error("dispatcher_exchange_not_found", schedule=schedule_key, exchange=schedule.exchange_id)
                    continue
                execute_buy.apply_async(
                    args=[user_id, schedule_key, scheduled_at],
                    queue=f"buys.{exchange_conf.id}",
                )
                dispatched.append(schedule_key)
                DISPATCH_SCHEDULES_FIRED.labels(
                    exchange=exchange_conf.id,
                    frequency_type=schedule.unit if schedule.unit else "days_of_week",
                ).inc()
        except Exception:
            logger.exception("dispatcher_schedule_error", schedule=schedule_key)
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

    # Load schedule and exchange config
    result = _load_schedule_and_exchange(config, schedule_name)
    if result is None:
        log.warning("schedule_not_found")
        _record_execution(user_id, schedule_name, "", None, status="skipped", error="schedule not found in config")
        return {"status": "skipped", "reason": "schedule not found in config"}

    schedule, exchange_conf = result

    # Start date gate — skip if today is before the configured start date
    if not _validate_schedule_date(schedule):
        log.info("start_date_not_reached", start_date=schedule.start_date.isoformat())
        return {"status": "skipped", "reason": f"start_date {schedule.start_date} not yet reached"}

    r = _get_redis()
    claim_key, done_key = _slot_keys(user_id, schedule_name, scheduled_at, schedule.is_sub_daily)
    done_ttl = _slot_done_ttl(schedule)

    # done_key: set only after a successful order — permanent dedup guard for this slot.
    if r.exists(done_key):
        log.info("slot_done_skip", key=done_key)
        return {"status": "skipped", "reason": "buy already completed for this slot"}

    # claim_key: short-lived lock — one worker at a time
    if not r.set(claim_key, "1", nx=True, ex=SLOT_CLAIM_TTL):
        log.info("slot_claimed_skip", key=claim_key)
        return {"status": "skipped", "reason": "slot already claimed by another worker"}

    # Circuit breaker — fast-fail if this exchange is known to be down or user has issues
    if _circuit_is_open(user_id, exchange_conf.id):
        r.delete(claim_key)
        log.warning("circuit_open_skip", exchange=exchange_conf.id, user_id=user_id)
        _record_execution(
            user_id,
            schedule_name,
            exchange_conf.id,
            schedule,
            status="skipped",
            error="circuit open — exchange or user unavailable",
        )
        BUY_TOTAL.labels(exchange=exchange_conf.id, frequency_type=_frequency_type(schedule), status="skipped").inc()
        return {"status": "skipped", "reason": f"circuit open for {exchange_conf.id}"}

    order_submitted = False
    exchange_name = exchange_conf.id

    try:
        with BUY_DURATION_SECONDS.labels(exchange=exchange_conf.id).time():
            order, order_submitted = _execute_order(exchange_conf, schedule, log)

        log.info("order_placed", order_id=order.get("id"), pair=schedule.pair)
        _cb_record_success(user_id, exchange_conf.id)

        r.set(done_key, "1", ex=done_ttl)
        r.delete(claim_key)

        _record_execution(user_id, schedule_name, exchange_conf.id, schedule, status="success", order=order)
        BUY_TOTAL.labels(exchange=exchange_conf.id, frequency_type=_frequency_type(schedule), status="success").inc()

        return {"status": "success", "order_id": order.get("id")}

    except ccxt.RateLimitExceeded as exc:
        # User-level: this user's API key is hitting rate limit
        _cb_record_failure(user_id, exchange_conf.id, is_exchange_level=False)
        if not order_submitted:
            r.delete(claim_key)
        if self.request.retries < self.max_retries:
            countdown = min(300 * (2**self.request.retries), 600)
            log.warning("rate_limit_retrying", error=str(exc), attempt=self.request.retries, countdown=countdown)
            _record_execution(user_id, schedule_name, exchange_conf.id, schedule, status="retrying", error=str(exc))
            raise self.retry(exc=exc, countdown=countdown)
        else:
            log.error("rate_limit_max_retries", error=str(exc), attempts=self.request.retries + 1)
            _record_execution(
                user_id,
                schedule_name,
                exchange_conf.id,
                schedule,
                status="failed",
                error=f"Max retries exceeded (rate limited): {exc}",
            )
            _send_to_dlq(self, exchange_conf.id, str(exc), "rate_limit_max_retries")
            return {"status": "failed", "reason": "max retries exceeded (rate limited)"}

    except ccxt.AuthenticationError:
        # User-level: user's credentials are invalid
        _cb_record_failure(user_id, exchange_conf.id, is_exchange_level=False)
        r.delete(claim_key)
        log.error("authentication_failed", exchange=exchange_conf.id, user_id=user_id)
        _record_execution(
            user_id,
            schedule_name,
            exchange_conf.id,
            schedule,
            status="failed",
            error="Authentication failed — check API keys",
        )
        return {"status": "failed", "reason": "authentication error — check API keys"}

    except ccxt.InsufficientFunds as exc:
        # Insufficient funds is a balance problem, not an exchange/API issue.
        # Do NOT trip the circuit breaker — the exchange is healthy and the user's
        # credentials work. The buy is skipped; the next scheduled slot will try again.
        log.warning("insufficient_funds_skipped", error=str(exc), user_id=user_id)
        _record_execution(user_id, schedule_name, exchange_conf.id, schedule, status="skipped", error=str(exc))
        r.delete(claim_key)
        return {"status": "skipped", "reason": str(exc)}

    except (ccxt.NetworkError, ccxt.ExchangeNotAvailable) as exc:
        # Exchange-level: exchange is down or network issues
        _cb_record_failure(user_id, exchange_conf.id, is_exchange_level=True)
        if not order_submitted:
            r.delete(claim_key)
        if self.request.retries < self.max_retries:
            log.warning("transient_error_retrying", error=str(exc), attempt=self.request.retries)
            _record_execution(user_id, schedule_name, exchange_conf.id, schedule, status="retrying", error=str(exc))
            raise self.retry(exc=exc)
        else:
            log.error("max_retries_exceeded", error=str(exc), attempts=self.request.retries + 1)
            _record_execution(
                user_id,
                schedule_name,
                exchange_conf.id,
                schedule,
                status="failed",
                error=f"Max retries exceeded: {exc}",
            )
            _send_to_dlq(self, exchange_conf.id, str(exc), "transient_error_max_retries")
            return {"status": "failed", "reason": f"max retries exceeded: {exc}"}

    except (ccxt.ExchangeError, ccxt.BaseError) as exc:
        log.error("exchange_error", error=str(exc))
        _record_execution(user_id, schedule_name, exchange_conf.id, schedule, status="failed", error=str(exc))
        if not order_submitted:
            r.delete(claim_key)
        return {"status": "failed", "reason": str(exc)}

    except SoftTimeLimitExceeded:
        exchange_name = exchange_conf.id if exchange_conf else "unknown"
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
            _send_to_dlq(self, exchange_name, "SoftTimeLimitExceeded", "timeout_max_retries")
            return {"status": "failed", "reason": "task timed out (max retries reached)"}

    except Exception as exc:
        log.exception("unexpected_error", error=str(exc))
        _record_execution(
            user_id, schedule_name, exchange_conf.id, schedule, status="failed", error=f"Unexpected: {exc}"
        )
        if not order_submitted:
            r.delete(claim_key)
        if self.request.retries < self.max_retries:
            raise self.retry(exc=exc)
        _send_to_dlq(self, exchange_conf.id, str(exc), "unexpected_error_max_retries")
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
