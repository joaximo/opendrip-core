import time
from datetime import datetime, timezone

import ccxt
import structlog
from celery import Task
from celery.exceptions import SoftTimeLimitExceeded

from opendrip.config.models import AppConfig, ExchangeConfig, ScheduleConfig
from opendrip.config.settings import settings
from opendrip.crypto.client_order_id import find_order, make_client_order_id
from opendrip.crypto.exchange import create_exchange, create_public_exchange
from opendrip.crypto.order import place_market_buy, simulate_market_buy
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

import threading

# Per-user time-bucket index: {user_id: {(hour, minute): [schedule indices]}}.
# Built (or rebuilt) by _get_config() each time the adapter returns a config,
# and used by dispatch_schedules() for O(1) candidate lookup.
_config_lock = threading.RLock()
_config_index: dict[str, dict[tuple[int, int], list[int]]] = {}


def append_execution(record: dict) -> None:
    """Route an execution record to the registered HistoryWriter adapter.

    Defined here as a module-level function so that tests can continue to
    patch 'opendrip.scheduling.tasks.append_execution' without changes.
    """
    from opendrip.adapters import get_history_writer
    get_history_writer().append(record)

DLQ_QUEUE = "buys.dlq"

# Slot-based idempotency constants
SLOT_CLAIM_TTL = 180  # seconds — claim lock covers execution window + small delays
CIRCUIT_TIMEOUT = settings.circuit_breaker_timeout  # configurable via CIRCUIT_BREAKER_TIMEOUT env var
HALF_OPEN_TTL = 60  # seconds — probe lock in half-open state

ORDER_STATUS_UNKNOWN = "Order status unknown, check the exchange"

# Errors proving the exchange refused the order, so the slot may be tried again.
# Deliberately narrow: ccxt files some "outcome unknown" replies under other
# ExchangeError classes (e.g. KuCoin 408000 "Network timeout" is a BadRequest).
_DEFINITE_REJECTIONS = (
    ccxt.InsufficientFunds,
    ccxt.AuthenticationError,
    ccxt.InvalidOrder,
    ccxt.RateLimitExceeded,
    ccxt.InvalidNonce,
)
# Exceptions to the above: the order may well exist. Duplicate IDs and Bybit's
# "Order creation timeout" are plain InvalidOrder in ccxt, so the message is checked too.
_NOT_REJECTIONS = (ccxt.OrderNotFound, ccxt.OrderNotCached, ccxt.DuplicateOrderId)
_NOT_REJECTION_TEXTS = ("duplicate", "already exist", "timeout", "timed out")


class OrderStatusUnknownError(Exception):
    """The order was sent but its outcome is unknown. Never retry: it may have been filled."""


class SlotAlreadySubmittedError(Exception):
    """Another attempt already submitted this slot. This one sent nothing."""


def _is_definite_rejection(exc: Exception) -> bool:
    """Return True only if exc proves that the exchange did not accept the order."""
    if not isinstance(exc, _DEFINITE_REJECTIONS) or isinstance(exc, _NOT_REJECTIONS):
        return False
    message = str(exc).lower()
    return not any(text in message for text in _NOT_REJECTION_TEXTS)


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


def _submit_key(done_key: str) -> str:
    """Return the key marking that an order was sent for this slot.

    Set right before sending and removed only on a definite rejection. Present
    without done_key, it means the outcome is unknown: the slot must not buy again.
    """
    return done_key.removesuffix(":done") + ":submitting"


def _slot_submit_ttl(schedule) -> int:
    """Return the TTL (seconds) for the submitting marker: done_key's, but at least a day.

    An hourly done_key lives 1h, which is also when Redis redelivers the unacked
    task of a dead worker (Celery's default visibility timeout).
    """
    return max(_slot_done_ttl(schedule), 86400)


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


def _open_exchange(exchange_conf: ExchangeConfig) -> ccxt.Exchange:
    """Return an authenticated exchange client for this config."""
    return create_exchange(
        exchange_conf.id,
        exchange_conf.api_key,
        exchange_conf.api_secret,
        passphrase=exchange_conf.passphrase,
    )


def _find_sent_order(exchange: ccxt.Exchange, schedule: ScheduleConfig, client_order_id: str) -> dict | None:
    """Look up an order that may have been sent. Returns None if its outcome stays unknown.

    Raises ccxt.InvalidOrder if the order exists but ended without buying anything.
    """
    try:
        order = find_order(exchange, schedule.pair, client_order_id)
    except Exception:  # includes SoftTimeLimitExceeded: a failed lookup must not trigger a retry
        logger.exception("order_lookup_error", exchange=exchange.id, client_order_id=client_order_id)
        return None
    if order is None:
        return None
    logger.info("order_recovered", order_id=order.get("id"), status=order.get("status"))
    if order.get("status") in ("canceled", "rejected", "expired") and order.get("filled") == 0:
        raise ccxt.InvalidOrder(f"Order {order.get('id')} was {order['status']} by the exchange without being filled")
    return order


def _recover_order(exchange_conf: ExchangeConfig, schedule: ScheduleConfig, client_order_id: str) -> dict:
    """Return the order an earlier attempt sent for this slot. Never places one.

    Raises SlotAlreadySubmittedError if the order cannot be found.
    """
    try:
        exchange = _open_exchange(exchange_conf)
    except Exception as exc:
        logger.exception("order_recovery_failed", exchange=exchange_conf.id)
        raise SlotAlreadySubmittedError from exc
    order = _find_sent_order(exchange, schedule, client_order_id)
    if order is None:
        raise SlotAlreadySubmittedError
    return order


def _execute_order(
    exchange_conf: ExchangeConfig, schedule: ScheduleConfig, r, submit_key: str, client_order_id: str
) -> dict:
    """Place the order and return the ccxt order dict.

    Raises OrderStatusUnknownError if the order may exist on the exchange, and
    SlotAlreadySubmittedError if another attempt already sent it. After any other
    exception nothing was bought, so the caller may handle it as a normal failure.
    """
    if settings.dry_run:
        # This client has no API keys, so it could not place an order even by mistake.
        return simulate_market_buy(create_public_exchange(exchange_conf.id), schedule.pair, schedule.amount)

    exchange = _open_exchange(exchange_conf)

    symbol_info = exchange.markets.get(schedule.pair)
    if symbol_info is None:
        raise ValueError(f"Trading pair '{schedule.pair}' not available on {exchange.id}")

    min_cost = symbol_info.get("limits", {}).get("cost", {}).get("min")
    if min_cost and schedule.amount < min_cost:
        raise ValueError(f"Amount {schedule.amount} below {exchange.id} minimum {min_cost} for {schedule.pair}")

    submitting = False

    def mark_submitting() -> None:
        nonlocal submitting
        # NX: if this worker stalled past its claim TTL, another may have sent the order.
        if not r.set(submit_key, "1", nx=True, ex=_slot_submit_ttl(schedule)):
            raise SlotAlreadySubmittedError
        submitting = True

    try:
        return place_market_buy(
            exchange,
            schedule.pair,
            schedule.amount,
            max_slippage_percent=settings.max_slippage_percent,
            before_submit=mark_submitting,
            client_order_id=client_order_id,
        )
    except Exception as exc:  # includes SoftTimeLimitExceeded
        if not submitting:
            raise
        if _is_definite_rejection(exc):
            r.delete(submit_key)
            raise
        logger.warning("order_response_lost", exchange=exchange.id, error=f"{type(exc).__name__}: {exc}")
        order = _find_sent_order(exchange, schedule, client_order_id)
        if order is not None:
            return order
        raise OrderStatusUnknownError(f"{type(exc).__name__}: {exc}") from exc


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


def _get_config(user_id: str | None = None) -> AppConfig:
    """Load config via the registered ConfigProvider adapter.

    Delegates caching, hot-reload, and error handling to the adapter.
    FileConfigProvider (the self-hosted default) contains the mtime-based
    file-watch logic that previously lived here.

    After loading, the per-user time-bucket index is rebuilt if needed so
    dispatch_schedules() can do O(1) candidate lookups.
    """
    from opendrip.adapters import get_config_provider
    uid = user_id or settings.user_id
    config = get_config_provider().load(uid)
    with _config_lock:
        _config_index[uid] = _build_time_index(config)
    return config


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

    Asks the ActiveUserSource adapter for the users that have schedules due
    this minute, then enqueues execute_buy for each matching schedule.

    Self-hosted: ActiveUserSource returns [settings.user_id] — the loop runs
    once and behaviour is identical to the previous single-user implementation.
    SaaS: ActiveUserSource returns all users with schedules due this tick.
    Each user is isolated: a failure loading one user's config does not
    prevent other users from being dispatched.
    """
    from opendrip.adapters import get_user_source
    from opendrip.scheduling.beat import should_fire

    # Use Beat's intended ETA as the reference time, not the wall clock.
    # If the dispatcher sits in the queue under load and executes late, wall
    # clock time would point to the wrong minute and should_fire() would miss
    # every schedule that was due. self.request.eta is the time Beat planned
    # for this tick; fall back to now() only when called outside of Beat.
    now = self.request.eta or datetime.now(timezone.utc)

    # If eta is stale (>60s in the past), fall back to wall clock to avoid
    # evaluating schedules against a minute that has already passed.
    if self.request.eta is not None:
        drift = (now - datetime.now(timezone.utc)).total_seconds()
        if drift < -60:
            now = datetime.now(timezone.utc)

    DISPATCH_TOTAL.inc()
    scheduled_at = now.isoformat()
    minute_key = now.strftime("%Y-%m-%dT%H:%M")
    r = _get_redis()

    user_ids = get_user_source().get_active_users(now.hour, now.minute)
    all_dispatched: dict[str, list[str]] = {}

    for user_id in user_ids:
        try:
            config = _get_config(user_id)
        except Exception:
            logger.exception("dispatcher_config_error", user_id=user_id)
            continue

        # Distributed dispatch lock: prevent overlapping ticks from enqueuing
        # duplicate tasks for the same user in the same minute.
        dispatch_lock = f"dispatch:{user_id}:{minute_key}"
        if not r.set(dispatch_lock, "1", nx=True, ex=DISPATCH_LOCK_TTL):
            logger.info("dispatch_lock_skip", user_id=user_id, minute=minute_key)
            continue

        exchanges_by_id = {ec.id: ec for ec in config.exchanges}

        # Use time-bucket index for O(1) candidate lookup. Index is keyed by
        # user_id and populated by _get_config(). Fall back to full scan if
        # the index is missing (e.g. first call before index is built).
        user_index = _config_index.get(user_id, {})
        candidate_indices = user_index.get((now.hour, now.minute)) or list(range(len(config.schedules)))

        dispatched: list[str] = []
        for idx in candidate_indices:
            schedule = config.schedules[idx]
            schedule_key = schedule.key
            try:
                if should_fire(schedule, now, config.buy_time):
                    exchange_conf = exchanges_by_id.get(schedule.exchange_id)
                    if exchange_conf is None:
                        logger.error(
                            "dispatcher_exchange_not_found",
                            user_id=user_id,
                            schedule=schedule_key,
                            exchange=schedule.exchange_id,
                        )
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
                logger.exception("dispatcher_schedule_error", user_id=user_id, schedule=schedule_key)
                continue

        logger.info("dispatcher_tick", user_id=user_id, dispatched=dispatched, count=len(dispatched))
        all_dispatched[user_id] = dispatched

    return {"dispatched": all_dispatched}


def _skip_submitted_slot(
    task: Task, user_id: str, schedule_name: str, exchange_name: str, schedule, r, done_key: str
) -> dict:
    """Finish, without buying, a run whose slot was already submitted by another attempt."""
    if r.exists(done_key):
        return {"status": "skipped", "reason": "buy already completed for this slot"}
    error = f"{ORDER_STATUS_UNKNOWN}: an earlier attempt may have sent the order and its result was not saved"
    _record_execution(user_id, schedule_name, exchange_name, schedule, status="failed", error=error)
    _send_to_dlq(task, exchange_name, error, "order_status_unknown")
    return {"status": "failed", "reason": error}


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

    Missing a buy is better than buying twice: once an order may have been sent,
    the slot is never retried unless the exchange definitely rejected it.
    """
    log = logger.bind(user_id=user_id, schedule=schedule_name, task_id=self.request.id)
    log.info("execute_buy_started")

    config = _get_config(user_id)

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
    if settings.dry_run:
        # A simulated buy must not mark the real slot as bought: going live the same day has to work.
        claim_key, done_key = f"dry-run:{claim_key}", f"dry-run:{done_key}"

    # done_key: set only after a successful order — permanent dedup guard for this slot.
    if r.exists(done_key):
        log.info("slot_done_skip", key=done_key)
        return {"status": "skipped", "reason": "buy already completed for this slot"}

    # claim_key: short-lived lock — one worker at a time
    if not r.set(claim_key, "1", nx=True, ex=SLOT_CLAIM_TTL):
        log.info("slot_claimed_skip", key=claim_key)
        return {"status": "skipped", "reason": "slot already claimed by another worker"}

    # submit_key: an order may already have been sent for this slot. Checked while holding
    # the claim. If so, this run only finds out what happened to it.
    submit_key = _submit_key(done_key)
    client_order_id = make_client_order_id(done_key)
    already_submitted = bool(r.exists(submit_key))
    if already_submitted and r.exists(done_key):  # completed since the first check
        r.delete(claim_key)
        return {"status": "skipped", "reason": "buy already completed for this slot"}

    # Circuit breaker — fast-fail if this exchange is known to be down or user has issues
    if not already_submitted and _circuit_is_open(user_id, exchange_conf.id):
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

    try:
        with BUY_DURATION_SECONDS.labels(exchange=exchange_conf.id).time():
            if already_submitted:
                order = _recover_order(exchange_conf, schedule, client_order_id)
            else:
                order = _execute_order(exchange_conf, schedule, r, submit_key, client_order_id)

    except SlotAlreadySubmittedError:
        log.error("slot_already_submitted", key=submit_key)
        return _skip_submitted_slot(self, user_id, schedule_name, exchange_conf.id, schedule, r, done_key)

    except OrderStatusUnknownError as exc:
        # The order may have been filled. Keep submit_key and do not retry.
        error = f"{ORDER_STATUS_UNKNOWN}: {exc}"
        log.error("order_status_unknown", error=str(exc), exchange=exchange_conf.id)
        _record_execution(user_id, schedule_name, exchange_conf.id, schedule, status="failed", error=error)
        _send_to_dlq(self, exchange_conf.id, str(exc), "order_status_unknown")
        if _is_exchange_level_error(exc.__cause__):
            _cb_record_failure(user_id, exchange_conf.id, is_exchange_level=True)
        return {"status": "failed", "reason": error}

    # In the handlers below nothing was bought: the order was never sent, or definitely refused.

    except ccxt.RateLimitExceeded as exc:
        # User-level: this user's API key is hitting rate limit
        _cb_record_failure(user_id, exchange_conf.id, is_exchange_level=False)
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
        r.delete(claim_key)
        return {"status": "failed", "reason": str(exc)}

    except SoftTimeLimitExceeded:
        # The exchange or Redis was slow during setup; the buy itself was never attempted.
        log.error("task_soft_timeout", limit_seconds=90, exchange=exchange_conf.id)
        r.delete(claim_key)
        if self.request.retries < self.max_retries:
            _record_execution(
                user_id,
                schedule_name,
                exchange_conf.id,
                schedule,
                status="retrying",
                error="Task timed out after 90s (before order submission)",
            )
            raise self.retry(exc=SoftTimeLimitExceeded(), countdown=60)
        _record_execution(
            user_id,
            schedule_name,
            exchange_conf.id,
            schedule,
            status="failed",
            error="Task timed out after 90s (max retries reached)",
        )
        _send_to_dlq(self, exchange_conf.id, "SoftTimeLimitExceeded", "timeout_max_retries")
        return {"status": "failed", "reason": "task timed out (max retries reached)"}

    except Exception as exc:
        log.exception("unexpected_error", error=str(exc))
        _record_execution(
            user_id, schedule_name, exchange_conf.id, schedule, status="failed", error=f"Unexpected: {exc}"
        )
        r.delete(claim_key)
        if self.request.retries < self.max_retries:
            raise self.retry(exc=exc)
        _send_to_dlq(self, exchange_conf.id, str(exc), "unexpected_error_max_retries")
        return {"status": "failed", "reason": str(exc)}

    # The order exists. Redis errors or a late soft timeout must not hide it from history;
    # if done_key could not be saved, submit_key still blocks a second buy.
    # A simulated buy gets its own status, so nothing that counts successful buys includes it.
    status = "simulated" if settings.dry_run else "success"
    log.info("order_simulated" if settings.dry_run else "order_placed", order_id=order.get("id"), pair=schedule.pair)
    try:
        r.set(done_key, "1", ex=done_ttl)
        r.delete(claim_key)
        _cb_record_success(user_id, exchange_conf.id)
    except Exception:
        log.exception("post_order_bookkeeping_failed", order_id=order.get("id"))

    _record_execution(
        user_id, schedule_name, exchange_conf.id, schedule,
        status=status, order=order, scheduled_at=scheduled_at,
        # A recovered order was filled when it was sent, not now.
        executed_at=order.get("datetime") if already_submitted else None,
    )
    BUY_TOTAL.labels(exchange=exchange_conf.id, frequency_type=_frequency_type(schedule), status=status).inc()

    return {"status": status, "order_id": order.get("id")}


# A drip is considered "on time" when it fires within this window of its
# scheduled instant. Read by web /api/analytics to drive the Drip Streak card.
ON_TIME_WINDOW_SECONDS = 300


def _compute_was_on_time(status: str, scheduled_at: str | None, executed_at_iso: str) -> bool:
    """True iff a successful execution fired within ON_TIME_WINDOW_SECONDS of its slot.

    Non-success statuses (failed/skipped/retrying) are always False — only
    successful fills can count toward a streak.
    """
    if status != "success" or not scheduled_at:
        return False
    try:
        sched_dt = datetime.fromisoformat(scheduled_at)
        exec_dt = datetime.fromisoformat(executed_at_iso)
        if sched_dt.tzinfo is None:
            sched_dt = sched_dt.replace(tzinfo=timezone.utc)
        if exec_dt.tzinfo is None:
            exec_dt = exec_dt.replace(tzinfo=timezone.utc)
        return abs((exec_dt - sched_dt).total_seconds()) <= ON_TIME_WINDOW_SECONDS
    except Exception:
        return False


def _record_execution(
    user_id, schedule_name, exchange_name, schedule, status, error=None, order=None,
    executed_at=None, scheduled_at=None,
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

        executed_at_iso = executed_at or datetime.now(timezone.utc).isoformat()

        record = {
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
            "executed_at": executed_at_iso,
            "was_on_time": _compute_was_on_time(status, scheduled_at, executed_at_iso),
        }
        if settings.dry_run:
            record["dry_run"] = True
        append_execution(record)
    except Exception:
        logger.exception("record_execution_failed", schedule=schedule_name, status=status)
        HISTORY_WRITE_FAILED.inc()
