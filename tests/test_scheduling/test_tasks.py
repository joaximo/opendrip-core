from datetime import date, datetime, timezone
from unittest.mock import MagicMock, call, patch

import ccxt
import pytest
from celery.exceptions import SoftTimeLimitExceeded

from opendrip.config.models import AppConfig, ExchangeConfig, ScheduleConfig


SCHEDULE_KEY = "binance:BTC-USDT:1:days"


@pytest.fixture
def app_config():
    return AppConfig(
        uuid="default",
        buy_time="09:00",
        exchanges=[ExchangeConfig(id="binance", api_key="key", api_secret="secret")],
        schedules=[ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=1, unit="days")],
    )


@pytest.fixture
def successful_order():
    return {
        "id": "order-123",
        "filled": 0.0012,
        "average": 42000.0,
        "cost": 50.4,
        "fee": {"cost": 0.05, "currency": "USDT"},
        "status": "closed",
    }


@pytest.fixture(autouse=True)
def mock_redis():
    """Mock Redis for slot key checks — allows execution by default.

    exists() returns 0 (done_key absent — slot not yet completed).
    set() returns True (claim_key acquired successfully).
    """
    mock_r = MagicMock()
    mock_r.exists.return_value = 0  # done_key absent → proceed
    mock_r.set.return_value = True  # claim acquired
    mock_r.get.return_value = None
    mock_r.delete.return_value = 1
    with patch("opendrip.scheduling.tasks._get_redis", return_value=mock_r):
        yield mock_r


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_execute_buy_success(
    mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange, successful_order
):
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "success"
    assert result["order_id"] == "order-123"
    mock_append.assert_called_once()


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.append_execution")
def test_execute_buy_schedule_not_found(mock_append, mock_config, app_config):
    mock_config.return_value = app_config

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(args=["default", "nonexistent", "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "skipped"
    mock_append.assert_called_once()


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_execute_buy_auth_error(mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange, mock_redis):
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.side_effect = ccxt.AuthenticationError("Invalid API key")

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "failed"
    assert "authentication" in result["reason"]
    mock_redis.delete.assert_called_once()


@patch("opendrip.scheduling.tasks._get_config")
def test_execute_buy_before_start_date(mock_config):
    """Schedule with a future start_date should be skipped."""
    config = AppConfig(
        uuid="default",
        buy_time="09:00",
        exchanges=[ExchangeConfig(id="binance", api_key="key", api_secret="secret")],
        schedules=[
            ScheduleConfig(
                exchange_id="binance", pair="BTC/USDT", amount=50.0, every=1, unit="days", start_date=date(2099, 1, 1)
            )
        ],
    )
    mock_config.return_value = config

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "skipped"
    assert "start_date" in result["reason"]


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_execute_buy_on_start_date(mock_append, mock_buy, mock_create, mock_config, mock_exchange, successful_order):
    """Schedule with start_date equal to today should execute normally."""
    today = datetime.now(timezone.utc).date()
    config = AppConfig(
        uuid="default",
        buy_time="09:00",
        exchanges=[ExchangeConfig(id="binance", api_key="key", api_secret="secret")],
        schedules=[
            ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=1, unit="days", start_date=today)
        ],
    )
    mock_config.return_value = config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "success"
    assert result["order_id"] == "order-123"


# ── slot key: two-key idempotency design ─────────────────────────────────────


@patch("opendrip.scheduling.tasks._get_config")
def test_done_key_skips_regardless_of_claim(mock_config, app_config, mock_redis):
    """If done_key exists, the task skips immediately — buy already happened for this slot."""
    mock_config.return_value = app_config
    mock_redis.exists.return_value = 1  # done_key present

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "skipped"
    assert "already completed" in result["reason"]
    mock_redis.set.assert_not_called()  # claim was never attempted


@patch("opendrip.scheduling.tasks._get_config")
def test_claim_key_skips_concurrent_duplicate(mock_config, app_config, mock_redis):
    """If claim_key is held by another worker, skip — concurrency guard."""
    mock_config.return_value = app_config
    mock_redis.exists.return_value = 0  # done_key absent
    mock_redis.set.return_value = False  # claim NX fails → another worker holds it

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "skipped"
    assert "claimed" in result["reason"]


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_success_sets_done_key_and_releases_claim(
    mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange, successful_order, mock_redis
):
    """On success: done_key is SET (dedup guard) and claim_key is deleted."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy

    execute_buy.apply(args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()

    # done_key SET with correct TTL
    set_calls = mock_redis.set.call_args_list
    done_set = next((c for c in set_calls if not c.kwargs.get("nx")), None)
    assert done_set is not None, "done_key was never set"
    assert done_set.kwargs.get("ex") == 86400  # every=1 day → 86400s

    # claim_key deleted (CB success also deletes circuit breaker keys)
    assert mock_redis.delete.call_count >= 1


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_failure_releases_claim_so_retry_can_proceed(
    mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange, mock_redis
):
    """On transient failure before submission, at max retries: claim_key is deleted so a future attempt is not blocked."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.side_effect = ccxt.NetworkError("connection timeout")

    # CB record_failure uses eval Lua script — mock it to return 0 (no half-open)
    mock_redis.eval.return_value = 0
    # Pipeline for incrementing failure counter
    pipe_mock = MagicMock()
    pipe_mock.execute.return_value = [1, True]
    mock_redis.pipeline.return_value = pipe_mock

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(
        args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"],
        retries=3,
    ).get()

    assert result["status"] == "failed"
    assert mock_redis.delete.call_count >= 1  # claim released


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_retry_reacquires_claim_independently(
    mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange, successful_order, mock_redis
):
    """A retry task (new Celery task ID) passes through correctly because it re-acquires
    the claim key independently — no task ID comparison required."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    # Simulate: done_key absent (no prior success), claim acquired by this attempt
    mock_redis.exists.return_value = 0
    mock_redis.set.return_value = True

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "success"


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_slot_keys_are_namespaced_by_user(
    mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange, successful_order, mock_redis
):
    """Two users with the same schedule name must not share Redis slot keys."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    set_keys = []

    def capture_set(key, *args, **kwargs):
        set_keys.append(key)
        return True

    mock_redis.set.side_effect = capture_set

    from opendrip.scheduling.tasks import execute_buy

    execute_buy.apply(args=["user-alice", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()
    execute_buy.apply(args=["user-bob", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()

    claim_keys = [k for k in set_keys if k.endswith(":claim")]
    assert len(claim_keys) == 2
    assert "user-alice" in claim_keys[0]
    assert "user-bob" in claim_keys[1]
    assert claim_keys[0] != claim_keys[1]


# ── done_key TTL by schedule type ────────────────────────────────────────────


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_done_key_ttl_for_hourly_schedule(
    mock_append, mock_buy, mock_create, mock_config, mock_exchange, successful_order, mock_redis
):
    """done_key TTL for unit=hours should be every * 3600."""
    config = AppConfig(
        uuid="default",
        buy_time="09:00",
        exchanges=[ExchangeConfig(id="binance", api_key="key", api_secret="secret")],
        schedules=[ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=4, unit="hours")],
    )
    mock_config.return_value = config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy

    execute_buy.apply(args=["default", "binance:BTC-USDT:4:hours", "2024-01-01T09:00:00+00:00"]).get()

    set_calls = mock_redis.set.call_args_list
    done_set = next((c for c in set_calls if not c.kwargs.get("nx")), None)
    assert done_set is not None
    assert done_set.kwargs.get("ex") == 4 * 3600


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_done_key_ttl_for_weekly_schedule(
    mock_append, mock_buy, mock_create, mock_config, mock_exchange, successful_order, mock_redis
):
    """done_key TTL for unit=weeks, every=2 should be 2 * 7 * 86400."""
    config = AppConfig(
        uuid="default",
        buy_time="09:00",
        exchanges=[ExchangeConfig(id="binance", api_key="key", api_secret="secret")],
        schedules=[
            ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=2, unit="weeks", day_of_week=0)
        ],
    )
    mock_config.return_value = config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy

    execute_buy.apply(args=["default", "binance:BTC-USDT:2:weeks", "2024-01-01T09:00:00+00:00"]).get()

    set_calls = mock_redis.set.call_args_list
    done_set = next((c for c in set_calls if not c.kwargs.get("nx")), None)
    assert done_set is not None
    assert done_set.kwargs.get("ex") == 2 * 7 * 86400


# ── max retries ───────────────────────────────────────────────────────────────


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_max_retries_exceeded_records_failure(
    mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange, mock_redis
):
    """After max retries, task should return failed with history recorded."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.side_effect = ccxt.NetworkError("connection timeout")

    # CB record_failure uses eval Lua script — mock it to return 0 (no half-open)
    mock_redis.eval.return_value = 0
    # Pipeline for incrementing failure counter
    pipe_mock = MagicMock()
    pipe_mock.execute.return_value = [1, True]
    mock_redis.pipeline.return_value = pipe_mock

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(
        args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"],
        retries=3,
    ).get()

    assert result["status"] == "failed"
    assert "max retries exceeded" in result["reason"]
    assert mock_append.call_count >= 1
    assert mock_redis.delete.call_count >= 1


# ── history ───────────────────────────────────────────────────────────────────


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_execute_buy_history_includes_user_id(
    mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange, successful_order
):
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy

    execute_buy.apply(args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()

    record = mock_append.call_args[0][0]
    assert record["user_id"] == "default"


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_record_execution_with_missing_cost(mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange):
    """Order without 'cost' field should not cause ZeroDivisionError."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = {
        "id": "order-456",
        "filled": 0.0012,
        "average": 42000.0,
        "fee": {"cost": 0.05, "currency": "USDT"},
        "status": "closed",
    }

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "success"
    mock_append.assert_called_once()
    record = mock_append.call_args[0][0]
    assert record["fee_percentage"] is None


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_record_execution_with_zero_cost(mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange):
    """Order with cost=0 should not cause ZeroDivisionError."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = {
        "id": "order-789",
        "filled": 0.0012,
        "average": 42000.0,
        "cost": 0,
        "fee": {"cost": 0.05, "currency": "USDT"},
        "status": "closed",
    }

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "success"
    record = mock_append.call_args[0][0]
    assert record["fee_percentage"] is None


# ── dispatch_schedules ───────────────────────────────────────────────────────


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.execute_buy")
def test_dispatch_schedules_enqueues_matching(mock_execute_buy, mock_config, app_config):
    fire_time = datetime(2024, 1, 1, 9, 0, tzinfo=timezone.utc)
    mock_config.return_value = app_config

    from opendrip.scheduling.tasks import dispatch_schedules

    with patch("opendrip.scheduling.tasks.datetime") as mock_dt:
        mock_dt.now.return_value = fire_time
        result = dispatch_schedules.apply().get()

    assert result["dispatched"]["default"] == [SCHEDULE_KEY]
    mock_execute_buy.apply_async.assert_called_once_with(
        args=["default", SCHEDULE_KEY, fire_time.isoformat()],
        queue="buys.binance",
    )


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.execute_buy")
def test_dispatch_schedules_skips_non_matching(mock_execute_buy, mock_config, app_config):
    wrong_time = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
    mock_config.return_value = app_config

    from opendrip.scheduling.tasks import dispatch_schedules

    with patch("opendrip.scheduling.tasks.datetime") as mock_dt:
        mock_dt.now.return_value = wrong_time
        result = dispatch_schedules.apply().get()

    assert result["dispatched"].get("default", []) == []
    mock_execute_buy.apply_async.assert_not_called()


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.execute_buy")
def test_dispatch_schedules_multiple_fire(mock_execute_buy, mock_config):
    config = AppConfig(
        uuid="default",
        buy_time="09:00",
        exchanges=[ExchangeConfig(id="binance", api_key="k", api_secret="s")],
        schedules=[
            ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=1, unit="days"),
            ScheduleConfig(exchange_id="binance", pair="ETH/USDT", amount=25.0, every=1, unit="days"),
            ScheduleConfig(exchange_id="binance", pair="SOL/USDT", amount=10.0, every=1, unit="days"),
        ],
    )
    mock_config.return_value = config
    fire_time = datetime(2024, 1, 1, 9, 0, tzinfo=timezone.utc)

    from opendrip.scheduling.tasks import dispatch_schedules

    with patch("opendrip.scheduling.tasks.datetime") as mock_dt:
        mock_dt.now.return_value = fire_time
        result = dispatch_schedules.apply().get()

    assert set(result["dispatched"]["default"]) == {
        "binance:BTC-USDT:1:days",
        "binance:ETH-USDT:1:days",
        "binance:SOL-USDT:1:days",
    }
    assert mock_execute_buy.apply_async.call_count == 3


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.execute_buy")
def test_dispatch_schedules_empty_config(mock_execute_buy, mock_config):
    mock_config.return_value = AppConfig(uuid="default", buy_time="09:00", exchanges=[], schedules=[])

    from opendrip.scheduling.tasks import dispatch_schedules

    result = dispatch_schedules.apply().get()

    assert result["dispatched"].get("default", []) == []
    mock_execute_buy.apply_async.assert_not_called()


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.execute_buy")
def test_dispatch_uses_eta_not_wall_clock(mock_execute_buy, mock_config, app_config):
    """Dispatcher must use self.request.eta (Beat's intended time) rather than
    wall clock. This prevents missing buys when the task executes late."""
    eta_time = datetime(2024, 1, 1, 9, 0, tzinfo=timezone.utc)  # correct minute
    wall_time = datetime(2024, 1, 1, 9, 1, tzinfo=timezone.utc)  # 1 minute late
    mock_config.return_value = app_config

    import opendrip.scheduling.tasks as tasks_mod

    # Get the underlying task function (bypasses Celery proxy)
    # The __func__ of the bound run method is the actual function
    task_func = tasks_mod.dispatch_schedules._get_current_object().run.__func__

    # Patch datetime.now to return the late wall time; ETA is the correct time.
    with patch("opendrip.scheduling.tasks.datetime") as mock_dt:
        mock_dt.now.return_value = wall_time
        mock_dt.fromisoformat = datetime.fromisoformat
        # Create a mock task instance with ETA set
        mock_self = MagicMock()
        mock_self.request.eta = eta_time
        result = task_func(mock_self)

    # Should have fired based on eta (09:00), not wall clock (09:01)
    assert result["dispatched"]["default"] == [SCHEDULE_KEY]
    mock_execute_buy.apply_async.assert_called_once()


# ── circuit breaker ─────────────────────────────────────────────────────────


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.append_execution")
def test_circuit_open_fast_fails(mock_append, mock_create, mock_config, app_config, mock_redis):
    """OPEN state: task fast-fails without calling create_exchange."""
    mock_config.return_value = app_config
    mock_redis.exists.side_effect = lambda key: 1 if "opened" in key else 0

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "skipped"
    assert "circuit open" in result["reason"]
    mock_create.assert_not_called()


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_circuit_half_open_elects_one_probe(
    mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange, successful_order, mock_redis
):
    """HALF-OPEN state: first task becomes probe (allowed through), second fast-fails."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.config.settings import settings

    # :opened absent, exchange :failures at threshold → half-open recovery window.
    # User-level :failures absent → user circuit is clean.
    mock_redis.exists.side_effect = lambda key: 0  # no :opened keys

    def get_side_effect(key):
        if "exchange" in key and "failures" in key:
            # Return failure count at threshold to trigger half-open probe
            return str(settings.circuit_breaker_exchange_threshold)
        return None  # user failures absent → user circuit closed

    mock_redis.get.side_effect = get_side_effect

    # First call: SET NX on exchange cb:half-open succeeds → probe elected
    mock_redis.set.side_effect = lambda *a, **kw: True

    from opendrip.scheduling.tasks import _circuit_is_open

    assert _circuit_is_open("user1", "binance") is False  # probe elected

    # Second task: SET NX on exchange cb:half-open fails → non-probe fast-fails
    mock_redis.set.side_effect = lambda *a, **kw: False
    assert _circuit_is_open("user1", "binance") is True  # non-probe fast-fails


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_circuit_probe_success_clears_all_keys(
    mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange, successful_order, mock_redis
):
    """Probe success: all CB keys are deleted for both exchange and user level."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import _cb_record_success

    _cb_record_success("user1", "binance")

    deleted_keys = mock_redis.delete.call_args[0]
    assert "cb:exchange:binance:failures" in deleted_keys
    assert "cb:exchange:binance:opened" in deleted_keys
    assert "cb:exchange:binance:half-open" in deleted_keys
    assert "cb:user:user1:binance:failures" in deleted_keys
    assert "cb:user:user1:binance:opened" in deleted_keys
    assert "cb:user:user1:binance:half-open" in deleted_keys


def test_circuit_probe_failure_reopens(mock_redis):
    """Probe failure: Lua eval returns 1 (half-open was present → re-opened)."""

    def eval_side_effect(script, numkeys, *args):
        opened_key = args[1]
        mock_redis.set(opened_key, args[2], ex=int(args[3]))
        return 1

    mock_redis.eval.side_effect = eval_side_effect

    from opendrip.scheduling.tasks import _cb_record_failure

    _cb_record_failure("user1", "binance", is_exchange_level=False)

    mock_redis.eval.assert_called_once()


def test_circuit_normal_failure_increments_counter(mock_redis):
    """Normal CLOSED-state failure: Lua eval returns 0, pipeline increments counter."""
    mock_redis.eval.return_value = 0
    pipe_mock = MagicMock()
    pipe_mock.execute.return_value = [2, True]
    mock_redis.pipeline.return_value = pipe_mock

    from opendrip.scheduling.tasks import _cb_record_failure

    _cb_record_failure("user1", "binance", is_exchange_level=False)

    pipe_mock.incr.assert_called_once_with("cb:user:user1:binance:failures")
    mock_redis.set.assert_not_called()


def test_circuit_opens_at_threshold(mock_redis):
    """Failure counter reaching threshold opens the circuit."""
    mock_redis.eval.return_value = 0
    pipe_mock = MagicMock()
    pipe_mock.execute.return_value = [7, True]  # count == user threshold
    mock_redis.pipeline.return_value = pipe_mock

    from opendrip.scheduling.tasks import _cb_record_failure

    _cb_record_failure("user1", "binance", is_exchange_level=False)

    open_call = next(
        c for c in mock_redis.set.call_args_list if len(c.args) > 0 and "cb:user:user1:binance:opened" in c.args
    )
    assert open_call.kwargs.get("ex") == 300


# ── ambiguous submissions: never buy twice ───────────────────────────────────
#
# These run the real place_market_buy() against a mock exchange and a Redis fake
# that keeps state between runs. Celery's eager mode runs self.retry() inline, so
# a single apply() already covers "fail, then retry".

SCHEDULED_AT = "2024-01-01T09:00:00+00:00"
SLOT = f"slot:default:{SCHEDULE_KEY}:2024-01-01"


class FakeRedis:
    """The subset of Redis used by execute_buy, keeping state between runs."""

    def __init__(self):
        self.data = {}
        self.ttl = {}

    def exists(self, key):
        return int(key in self.data)

    def get(self, key):
        return self.data.get(key)

    def set(self, key, value, nx=False, ex=None):
        if nx and key in self.data:
            return None
        self.data[key] = value
        self.ttl[key] = ex
        return True

    def delete(self, *keys):
        return sum(self.data.pop(key, None) is not None for key in keys)

    def eval(self, *args):
        return 0  # circuit breaker probe script: not in half-open state

    def pipeline(self):
        pipe = MagicMock()
        pipe.execute.return_value = [1, True]
        return pipe


@pytest.fixture
def slot_env(app_config, mock_exchange):
    """Run execute_buy with only the exchange, Redis, config and history replaced."""
    env = MagicMock()
    env.redis = FakeRedis()
    env.exchange = mock_exchange
    env.create_order = mock_exchange.create_market_buy_order_with_cost
    env.order = env.create_order.return_value

    def run():
        from opendrip.scheduling.tasks import execute_buy

        return execute_buy.apply(args=["default", SCHEDULE_KEY, SCHEDULED_AT]).get()

    env.run = run
    mock_exchange.fetch_order.side_effect = ccxt.OrderNotFound("not found")  # lookups are inconclusive by default
    with (
        patch("opendrip.crypto.client_order_id.time.sleep"),
        patch("opendrip.scheduling.tasks._get_redis", return_value=env.redis),
        patch("opendrip.scheduling.tasks._get_config", return_value=app_config),
        patch("opendrip.scheduling.tasks.create_exchange", return_value=mock_exchange) as env.create_exchange,
        patch("opendrip.scheduling.tasks.append_execution") as append,
    ):
        env.history = lambda: [c.args[0] for c in append.call_args_list]
        yield env


@pytest.mark.parametrize(
    "error",
    [
        ccxt.RequestTimeout("read timed out"),
        ccxt.ExchangeNotAvailable("502 Bad Gateway"),
        ccxt.BadResponse("execution status unknown"),
        ccxt.BadRequest("408000 Network timeout"),  # how ccxt maps this KuCoin code
        ccxt.OrderNotFound("order not found"),
        ccxt.InvalidOrder("170146 Order creation timeout"),  # how ccxt maps this Bybit code
        ccxt.InvalidOrder("Duplicate order sent."),
        SoftTimeLimitExceeded(),
        KeyError("unexpected response shape"),
    ],
    ids=lambda e: type(e).__name__,
)
def test_ambiguous_error_during_submission_never_buys_again(slot_env, error):
    slot_env.create_order.side_effect = [error, slot_env.order]

    first = slot_env.run()
    slot_env.redis.delete(f"{SLOT}:claim")  # claim expired
    second = slot_env.run()

    assert slot_env.create_order.call_count == 1
    assert first["status"] == second["status"] == "failed"
    first_record = slot_env.history()[0]
    assert first_record["status"] == "failed"
    assert "order status unknown, check the exchange" in first_record["error"].lower()


def test_ambiguous_error_in_manual_conversion_never_buys_again(slot_env):
    slot_env.exchange.has = {"createMarketBuyOrderWithCost": False}
    slot_env.exchange.fetch_ticker.return_value = {"last": 42000.0}
    slot_env.exchange.amount_to_precision.return_value = "0.00119"
    slot_env.exchange.create_market_buy_order.side_effect = [ccxt.RequestTimeout("read timed out"), slot_env.order]

    slot_env.run()
    slot_env.redis.delete(f"{SLOT}:claim")
    slot_env.run()

    assert slot_env.exchange.create_market_buy_order.call_count == 1


def test_redelivery_after_worker_crash_does_not_buy(slot_env):
    """Worker died after sending: marker present, claim expired, done_key never set, order not found."""
    slot_env.redis.set(f"{SLOT}:submitting", "1")

    result = slot_env.run()

    assert result["status"] == "failed"
    slot_env.create_order.assert_not_called()
    assert "order status unknown" in slot_env.history()[0]["error"].lower()


def test_slot_submitted_by_another_worker_during_preparation_does_not_buy(slot_env):
    """The marker is claimed atomically, so a worker whose claim expired cannot also send."""

    def other_worker_submits(*args, **kwargs):
        slot_env.redis.set(f"{SLOT}:submitting", "1")
        return slot_env.exchange

    slot_env.create_exchange.side_effect = other_worker_submits

    assert slot_env.run()["status"] == "failed"
    slot_env.create_order.assert_not_called()


def test_marker_is_saved_before_sending_and_outlives_redelivery(slot_env):
    seen = {}

    def create(*args, **kwargs):
        seen.update(slot_env.redis.ttl)
        return slot_env.order

    slot_env.create_order.side_effect = create

    assert slot_env.run()["status"] == "success"
    assert seen[f"{SLOT}:submitting"] >= 86400


def test_marker_ttl_for_hourly_schedule_exceeds_broker_visibility_timeout():
    """Redis redelivers unacked tasks after 1h, exactly the done_key TTL of an hourly schedule."""
    from opendrip.scheduling.tasks import _slot_done_ttl, _slot_submit_ttl

    hourly = ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=1, unit="hours")
    monthly = ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=1, unit="months", day_of_month=1)

    assert _slot_submit_ttl(hourly) == 86400
    assert _slot_submit_ttl(monthly) == _slot_done_ttl(monthly)


def test_network_error_loading_exchange_retries_and_buys_once(slot_env):
    slot_env.create_exchange.side_effect = [ccxt.NetworkError("markets unavailable"), slot_env.exchange]

    slot_env.run()

    assert slot_env.create_order.call_count == 1
    assert [r["status"] for r in slot_env.history()] == ["retrying", "success"]


def test_network_error_fetching_ticker_retries_and_buys_once(slot_env):
    slot_env.exchange.has = {"createMarketBuyOrderWithCost": False}
    slot_env.exchange.fetch_ticker.side_effect = [ccxt.NetworkError("ticker unavailable"), {"last": 42000.0}]
    slot_env.exchange.amount_to_precision.return_value = "0.00119"
    slot_env.exchange.create_market_buy_order.return_value = slot_env.order

    slot_env.run()

    assert slot_env.exchange.create_market_buy_order.call_count == 1
    assert [r["status"] for r in slot_env.history()] == ["retrying", "success"]


@pytest.mark.parametrize(
    "error",
    [ccxt.InsufficientFunds("no funds"), ccxt.AuthenticationError("bad key"), ccxt.InvalidOrder("bad lot size")],
    ids=lambda e: type(e).__name__,
)
def test_definite_rejection_clears_marker(slot_env, error):
    slot_env.create_order.side_effect = error

    slot_env.run()

    assert slot_env.create_order.call_count == 1
    assert f"{SLOT}:submitting" not in slot_env.redis.data
    assert f"{SLOT}:claim" not in slot_env.redis.data
    assert "unknown" not in slot_env.history()[0]["error"].lower()


@pytest.mark.parametrize("error", [ccxt.RateLimitExceeded("429"), ccxt.InvalidNonce("EAPI:Invalid nonce")])
def test_transient_rejection_retries_and_buys(slot_env, error):
    """The exchange refused these before accepting an order, so retrying is safe."""
    slot_env.create_order.side_effect = [error, slot_env.order]

    slot_env.run()

    assert slot_env.create_order.call_count == 2  # one rejected, one filled
    assert [r["status"] for r in slot_env.history()] == ["retrying", "success"]


@pytest.mark.parametrize("error", [ConnectionError("redis down"), SoftTimeLimitExceeded()])
def test_failure_after_confirmed_order_is_still_recorded_as_success(slot_env, error):
    """The order is known to exist: a bookkeeping failure must not hide it or retry it."""
    with patch("opendrip.scheduling.tasks._cb_record_success", side_effect=error):
        result = slot_env.run()

    assert result["status"] == "success"
    assert slot_env.create_order.call_count == 1
    assert [r["status"] for r in slot_env.history()] == ["success"]


# ── recovering the real result by client order ID ────────────────────────────


@pytest.fixture
def sent_order(slot_env):
    """The order as the exchange reports it when looked up by its client order ID."""
    from opendrip.crypto.client_order_id import make_client_order_id

    return slot_env.order | {
        "clientOrderId": make_client_order_id(f"{SLOT}:done"),
        "datetime": "2024-01-01T09:00:03.000Z",
    }


@pytest.mark.parametrize(
    "error",
    [ccxt.RequestTimeout("read timed out"), SoftTimeLimitExceeded(), ccxt.InvalidOrder("Duplicate order sent.")],
    ids=lambda e: type(e).__name__,
)
def test_lost_response_is_recovered_as_success(slot_env, sent_order, error):
    slot_env.create_order.side_effect = error
    slot_env.exchange.fetch_order.side_effect = [ccxt.OrderNotFound("not yet"), sent_order]

    first = slot_env.run()
    second = slot_env.run()

    assert first == {"status": "success", "order_id": sent_order["id"]}
    assert second["status"] == "skipped"
    assert slot_env.create_order.call_count == 1
    assert f"{SLOT}:done" in slot_env.redis.data
    [record] = slot_env.history()
    assert record["status"] == "success"
    assert record["amount_crypto"] == sent_order["filled"]


def test_order_is_sent_and_looked_up_with_the_same_id(slot_env, sent_order):
    slot_env.create_order.side_effect = ccxt.RequestTimeout("read timed out")
    slot_env.exchange.fetch_order.side_effect = [sent_order]

    slot_env.run()

    expected = {"clientOrderId": sent_order["clientOrderId"]}
    assert slot_env.create_order.call_args.args[2] == expected
    assert slot_env.exchange.fetch_order.call_args.args[2] == expected


def test_redelivery_after_worker_crash_recovers_the_order(slot_env, sent_order):
    slot_env.redis.set(f"{SLOT}:submitting", "1")
    slot_env.redis.set("cb:exchange:binance:opened", "1")  # must not hide the order: nothing is bought
    slot_env.exchange.fetch_order.side_effect = [sent_order]

    assert slot_env.run()["status"] == "success"

    slot_env.create_order.assert_not_called()
    [record] = slot_env.history()
    assert record["executed_at"] == sent_order["datetime"]


def test_redelivery_does_not_buy_when_exchange_is_unreachable(slot_env):
    slot_env.redis.set(f"{SLOT}:submitting", "1")
    slot_env.create_exchange.side_effect = ccxt.NetworkError("down")

    assert slot_env.run()["status"] == "failed"

    slot_env.create_order.assert_not_called()
    [record] = slot_env.history()
    assert "order status unknown" in record["error"].lower()


def test_order_that_ended_unfilled_is_a_failure_and_not_retried(slot_env, sent_order):
    slot_env.create_order.side_effect = ccxt.RequestTimeout("read timed out")
    slot_env.exchange.fetch_order.side_effect = [sent_order | {"status": "canceled", "filled": 0.0}]

    result = slot_env.run()

    assert result["status"] == "failed"
    assert "without being filled" in result["reason"]
    assert slot_env.create_order.call_count == 1
    assert f"{SLOT}:done" not in slot_env.redis.data


@pytest.mark.parametrize("error", [SoftTimeLimitExceeded(), KeyError("unexpected response shape")])
def test_crash_during_lookup_never_buys_again(slot_env, error):
    slot_env.create_order.side_effect = ccxt.RequestTimeout("read timed out")
    slot_env.exchange.fetch_order.side_effect = error

    assert slot_env.run()["status"] == "failed"

    assert slot_env.create_order.call_count == 1
    assert "order status unknown" in slot_env.history()[0]["error"].lower()
