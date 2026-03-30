from datetime import date, datetime, timezone
from unittest.mock import MagicMock, patch

import ccxt
import pytest

from opendrip.config.models import AppConfig, ExchangeConfig, ScheduleConfig


@pytest.fixture
def app_config():
    return AppConfig(
        buy_time="09:00",
        exchanges={
            "test-binance": ExchangeConfig(
                exchange="binance", api_key="key", api_secret="secret", sandbox=True,
            )
        },
        schedules={
            "test-btc": ScheduleConfig(
                exchange="test-binance", pair="BTC/USDT", amount=50.0,
                every=1, unit="days",
            )
        },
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
    """Mock Redis for idempotency checks — allows execution by default."""
    mock_r = MagicMock()
    mock_r.set.return_value = True  # SET NX succeeds → first execution
    mock_r.get.return_value = None
    mock_r.delete.return_value = 1
    with patch("opendrip.scheduling.tasks._get_redis", return_value=mock_r):
        yield mock_r


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_execute_buy_success(mock_append, mock_buy, mock_create, mock_config,
                             app_config, mock_exchange, successful_order):
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy
    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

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
def test_execute_buy_auth_error(mock_append, mock_buy, mock_create, mock_config,
                                app_config, mock_exchange, mock_redis):
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.side_effect = ccxt.AuthenticationError("Invalid API key")

    from opendrip.scheduling.tasks import execute_buy
    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "failed"
    assert "authentication" in result["reason"]
    mock_redis.delete.assert_called_once()


@patch("opendrip.scheduling.tasks._get_config")
def test_execute_buy_before_start_date(mock_config):
    """Schedule with a future start_date should be skipped."""
    config = AppConfig(
        buy_time="09:00",
        exchanges={
            "test-binance": ExchangeConfig(
                exchange="binance", api_key="key", api_secret="secret", sandbox=True,
            )
        },
        schedules={
            "test-btc": ScheduleConfig(
                exchange="test-binance", pair="BTC/USDT", amount=50.0,
                every=1, unit="days", start_date=date(2099, 1, 1),
            )
        },
    )
    mock_config.return_value = config

    from opendrip.scheduling.tasks import execute_buy
    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "skipped"
    assert "start_date" in result["reason"]


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_execute_buy_on_start_date(mock_append, mock_buy, mock_create, mock_config,
                                   mock_exchange, successful_order):
    """Schedule with start_date equal to today should execute normally."""
    today = datetime.now(timezone.utc).date()
    config = AppConfig(
        buy_time="09:00",
        exchanges={
            "test-binance": ExchangeConfig(
                exchange="binance", api_key="key", api_secret="secret", sandbox=True,
            )
        },
        schedules={
            "test-btc": ScheduleConfig(
                exchange="test-binance", pair="BTC/USDT", amount=50.0,
                every=1, unit="days", start_date=today,
            )
        },
    )
    mock_config.return_value = config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy
    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "success"
    assert result["order_id"] == "order-123"


@patch("opendrip.scheduling.tasks._get_config")
def test_idempotency_skips_duplicate(mock_config, app_config, mock_redis):
    """Second execution for the same time slot should be skipped."""
    mock_config.return_value = app_config
    mock_redis.set.return_value = False  # SET NX fails → already claimed
    mock_redis.get.return_value = "previous-task-id"

    from opendrip.scheduling.tasks import execute_buy
    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "skipped"
    assert "already executed" in result["reason"]


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_idempotency_key_kept_on_success(mock_append, mock_buy, mock_create,
                                          mock_config, app_config, mock_exchange,
                                          successful_order, mock_redis):
    """On success, the idempotency key should remain (not deleted)."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy
    execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    mock_redis.delete.assert_not_called()


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_max_retries_exceeded_records_failure(mock_append, mock_buy, mock_create,
                                              mock_config, app_config, mock_exchange, mock_redis):
    """After max retries, task should return failed with history recorded."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.side_effect = ccxt.NetworkError("connection timeout")

    from opendrip.scheduling.tasks import execute_buy

    # Simulate final retry attempt (retries == max_retries)
    result = execute_buy.apply(
        args=["default", "test-btc", "2024-01-01T09:00:00+00:00"],
        retries=3,  # Already at max_retries
    ).get()

    assert result["status"] == "failed"
    assert "max retries exceeded" in result["reason"]
    assert mock_append.call_count >= 1
    mock_redis.delete.assert_called_once()


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_idempotency_allows_retry_with_same_task_id(mock_append, mock_buy,
                                                     mock_create, mock_config, app_config,
                                                     mock_exchange, successful_order, mock_redis):
    """When a task retries, the idempotency check should allow it through
    because the stored task ID matches the current task ID."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy

    def capture_set(*args, **kwargs):
        if args and str(args[0]).startswith("idem:"):
            mock_redis.get.return_value = args[1]
        return False

    mock_redis.set.side_effect = capture_set

    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "success"


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_record_execution_with_missing_cost(mock_append, mock_buy, mock_create,
                                             mock_config, app_config, mock_exchange):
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
    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "success"
    mock_append.assert_called_once()
    record = mock_append.call_args[0][0]
    assert record["fee_percentage"] is None


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_record_execution_with_zero_cost(mock_append, mock_buy, mock_create,
                                          mock_config, app_config, mock_exchange):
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
    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "success"
    record = mock_append.call_args[0][0]
    assert record["fee_percentage"] is None


# ── dispatch_schedules ───────────────────────────────────────────────────────

@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.execute_buy")
def test_dispatch_schedules_enqueues_matching(mock_execute_buy, mock_config, app_config):
    """dispatch_schedules enqueues execute_buy for schedules that should fire now."""
    fire_time = datetime(2024, 1, 1, 9, 0, tzinfo=timezone.utc)
    mock_config.return_value = app_config  # has "test-btc" every 1 day, buy_time 09:00

    from opendrip.scheduling.tasks import dispatch_schedules
    with patch("opendrip.scheduling.tasks.datetime") as mock_dt:
        mock_dt.now.return_value = fire_time
        result = dispatch_schedules.apply().get()

    assert result["dispatched"] == ["test-btc"]
    mock_execute_buy.apply_async.assert_called_once_with(
        args=["default", "test-btc", fire_time.isoformat()],
        queue="buys.binance",
    )


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.execute_buy")
def test_dispatch_schedules_skips_non_matching(mock_execute_buy, mock_config, app_config):
    """dispatch_schedules does not enqueue schedules that should not fire now."""
    wrong_time = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
    mock_config.return_value = app_config

    from opendrip.scheduling.tasks import dispatch_schedules
    with patch("opendrip.scheduling.tasks.datetime") as mock_dt:
        mock_dt.now.return_value = wrong_time
        result = dispatch_schedules.apply().get()

    assert result["dispatched"] == []
    mock_execute_buy.apply_async.assert_not_called()


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.execute_buy")
def test_dispatch_schedules_multiple_fire(mock_execute_buy, mock_config):
    """dispatch_schedules enqueues all schedules that match the current minute."""
    config = AppConfig(
        buy_time="09:00",
        exchanges={
            "ex": ExchangeConfig(exchange="binance", api_key="k", api_secret="s", sandbox=True)
        },
        schedules={
            "s1": ScheduleConfig(exchange="ex", pair="BTC/USDT", amount=50.0,
                                 every=1, unit="days"),
            "s2": ScheduleConfig(exchange="ex", pair="ETH/USDT", amount=25.0,
                                 every=1, unit="days"),
            "s3": ScheduleConfig(exchange="ex", pair="SOL/USDT", amount=10.0,
                                 every=1, unit="days"),
        },
    )
    mock_config.return_value = config
    fire_time = datetime(2024, 1, 1, 9, 0, tzinfo=timezone.utc)

    from opendrip.scheduling.tasks import dispatch_schedules
    with patch("opendrip.scheduling.tasks.datetime") as mock_dt:
        mock_dt.now.return_value = fire_time
        result = dispatch_schedules.apply().get()

    assert set(result["dispatched"]) == {"s1", "s2", "s3"}
    assert mock_execute_buy.apply_async.call_count == 3


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.execute_buy")
def test_dispatch_schedules_empty_config(mock_execute_buy, mock_config):
    """dispatch_schedules handles an empty schedules config without error."""
    mock_config.return_value = AppConfig(buy_time="09:00", exchanges={}, schedules={})

    from opendrip.scheduling.tasks import dispatch_schedules
    result = dispatch_schedules.apply().get()

    assert result["dispatched"] == []
    mock_execute_buy.apply_async.assert_not_called()


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_execute_buy_history_includes_user_id(mock_append, mock_buy, mock_create,
                                               mock_config, app_config, mock_exchange, successful_order):
    """History records must include user_id."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy
    execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    record = mock_append.call_args[0][0]
    assert record["user_id"] == "default"


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_idempotency_key_is_namespaced_by_user(mock_append, mock_buy, mock_create,
                                                mock_config, app_config, mock_exchange,
                                                successful_order, mock_redis):
    """Two users with the same schedule name must not share Redis keys."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    set_keys = []

    def capture_set(key, *args, **kwargs):
        set_keys.append(key)
        return True

    mock_redis.set.side_effect = capture_set

    from opendrip.scheduling.tasks import execute_buy
    execute_buy.apply(args=["user-alice", "test-btc", "2024-01-01T09:00:00+00:00"]).get()
    execute_buy.apply(args=["user-bob", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    idem_keys = [k for k in set_keys if k.startswith("idem:")]
    assert len(idem_keys) == 2
    assert "user-alice" in idem_keys[0]
    assert "user-bob" in idem_keys[1]
    assert idem_keys[0] != idem_keys[1]


# ── idempotency TTL for sub-daily intervals ─────────────────────────────────

@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_idempotency_ttl_for_hourly_interval(mock_append, mock_buy, mock_create,
                                              mock_config, mock_exchange, successful_order, mock_redis):
    """Sub-daily schedules (unit=hours) should use every * 3600 as TTL."""
    config = AppConfig(
        buy_time="09:00",
        exchanges={
            "test-binance": ExchangeConfig(
                exchange="binance", api_key="key", api_secret="secret", sandbox=True,
            )
        },
        schedules={
            "test-btc": ScheduleConfig(
                exchange="test-binance", pair="BTC/USDT", amount=50.0,
                every=4, unit="hours",
            )
        },
    )
    mock_config.return_value = config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy
    execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    # Check the TTL passed to Redis SET
    set_call = mock_redis.set.call_args
    assert set_call.kwargs.get("ex") == 4 * 3600  # 14400 seconds


# ── circuit breaker ───────────────────────────────────────────────────────────

@pytest.fixture(autouse=True)
def clear_circuit_state():
    """Reset in-process circuit breaker state between tests."""
    import opendrip.scheduling.tasks as tasks_mod
    tasks_mod._cb_failures.clear()
    tasks_mod._cb_opened_at.clear()
    yield
    tasks_mod._cb_failures.clear()
    tasks_mod._cb_opened_at.clear()


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.append_execution")
def test_circuit_skips_when_open(mock_append, mock_create, mock_config, app_config, mock_redis):
    """When the circuit is open, the task fast-fails without calling create_exchange."""
    import opendrip.scheduling.tasks as tasks_mod
    import time
    mock_config.return_value = app_config
    tasks_mod._cb_opened_at["binance"] = time.monotonic()

    from opendrip.scheduling.tasks import execute_buy
    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "skipped"
    assert "circuit open" in result["reason"]
    mock_create.assert_not_called()
    mock_append.assert_called_once()
    record = mock_append.call_args[0][0]
    assert record["status"] == "skipped"
    assert "circuit open" in record["error"]


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_circuit_opens_after_threshold_network_failures(mock_append, mock_buy, mock_create,
                                                         mock_config, app_config, mock_exchange):
    """After CIRCUIT_THRESHOLD NetworkError failures, the circuit opens."""
    import opendrip.scheduling.tasks as tasks_mod
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.side_effect = ccxt.NetworkError("connection refused")

    from opendrip.scheduling.tasks import execute_buy, CIRCUIT_THRESHOLD

    for _ in range(CIRCUIT_THRESHOLD):
        execute_buy.apply(
            args=["default", "test-btc", "2024-01-01T09:00:00+00:00"],
            retries=3,
        ).get()

    assert "binance" in tasks_mod._cb_opened_at


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_circuit_resets_after_success(mock_append, mock_buy, mock_create, mock_config,
                                       app_config, mock_exchange, successful_order):
    """A successful order resets the failure counter and closes the circuit."""
    import opendrip.scheduling.tasks as tasks_mod
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    tasks_mod._cb_failures["binance"] = 3

    from opendrip.scheduling.tasks import execute_buy
    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    assert result["status"] == "success"
    assert "binance" not in tasks_mod._cb_failures
    assert "binance" not in tasks_mod._cb_opened_at


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.append_execution")
def test_circuit_half_open_after_timeout(mock_append, mock_create, mock_config,
                                          app_config, mock_redis):
    """After CIRCUIT_TIMEOUT seconds, the circuit allows a probe through."""
    import opendrip.scheduling.tasks as tasks_mod
    import time
    mock_config.return_value = app_config
    tasks_mod._cb_opened_at["binance"] = time.monotonic() - tasks_mod.CIRCUIT_TIMEOUT - 1

    from opendrip.scheduling.tasks import _circuit_is_open
    assert _circuit_is_open("binance") is False
    assert "binance" not in tasks_mod._cb_opened_at


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_auth_error_does_not_trip_circuit(mock_append, mock_buy, mock_create, mock_config,
                                           app_config, mock_exchange, mock_redis):
    """AuthenticationError is a user config problem — it must not count toward the circuit."""
    import opendrip.scheduling.tasks as tasks_mod
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.side_effect = ccxt.AuthenticationError("invalid key")

    from opendrip.scheduling.tasks import execute_buy
    execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

    assert tasks_mod._cb_failures.get("binance", 0) == 0
    assert "binance" not in tasks_mod._cb_opened_at
