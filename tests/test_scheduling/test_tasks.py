from datetime import date, datetime, timezone
from unittest.mock import MagicMock, call, patch

import ccxt
import pytest

from opendrip.config.models import AppConfig, ExchangeConfig, ScheduleConfig


@pytest.fixture
def app_config():
    return AppConfig(
        buy_time="09:00",
        exchanges={
            "test-binance": ExchangeConfig(
                exchange="binance",
                api_key="key",
                api_secret="secret",
                sandbox=True,
            )
        },
        schedules={
            "test-btc": ScheduleConfig(
                exchange="test-binance",
                pair="BTC/USDT",
                amount=50.0,
                every=1,
                unit="days",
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
def test_execute_buy_auth_error(mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange, mock_redis):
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
                exchange="binance",
                api_key="key",
                api_secret="secret",
                sandbox=True,
            )
        },
        schedules={
            "test-btc": ScheduleConfig(
                exchange="test-binance",
                pair="BTC/USDT",
                amount=50.0,
                every=1,
                unit="days",
                start_date=date(2099, 1, 1),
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
def test_execute_buy_on_start_date(mock_append, mock_buy, mock_create, mock_config, mock_exchange, successful_order):
    """Schedule with start_date equal to today should execute normally."""
    today = datetime.now(timezone.utc).date()
    config = AppConfig(
        buy_time="09:00",
        exchanges={
            "test-binance": ExchangeConfig(
                exchange="binance",
                api_key="key",
                api_secret="secret",
                sandbox=True,
            )
        },
        schedules={
            "test-btc": ScheduleConfig(
                exchange="test-binance",
                pair="BTC/USDT",
                amount=50.0,
                every=1,
                unit="days",
                start_date=today,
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


# ── slot key: two-key idempotency design ─────────────────────────────────────


@patch("opendrip.scheduling.tasks._get_config")
def test_done_key_skips_regardless_of_claim(mock_config, app_config, mock_redis):
    """If done_key exists, the task skips immediately — buy already happened for this slot."""
    mock_config.return_value = app_config
    mock_redis.exists.return_value = 1  # done_key present

    from opendrip.scheduling.tasks import execute_buy

    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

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

    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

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

    execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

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
    """On transient failure at max retries: claim_key is deleted so a future attempt is not blocked."""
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
        args=["default", "test-btc", "2024-01-01T09:00:00+00:00"],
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

    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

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

    execute_buy.apply(args=["user-alice", "test-btc", "2024-01-01T09:00:00+00:00"]).get()
    execute_buy.apply(args=["user-bob", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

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
        buy_time="09:00",
        exchanges={
            "test-binance": ExchangeConfig(
                exchange="binance",
                api_key="key",
                api_secret="secret",
                sandbox=True,
            )
        },
        schedules={
            "test-btc": ScheduleConfig(
                exchange="test-binance",
                pair="BTC/USDT",
                amount=50.0,
                every=4,
                unit="hours",
            )
        },
    )
    mock_config.return_value = config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy

    execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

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
        buy_time="09:00",
        exchanges={
            "test-binance": ExchangeConfig(
                exchange="binance",
                api_key="key",
                api_secret="secret",
                sandbox=True,
            )
        },
        schedules={
            "test-btc": ScheduleConfig(
                exchange="test-binance",
                pair="BTC/USDT",
                amount=50.0,
                every=2,
                unit="weeks",
                day_of_week=0,
            )
        },
    )
    mock_config.return_value = config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy

    execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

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
        args=["default", "test-btc", "2024-01-01T09:00:00+00:00"],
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

    execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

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

    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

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

    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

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

    assert result["dispatched"] == ["test-btc"]
    mock_execute_buy.apply_async.assert_called_once_with(
        args=["default", "test-btc", fire_time.isoformat()],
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

    assert result["dispatched"] == []
    mock_execute_buy.apply_async.assert_not_called()


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.execute_buy")
def test_dispatch_schedules_multiple_fire(mock_execute_buy, mock_config):
    config = AppConfig(
        buy_time="09:00",
        exchanges={"ex": ExchangeConfig(exchange="binance", api_key="k", api_secret="s", sandbox=True)},
        schedules={
            "s1": ScheduleConfig(exchange="ex", pair="BTC/USDT", amount=50.0, every=1, unit="days"),
            "s2": ScheduleConfig(exchange="ex", pair="ETH/USDT", amount=25.0, every=1, unit="days"),
            "s3": ScheduleConfig(exchange="ex", pair="SOL/USDT", amount=10.0, every=1, unit="days"),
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
    mock_config.return_value = AppConfig(buy_time="09:00", exchanges={}, schedules={})

    from opendrip.scheduling.tasks import dispatch_schedules

    result = dispatch_schedules.apply().get()

    assert result["dispatched"] == []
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
    assert result["dispatched"] == ["test-btc"]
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

    result = execute_buy.apply(args=["default", "test-btc", "2024-01-01T09:00:00+00:00"]).get()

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

    # cb:opened absent, cb:failures present → half-open
    def exists_side_effect(key):
        if "opened" in key:
            return 0
        if "failures" in key:
            return 1
        return 0

    mock_redis.exists.side_effect = exists_side_effect

    # First call: SET NX on cb:half-open succeeds → probe elected
    # Second call: slot claim (also SET NX) succeeds
    set_results = [True, True]  # half-open NX, claim NX
    mock_redis.set.side_effect = lambda *a, **kw: set_results.pop(0) if set_results else True

    from opendrip.scheduling.tasks import _circuit_is_open

    assert _circuit_is_open("binance") is False  # probe elected

    # Second task: SET NX on cb:half-open fails → fast-fail
    mock_redis.set.side_effect = lambda *a, **kw: False
    assert _circuit_is_open("binance") is True  # non-probe fast-fails


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_circuit_probe_success_clears_all_keys(
    mock_append, mock_buy, mock_create, mock_config, app_config, mock_exchange, successful_order, mock_redis
):
    """Probe success: all three CB keys are deleted."""
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import _cb_record_success

    _cb_record_success("binance")

    deleted_keys = mock_redis.delete.call_args[0]
    assert "cb:failures:binance" in deleted_keys
    assert "cb:opened:binance" in deleted_keys
    assert "cb:half-open:binance" in deleted_keys


def test_circuit_probe_failure_reopens(mock_redis):
    """Probe failure: Lua eval returns 1 (half-open was present → re-opened).

    The Lua script atomically deletes half-open key and sets opened key.
    Since eval is mocked, we simulate the opened_key set via a side_effect.
    """

    def eval_side_effect(script, numkeys, *args):
        # Simulate what the Lua script does: set opened_key
        opened_key = args[1]  # KEYS[2] = opened_key
        mock_redis.set(opened_key, args[2], ex=int(args[3]))  # value, ex=CIRCUIT_TIMEOUT
        return 1

    mock_redis.eval.side_effect = eval_side_effect

    from opendrip.scheduling.tasks import _cb_record_failure

    _cb_record_failure("binance")

    mock_redis.eval.assert_called_once()
    # The simulated Lua script should have called r.set for the opened key
    set_call = next(
        (c for c in mock_redis.set.call_args_list if len(c.args) > 0 and "cb:opened:binance" in c.args[0]),
        None,
    )
    assert set_call is not None, f"Expected set call for cb:opened:binance, got: {mock_redis.set.call_args_list}"
    assert set_call.kwargs.get("ex") == 300  # CIRCUIT_TIMEOUT


def test_circuit_normal_failure_increments_counter(mock_redis):
    """Normal CLOSED-state failure: Lua eval returns 0, pipeline increments counter."""
    mock_redis.eval.return_value = 0  # no half-open key
    pipe_mock = MagicMock()
    pipe_mock.execute.return_value = [2, True]  # count=2, below threshold
    mock_redis.pipeline.return_value = pipe_mock

    from opendrip.scheduling.tasks import _cb_record_failure

    _cb_record_failure("binance")

    pipe_mock.incr.assert_called_once_with("cb:failures:binance")
    mock_redis.set.assert_not_called()  # threshold not reached, circuit stays closed


def test_circuit_opens_at_threshold(mock_redis):
    """Failure counter reaching CIRCUIT_THRESHOLD opens the circuit."""
    mock_redis.eval.return_value = 0  # no half-open key
    pipe_mock = MagicMock()
    pipe_mock.execute.return_value = [5, True]  # count == CIRCUIT_THRESHOLD
    mock_redis.pipeline.return_value = pipe_mock

    from opendrip.scheduling.tasks import _cb_record_failure, CIRCUIT_THRESHOLD

    _cb_record_failure("binance")

    open_call = next(c for c in mock_redis.set.call_args_list if len(c.args) > 0 and "cb:opened:binance" in c.args)
    assert open_call.kwargs.get("ex") == 300  # CIRCUIT_TIMEOUT
