from datetime import date, datetime, timezone
from unittest.mock import MagicMock, patch

import ccxt
import pytest

from opendrip.config.models import AppConfig, ExchangeConfig, ScheduleConfig


@pytest.fixture
def app_config():
    return AppConfig(
        exchanges={
            "test-binance": ExchangeConfig(
                exchange="binance", api_key="key", api_secret="secret", sandbox=True,
            )
        },
        schedules={
            "test-btc": ScheduleConfig(
                exchange="test-binance", pair="BTC/USDT", amount=50.0,
                frequency="daily", time="09:00",
            )
        },
    )


@pytest.fixture
def successful_order():
    return {
        "id": "order-123",
        "filled": 0.0012,
        "average": 42000.0,
        "fee": {"cost": 0.05, "currency": "USDT"},
        "status": "closed",
    }


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.get_balance")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_execute_buy_success(mock_append, mock_buy, mock_balance, mock_create, mock_config,
                             app_config, mock_exchange, successful_order):
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_balance.return_value = {"free": 1000.0, "used": 0.0, "total": 1000.0}
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy
    result = execute_buy.apply(args=["test-btc"]).get()

    assert result["status"] == "success"
    assert result["order_id"] == "order-123"
    mock_append.assert_called_once()


@patch("opendrip.scheduling.tasks._get_config")
def test_execute_buy_schedule_not_found(mock_config, app_config):
    mock_config.return_value = app_config

    from opendrip.scheduling.tasks import execute_buy
    result = execute_buy.apply(args=["nonexistent"]).get()

    assert result["status"] == "skipped"


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.get_balance")
@patch("opendrip.scheduling.tasks.append_execution")
def test_execute_buy_insufficient_balance(mock_append, mock_balance, mock_create, mock_config,
                                          app_config, mock_exchange):
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_balance.return_value = {"free": 10.0, "used": 0.0, "total": 10.0}

    from opendrip.scheduling.tasks import execute_buy
    result = execute_buy.apply(args=["test-btc"]).get()

    assert result["status"] == "failed"
    assert "Insufficient" in result["reason"]


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.get_balance")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_execute_buy_auth_error(mock_append, mock_buy, mock_balance, mock_create, mock_config,
                                app_config, mock_exchange):
    mock_config.return_value = app_config
    mock_create.return_value = mock_exchange
    mock_balance.return_value = {"free": 1000.0, "used": 0.0, "total": 1000.0}
    mock_buy.side_effect = ccxt.AuthenticationError("Invalid API key")

    from opendrip.scheduling.tasks import execute_buy
    result = execute_buy.apply(args=["test-btc"]).get()

    assert result["status"] == "failed"
    assert "authentication" in result["reason"]


@patch("opendrip.scheduling.tasks._get_config")
def test_execute_buy_before_start_date(mock_config):
    """Schedule with a future start_date should be skipped."""
    config = AppConfig(
        exchanges={
            "test-binance": ExchangeConfig(
                exchange="binance", api_key="key", api_secret="secret", sandbox=True,
            )
        },
        schedules={
            "test-btc": ScheduleConfig(
                exchange="test-binance", pair="BTC/USDT", amount=50.0,
                frequency="daily", time="09:00", start_date=date(2099, 1, 1),
            )
        },
    )
    mock_config.return_value = config

    from opendrip.scheduling.tasks import execute_buy
    result = execute_buy.apply(args=["test-btc"]).get()

    assert result["status"] == "skipped"
    assert "start_date" in result["reason"]


@patch("opendrip.scheduling.tasks._get_config")
@patch("opendrip.scheduling.tasks.create_exchange")
@patch("opendrip.scheduling.tasks.get_balance")
@patch("opendrip.scheduling.tasks.place_market_buy")
@patch("opendrip.scheduling.tasks.append_execution")
def test_execute_buy_on_start_date(mock_append, mock_buy, mock_balance, mock_create, mock_config,
                                   mock_exchange, successful_order):
    """Schedule with start_date equal to today should execute normally."""
    today = datetime.now(timezone.utc).date()
    config = AppConfig(
        exchanges={
            "test-binance": ExchangeConfig(
                exchange="binance", api_key="key", api_secret="secret", sandbox=True,
            )
        },
        schedules={
            "test-btc": ScheduleConfig(
                exchange="test-binance", pair="BTC/USDT", amount=50.0,
                frequency="daily", time="09:00", start_date=today,
            )
        },
    )
    mock_config.return_value = config
    mock_create.return_value = mock_exchange
    mock_balance.return_value = {"free": 1000.0, "used": 0.0, "total": 1000.0}
    mock_buy.return_value = successful_order

    from opendrip.scheduling.tasks import execute_buy
    result = execute_buy.apply(args=["test-btc"]).get()

    assert result["status"] == "success"
    assert result["order_id"] == "order-123"
