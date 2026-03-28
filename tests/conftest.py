import pytest
from unittest.mock import MagicMock


@pytest.fixture
def sample_config():
    """A valid config dict for testing."""
    return {
        "buy_time": "09:00",
        "exchanges": {
            "test-binance": {
                "exchange": "binance",
                "api_key": "test-key",
                "api_secret": "test-secret",
                "sandbox": True,
            }
        },
        "schedules": {
            "test-btc": {
                "exchange": "test-binance",
                "pair": "BTC/USDT",
                "amount": 50.0,
                "every": 1,
                "unit": "days",
            }
        },
    }


@pytest.fixture
def mock_exchange():
    """Mock ccxt exchange with predictable responses."""
    exchange = MagicMock()
    exchange.id = "binance"
    exchange.has = {"createMarketBuyOrderWithCost": True}
    exchange.markets = {
        "BTC/USDT": {"limits": {"cost": {"min": 10, "max": 1000000}}},
    }
    exchange.create_market_buy_order_with_cost.return_value = {
        "id": "test-order-123",
        "filled": 0.0012,
        "average": 42000.0,
        "fee": {"cost": 0.05, "currency": "USDT"},
        "status": "closed",
    }
    exchange.fetch_balance.return_value = {
        "USDT": {"free": 1000.0, "used": 0.0, "total": 1000.0},
    }
    return exchange
