from unittest.mock import MagicMock

import ccxt
import pytest

from opendrip.config.settings import settings


@pytest.fixture(autouse=True)
def no_exchange_requests(monkeypatch):
    """No test may reach a real exchange, let alone place an order."""

    def blocked(self, url, *args, **kwargs):
        pytest.fail(f"Test tried to reach a real exchange: {url}")

    monkeypatch.setattr(ccxt.Exchange, "fetch", blocked)


@pytest.fixture(autouse=True)
def live_mode(monkeypatch):
    """Test the live mode by default, even if the developer's own .env sets DRY_RUN=true."""
    monkeypatch.setattr(settings, "dry_run", False)


@pytest.fixture
def sample_config():
    """A valid config dict for testing."""
    return {
        "uuid": "default",
        "buy_time": "09:00",
        "exchanges": [
            {"id": "binance", "api_key": "test-key", "api_secret": "test-secret"}
        ],
        "schedules": [
            {"exchange_id": "binance", "pair": "BTC/USDT", "amount": 50.0, "every": 1, "unit": "days"}
        ],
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
