"""DRY_RUN=true must behave like a real run, except that no order is ever sent."""

from unittest.mock import MagicMock, patch
from urllib.parse import urlparse

import ccxt
import pytest

from opendrip.config.models import AppConfig, ExchangeConfig, ScheduleConfig
from opendrip.config.settings import Settings, settings
from opendrip.crypto.exchange import create_public_exchange
from opendrip.crypto.order import simulate_market_buy
from opendrip.scheduling.tasks import execute_buy

SCHEDULE_KEY = "binance:BTC-USDT:1:days"
SCHEDULED_AT = "2024-01-01T09:00:00+00:00"


class FakeRedis:
    """Keeps keys between runs. Expiry is ignored."""

    def __init__(self):
        self.data = {}

    def exists(self, key):
        return int(key in self.data)

    def get(self, key):
        return self.data.get(key)

    def set(self, key, value, nx=False, ex=None):
        if nx and key in self.data:
            return None
        self.data[key] = value
        return True

    def delete(self, *keys):
        for key in keys:
            self.data.pop(key, None)


@pytest.fixture
def requests(monkeypatch):
    """Real ccxt Binance class with fake HTTP. Records every request."""
    sent = []

    def fetch(self, url, method="GET", headers=None, body=None):
        sent.append((method, urlparse(url).path))
        return {"symbol": "BTCUSDT", "askPrice": "50000", "lastPrice": "49999"}

    monkeypatch.setattr(ccxt.Exchange, "fetch", fetch)
    market = ccxt.binance().safe_market_structure({
        "id": "BTCUSDT", "symbol": "BTC/USDT", "base": "BTC", "quote": "USDT", "type": "spot", "spot": True,
        "precision": {"amount": 1e-5}, "limits": {"cost": {"min": 5}}, "taker": 0.001,
    })
    monkeypatch.setattr("opendrip.crypto.exchange._get_markets", lambda *args: {"BTC/USDT": market})
    return sent


@pytest.fixture
def run():
    """Run execute_buy. Returns (function, history records, Redis)."""
    config = AppConfig(
        uuid="default",
        buy_time="09:00",
        exchanges=[ExchangeConfig(id="binance", api_key="real-key", api_secret="real-secret")],
        schedules=[ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=1, unit="days")],
    )
    redis, history = FakeRedis(), []
    with (
        patch("opendrip.scheduling.tasks._get_redis", return_value=redis),
        patch("opendrip.scheduling.tasks._get_config", return_value=config),
        patch("opendrip.scheduling.tasks.append_execution", side_effect=history.append),
    ):
        yield lambda: execute_buy.apply(args=["default", SCHEDULE_KEY, SCHEDULED_AT]).get(), history, redis


def test_dry_run_is_off_unless_configured(monkeypatch):
    monkeypatch.delenv("DRY_RUN", raising=False)
    assert Settings(_env_file=None).dry_run is False


def test_dry_run_only_reads_the_price(requests, run, monkeypatch):
    monkeypatch.setattr(settings, "dry_run", True)
    execute, history, _ = run

    assert execute() == {"status": "simulated", "order_id": "dry-run"}

    assert requests == [("GET", "/api/v3/ticker/24hr")]
    [record] = history
    assert record["status"] == "simulated"
    assert record["dry_run"] is True
    assert (record["amount_crypto"], record["price"]) == (0.001, 50000)
    assert (record["fee_amount"], record["fee_percentage"], record["fee_currency"]) == (0.05, 0.1, "USDT")


def test_dry_run_simulates_each_slot_once(requests, run, monkeypatch):
    monkeypatch.setattr(settings, "dry_run", True)
    execute, history, _ = run

    execute()
    assert execute()["status"] == "skipped"
    assert len(history) == 1


def test_going_live_after_a_dry_run_still_buys_the_same_day(requests, run, monkeypatch):
    execute, history, redis = run
    monkeypatch.setattr(settings, "dry_run", True)
    execute()
    assert all(key.startswith("dry-run:") for key in redis.data if "slot:" in key)

    monkeypatch.setattr(settings, "dry_run", False)
    order = {"id": "real-1", "filled": 0.001, "average": 50000.0, "cost": 50.0}
    with patch("opendrip.scheduling.tasks.place_market_buy", return_value=order) as buy:
        assert execute() == {"status": "success", "order_id": "real-1"}

    buy.assert_called_once()
    assert "dry_run" not in history[-1]


def test_dry_run_errors_are_marked_as_dry_run(requests, run, monkeypatch):
    monkeypatch.setattr(settings, "dry_run", True)
    monkeypatch.setattr(
        "opendrip.scheduling.tasks.create_public_exchange", MagicMock(side_effect=ccxt.BadSymbol("no such pair"))
    )
    execute, history, _ = run

    assert execute()["status"] == "failed"
    assert history[0]["dry_run"] is True


def test_public_exchange_has_no_credentials(requests):
    exchange = create_public_exchange("binance")
    assert not exchange.apiKey
    assert not exchange.secret


def test_public_exchange_rejects_unknown_names():
    with pytest.raises(ValueError, match="not supported by ccxt"):
        create_public_exchange("Exchange")


def test_simulation_applies_the_exchange_minimum(requests):
    with pytest.raises(ValueError, match="below exchange minimum"):
        simulate_market_buy(create_public_exchange("binance"), "BTC/USDT", 4)


def test_simulation_without_a_known_fee(requests):
    exchange = create_public_exchange("binance")
    exchange.markets["BTC/USDT"]["taker"] = None
    assert simulate_market_buy(exchange, "BTC/USDT", 50)["fee"] is None
