"""End-to-end double-buy check: real Redis and the real ccxt Binance class, only HTTP is fake."""

from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

import ccxt
import pytest

from opendrip.config.models import AppConfig, ExchangeConfig, ScheduleConfig
from opendrip.scheduling.tasks import execute_buy

pytestmark = pytest.mark.integration

SCHEDULE_KEY = "binance:BTC-USDT:1:days"
SLOT = f"slot:default:{SCHEDULE_KEY}:2024-01-01"


class FakeBinance:
    """Fills every order it receives, but the response to the first one is lost."""

    def __init__(self):
        self.orders = []
        self.lookups_work = True

    def fetch(self, url, method="GET", headers=None, body=None):
        assert urlparse(url).path == "/api/v3/order"
        if method == "GET":
            if not self.lookups_work:
                raise ccxt.RequestTimeout("lookup timed out")
            wanted = parse_qs(urlparse(url).query)["origClientOrderId"][0]
            return next(o for o in self.orders if o["clientOrderId"] == wanted)
        self.orders.append({
            "symbol": "BTCUSDT", "orderId": len(self.orders) + 1, "status": "FILLED", "side": "BUY", "type": "MARKET",
            "clientOrderId": parse_qs(body)["newClientOrderId"][0], "origQty": "0.001", "executedQty": "0.001",
            "cummulativeQuoteQty": "50", "transactTime": 1704099603000,
        })
        if len(self.orders) == 1:
            raise ccxt.RequestTimeout("binance read timed out")
        return self.orders[-1]

    def client(self, *args, **kwargs):
        exchange = ccxt.binance({"apiKey": "k", "secret": "s"})
        exchange.markets = {"BTC/USDT": exchange.safe_market_structure({
            "id": "BTCUSDT", "symbol": "BTC/USDT", "base": "BTC", "quote": "USDT", "type": "spot", "spot": True,
            "precision": {"amount": 1e-8, "price": 0.01, "cost": 0.01}, "info": {"orderTypes": ["MARKET"]},
        })}
        exchange.fetch = self.fetch
        return exchange


@pytest.fixture
def binance(redis_client):
    config = AppConfig(
        uuid="default",
        buy_time="09:00",
        exchanges=[ExchangeConfig(id="binance", api_key="k", api_secret="s")],
        schedules=[ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=1, unit="days")],
    )
    fake = FakeBinance()
    with (
        patch("opendrip.scheduling.tasks._get_redis", return_value=redis_client),
        patch("opendrip.scheduling.tasks._get_config", return_value=config),
        patch("opendrip.scheduling.tasks.create_exchange", side_effect=fake.client),
        patch("opendrip.scheduling.tasks.append_execution"),
        patch("time.sleep"),
    ):
        yield fake


def _run():
    # Celery's eager mode also runs any retry the task asks for
    return execute_buy.apply(args=["default", SCHEDULE_KEY, "2024-01-01T09:00:00+00:00"]).get()


def test_lost_response_buys_once_and_is_recorded(binance, redis_client):
    result = _run()

    assert len(binance.orders) == 1
    assert result == {"status": "success", "order_id": "1"}
    assert redis_client.exists(f"{SLOT}:done")


def test_unknown_outcome_never_buys_again_and_is_recovered_later(binance, redis_client):
    binance.lookups_work = False
    assert _run()["status"] == "failed"
    assert redis_client.ttl(f"{SLOT}:submitting") > 86000

    redis_client.delete(f"{SLOT}:claim")  # expired
    binance.lookups_work = True
    assert _run() == {"status": "success", "order_id": "1"}

    assert len(binance.orders) == 1
