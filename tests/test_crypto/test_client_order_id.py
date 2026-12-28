"""Client order IDs, checked against the real ccxt classes with only HTTP replaced."""

import json
import re
from unittest.mock import MagicMock
from urllib.parse import parse_qs, urlparse

import ccxt
import pytest

from opendrip.crypto import client_order_id as module
from opendrip.crypto.client_order_id import client_order_params, find_order, make_client_order_id
from opendrip.crypto.order import place_market_buy

CID = make_client_order_id("slot:default:binance:BTC-USDT:1:days:2024-01-01:done")
PAIR = "BTC/USDT"

# exchange -> (market ID, create endpoint, field carrying the ID when creating)
CREATE = {
    "binance": ("BTCUSDT", "/api/v3/order", "newClientOrderId"),
    "bybit": ("BTCUSDT", "/v5/order/create", "orderLinkId"),
    "coinbase": ("BTC-USDT", "/api/v3/brokerage/orders", "client_order_id"),
    "kraken": ("XBTUSDT", "/0/private/AddOrder", "cl_ord_id"),
    "kucoin": ("BTC-USDT", "/orders", "clientOid"),
    "okx": ("BTC-USDT", "/api/v5/trade/batch-orders", "clOrdId"),
}

CREATE_RESPONSE = {
    "binance": {"symbol": "BTCUSDT", "orderId": 1, "clientOrderId": CID, "status": "FILLED"},
    "bybit": {"retCode": 0, "result": {"orderId": "1", "orderLinkId": CID}},
    "coinbase": {"success": True, "success_response": {"order_id": "1", "client_order_id": CID}},
    "kraken": {"error": [], "result": {"descr": {"order": "buy 50 XBTUSDT @ market"}, "txid": ["1"]}},
    "kucoin": {"code": "200000", "data": {"orderId": "1"}},
    "okx": {"code": "0", "data": [{"ordId": "1", "clOrdId": CID, "sCode": "0"}]},
}


def _filled(exchange_id, cid):
    """A filled order as returned by each exchange's lookup endpoint."""
    return {
        "binance": {
            "symbol": "BTCUSDT", "orderId": 1, "clientOrderId": cid, "status": "FILLED", "side": "BUY",
            "type": "MARKET", "executedQty": "0.001", "cummulativeQuoteQty": "50", "origQty": "0.001",
        },
        "bybit": {
            "retCode": 0,
            "result": {"list": [{
                "symbol": "BTCUSDT", "orderId": "1", "orderLinkId": cid, "orderStatus": "Filled", "side": "Buy",
                "orderType": "Market", "cumExecQty": "0.001", "cumExecValue": "50", "avgPrice": "50000", "qty": "50",
            }]},
        },
        "coinbase": {"orders": [
            {"order_id": "0", "client_order_id": "someone-else", "product_id": "BTC-USDT", "status": "FILLED"},
            {
                "order_id": "1", "client_order_id": cid, "product_id": "BTC-USDT", "status": "FILLED", "side": "BUY",
                "filled_size": "0.001", "average_filled_price": "50000", "total_fees": "0",
            },
        ]},
        "kraken": {"error": [], "result": {"closed": {"1": {
            "cl_ord_id": cid, "status": "closed", "vol": "0.001", "vol_exec": "0.001", "cost": "50", "fee": "0",
            "price": "50000", "descr": {"pair": "XBTUSDT", "type": "buy", "ordertype": "market", "price": "0"},
        }}}},
        "kucoin": {"code": "200000", "data": {
            "id": "1", "clientOid": cid, "symbol": "BTC-USDT", "side": "buy", "type": "market", "isActive": False,
            "dealSize": "0.001", "dealFunds": "50", "cancelExist": False,
        }},
        "okx": {"code": "0", "data": [{
            "ordId": "1", "clOrdId": cid, "instId": "BTC-USDT", "state": "filled", "side": "buy",
            "ordType": "market", "accFillSz": "0.001", "avgPx": "50000", "sz": "50",
        }]},
    }[exchange_id]


@pytest.fixture(autouse=True)
def sleep(monkeypatch):
    mock = MagicMock()
    monkeypatch.setattr(module.time, "sleep", mock)
    return mock


@pytest.fixture
def make_exchange():
    """Build a real ccxt exchange whose HTTP layer records requests and returns `response`."""

    def _make(exchange_id, response):
        exchange = getattr(ccxt, exchange_id)({"apiKey": "k", "secret": "c2VjcmV0", "password": "p"})
        market = exchange.safe_market_structure({
            "id": CREATE[exchange_id][0], "symbol": PAIR, "base": "BTC", "quote": "USDT",
            "baseId": "BTC", "quoteId": "USDT", "type": "spot", "spot": True, "active": True,
            "precision": {"amount": 1e-8, "price": 0.01, "cost": 0.01},
            "info": {"orderTypes": ["LIMIT", "MARKET"], "quoteIncrement": "0.01"},
        })
        # Skip Bybit's and KuCoin's account type queries, which come before the order request
        exchange.options |= {"enableUnifiedMargin": False, "enableUnifiedAccount": True, "uta": False}
        exchange.markets = json.loads(json.dumps({PAIR: market}))  # injected from the Redis cache in production
        exchange.requests = []

        def fetch(url, method="GET", headers=None, body=None):
            parsed = urlparse(url)
            sent = {k: v[0] for k, v in parse_qs(parsed.query).items()}
            if body and body[0] in "{[":
                data = json.loads(body)
                sent |= data[0] if isinstance(data, list) else data
            elif body:
                sent |= {k: v[0] for k, v in parse_qs(body).items()}
            exchange.requests.append((method, parsed.path, sent))
            if isinstance(response, Exception):
                raise response
            return response

        exchange.fetch = fetch
        return exchange

    return _make


# ── the ID itself ────────────────────────────────────────────────────────────


def test_same_slot_gives_same_id_and_other_slots_differ():
    slots = [f"slot:{user}:{sched}:{day}:done" for user in "ab" for sched in "xy" for day in ("01-01", "01-02")]
    ids = [make_client_order_id(slot) for slot in slots]

    assert ids == [make_client_order_id(slot) for slot in slots]
    assert len(set(ids)) == len(slots)


def test_id_is_stable_across_releases():
    """Changing the algorithm would lose orders sent just before an upgrade."""
    slot = "slot:default:binance:BTC-USDT:1:days:2024-01-01:done"
    assert make_client_order_id(slot) == "6a06da3ce7ee46cd99285e3a62573df5"


def test_id_fits_every_exchange_format():
    """OKX: up to 32 alphanumerics. Kraken: a UUID, dashes optional. Others are looser."""
    assert re.fullmatch(r"[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}", CID)


# ── sending it ───────────────────────────────────────────────────────────────


@pytest.mark.parametrize("exchange_id", CREATE)
def test_market_buy_sends_id_in_the_right_field(make_exchange, exchange_id):
    _, path, field = CREATE[exchange_id]
    exchange = make_exchange(exchange_id, CREATE_RESPONSE[exchange_id])

    order = place_market_buy(exchange, PAIR, 50.0, client_order_id=CID)

    assert order["id"] == "1"
    [(method, sent_path, sent)] = exchange.requests  # exactly one request: ccxt does not resend
    assert method == "POST"
    assert sent_path.endswith(path)
    assert sent[field] == CID


@pytest.mark.parametrize("exchange_id", CREATE)
def test_ccxt_does_not_resend_after_timeout(make_exchange, exchange_id):
    exchange = make_exchange(exchange_id, ccxt.RequestTimeout("read timed out"))

    with pytest.raises(ccxt.RequestTimeout):
        place_market_buy(exchange, PAIR, 50.0, client_order_id=CID)

    assert len(exchange.requests) == 1


def test_no_id_sent_to_unchecked_exchange():
    exchange = MagicMock(id="bitvavo")

    assert client_order_params(exchange, CID) == {}
    assert find_order(exchange, PAIR, CID) is None
    assert exchange.method_calls == []


# ── looking it up ────────────────────────────────────────────────────────────


@pytest.mark.parametrize("exchange_id", CREATE)
def test_find_order_returns_filled_order(make_exchange, exchange_id):
    exchange = make_exchange(exchange_id, _filled(exchange_id, CID))

    order = find_order(exchange, PAIR, CID)

    assert order["id"] == "1"
    assert order["clientOrderId"] == CID
    assert order["status"] == "closed"
    assert order["filled"] == 0.001
    assert order["average"] == 50000
    [(_, path, sent)] = exchange.requests
    if exchange_id != "coinbase":  # no client ID filter: matched on our side
        assert CID in sent.values() or path.endswith(CID)


@pytest.mark.parametrize("exchange_id", CREATE)
def test_find_order_ignores_other_orders(make_exchange, exchange_id):
    exchange = make_exchange(exchange_id, _filled(exchange_id, "another-order"))

    assert find_order(exchange, PAIR, CID) is None


@pytest.mark.parametrize("exchange_id", CREATE)
def test_find_order_only_reads(make_exchange, exchange_id):
    exchange = make_exchange(exchange_id, ccxt.NetworkError("down"))

    assert find_order(exchange, PAIR, CID) is None
    assert exchange.requests
    for method, path, _ in exchange.requests:
        assert method == "GET" or path in ("/0/private/ClosedOrders", "/0/private/OpenOrders")


def test_find_order_retries_until_the_order_appears(mock_exchange, sleep):
    order = {"id": "1", "clientOrderId": CID, "status": "closed"}
    mock_exchange.fetch_order.side_effect = [ccxt.OrderNotFound("not yet"), order]

    assert find_order(mock_exchange, PAIR, CID) == order
    assert sleep.call_count == 2


def test_find_order_waits_for_final_amounts(mock_exchange):
    still_open = {"id": "1", "clientOrderId": CID, "status": "open", "filled": 0}
    closed = still_open | {"status": "closed", "filled": 0.001}
    mock_exchange.fetch_order.side_effect = [still_open, closed]

    assert find_order(mock_exchange, PAIR, CID) == closed


def test_find_order_returns_open_order_if_a_later_lookup_fails(mock_exchange):
    still_open = {"id": "1", "clientOrderId": CID, "status": "open", "filled": 0}
    mock_exchange.fetch_order.side_effect = [still_open, ccxt.NetworkError("x"), ccxt.NetworkError("x")]

    assert find_order(mock_exchange, PAIR, CID) == still_open


def test_find_order_stops_when_out_of_time(mock_exchange, monkeypatch):
    """It must end before the task's hard time limit, or nothing would be recorded."""
    clock = iter([0, 1, 11])
    monkeypatch.setattr(module.time, "monotonic", lambda: next(clock))
    mock_exchange.fetch_order.side_effect = ccxt.RequestTimeout("slow")

    assert find_order(mock_exchange, PAIR, CID) is None
    assert mock_exchange.fetch_order.call_count == 1
    assert mock_exchange.timeout == module.LOOKUP_TIMEOUT_MS
