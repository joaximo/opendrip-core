import pytest

from opendrip.crypto.order import place_market_buy


def test_place_market_buy_cost_based(mock_exchange):
    result = place_market_buy(mock_exchange, "BTC/USDT", 50.0)

    assert result["id"] == "test-order-123"
    mock_exchange.create_market_buy_order_with_cost.assert_called_once_with("BTC/USDT", 50.0)


def test_place_market_buy_manual_fallback(mock_exchange):
    mock_exchange.has = {"createMarketBuyOrderWithCost": False}
    mock_exchange.fetch_ticker.return_value = {"last": 42000.0}
    mock_exchange.amount_to_precision.return_value = "0.00119"
    mock_exchange.create_market_buy_order.return_value = {
        "id": "manual-order-456",
        "filled": 0.00119,
        "average": 42000.0,
        "fee": {"cost": 0.05, "currency": "USDT"},
    }

    result = place_market_buy(mock_exchange, "BTC/USDT", 50.0)

    assert result["id"] == "manual-order-456"
    mock_exchange.fetch_ticker.assert_called_once_with("BTC/USDT")
    mock_exchange.create_market_buy_order.assert_called_once()


def test_place_market_buy_invalid_pair(mock_exchange):
    with pytest.raises(ValueError, match="not available"):
        place_market_buy(mock_exchange, "INVALID/PAIR", 50.0)


def test_place_market_buy_below_minimum(mock_exchange):
    with pytest.raises(ValueError, match="below exchange minimum"):
        place_market_buy(mock_exchange, "BTC/USDT", 5.0)


def test_place_market_buy_invalid_price(mock_exchange):
    mock_exchange.has = {"createMarketBuyOrderWithCost": False}
    mock_exchange.fetch_ticker.return_value = {"last": None}

    with pytest.raises(ValueError, match="Could not fetch valid price"):
        place_market_buy(mock_exchange, "BTC/USDT", 50.0)
