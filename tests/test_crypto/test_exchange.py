import pytest
from unittest.mock import patch, MagicMock

from opendrip.crypto.exchange import create_exchange, get_balance


def test_create_exchange_invalid_name():
    with pytest.raises(ValueError, match="not supported by ccxt"):
        create_exchange("nonexistent_exchange_xyz", "key", "secret")


@patch("opendrip.crypto.exchange.ccxt")
def test_create_exchange_valid(mock_ccxt):
    mock_class = MagicMock()
    mock_instance = MagicMock()
    mock_class.return_value = mock_instance
    setattr(mock_ccxt, "binance", mock_class)

    exchange = create_exchange("binance", "key", "secret")

    mock_class.assert_called_once_with({
        "apiKey": "key",
        "secret": "secret",
        "enableRateLimit": True,
    })
    mock_instance.load_markets.assert_called_once()
    assert exchange == mock_instance


@patch("opendrip.crypto.exchange.ccxt")
def test_create_exchange_sandbox(mock_ccxt):
    mock_class = MagicMock()
    mock_instance = MagicMock()
    mock_class.return_value = mock_instance
    setattr(mock_ccxt, "binance", mock_class)

    create_exchange("binance", "key", "secret", sandbox=True)

    mock_instance.set_sandbox_mode.assert_called_once_with(True)


def test_get_balance(mock_exchange):
    balance = get_balance(mock_exchange, "USDT")

    assert balance["free"] == 1000.0
    assert balance["total"] == 1000.0
    mock_exchange.fetch_balance.assert_called_once()


def test_get_balance_missing_currency(mock_exchange):
    balance = get_balance(mock_exchange, "ETH")

    assert balance["free"] == 0
    assert balance["total"] == 0
