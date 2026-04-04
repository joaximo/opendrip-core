import pytest
from unittest.mock import patch, MagicMock

import opendrip.crypto.exchange as exchange_mod
from opendrip.crypto.exchange import create_exchange, get_balance


# ── create_exchange ───────────────────────────────────────────────────────────

def test_create_exchange_invalid_name():
    with pytest.raises(ValueError, match="not supported by ccxt"):
        create_exchange("nonexistent_exchange_xyz", "key", "secret")


@patch("opendrip.crypto.exchange._get_markets")
@patch("opendrip.crypto.exchange.ccxt")
def test_create_exchange_valid(mock_ccxt, mock_get_markets):
    mock_class = MagicMock()
    mock_instance = MagicMock()
    mock_class.return_value = mock_instance
    setattr(mock_ccxt, "binance", mock_class)
    fake_markets = {"BTC/USDT": {"symbol": "BTC/USDT"}}
    mock_get_markets.return_value = fake_markets

    exchange = create_exchange("binance", "key", "secret")

    mock_class.assert_called_once_with({
        "apiKey": "key",
        "secret": "secret",
        "enableRateLimit": True,
    })
    assert exchange is mock_instance
    assert exchange.markets == fake_markets
    # load_markets is NOT called on the authenticated instance
    mock_instance.load_markets.assert_not_called()


@patch("opendrip.crypto.exchange._get_markets")
@patch("opendrip.crypto.exchange.ccxt")
def test_create_exchange_with_passphrase(mock_ccxt, mock_get_markets):
    mock_class = MagicMock()
    mock_instance = MagicMock()
    mock_class.return_value = mock_instance
    setattr(mock_ccxt, "kucoin", mock_class)
    mock_get_markets.return_value = {}

    create_exchange("kucoin", "key", "secret", passphrase="my-pass")

    mock_class.assert_called_once_with({
        "apiKey": "key",
        "secret": "secret",
        "enableRateLimit": True,
        "password": "my-pass",
    })


@patch("opendrip.crypto.exchange._get_markets")
@patch("opendrip.crypto.exchange.ccxt")
def test_different_users_get_different_instances(mock_ccxt, mock_get_markets):
    """Two users always get separate exchange instances — no per-user caching."""
    mock_class = MagicMock()
    instance_a = MagicMock()
    instance_b = MagicMock()
    mock_class.side_effect = [instance_a, instance_b]
    setattr(mock_ccxt, "binance", mock_class)
    mock_get_markets.return_value = {}

    ex_a = create_exchange("binance", "key-user-a", "secret-a")
    ex_b = create_exchange("binance", "key-user-b", "secret-b")

    assert ex_a is instance_a
    assert ex_b is instance_b
    assert ex_a is not ex_b
    assert mock_class.call_count == 2


# ── get_balance ───────────────────────────────────────────────────────────────

def test_get_balance(mock_exchange):
    balance = get_balance(mock_exchange, "USDT")

    assert balance["free"] == 1000.0
    assert balance["total"] == 1000.0
    mock_exchange.fetch_balance.assert_called_once()


def test_get_balance_missing_currency(mock_exchange):
    balance = get_balance(mock_exchange, "ETH")

    assert balance["free"] == 0
    assert balance["total"] == 0
