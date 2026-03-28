import time
import pytest
from unittest.mock import patch, MagicMock

import opendrip.crypto.exchange as exchange_mod
from opendrip.crypto.exchange import create_exchange, get_balance, _get_markets


@pytest.fixture(autouse=True)
def clear_market_cache():
    """Clear the market data cache between tests."""
    exchange_mod._market_cache.clear()
    yield
    exchange_mod._market_cache.clear()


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
def test_create_exchange_sandbox(mock_ccxt, mock_get_markets):
    mock_class = MagicMock()
    mock_instance = MagicMock()
    mock_class.return_value = mock_instance
    setattr(mock_ccxt, "binance", mock_class)
    mock_get_markets.return_value = {}

    create_exchange("binance", "key", "secret", sandbox=True)

    mock_instance.set_sandbox_mode.assert_called_once_with(True)
    mock_get_markets.assert_called_once_with("binance", mock_class, True)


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


# ── _get_markets ──────────────────────────────────────────────────────────────

def test_market_data_loaded_once_for_multiple_users():
    """load_markets() fires once per exchange regardless of how many users call it."""
    mock_class = MagicMock()
    mock_temp = MagicMock()
    fake_markets = {"BTC/USDT": {}, "ETH/USDT": {}}
    mock_temp.load_markets.return_value = fake_markets
    mock_class.return_value = mock_temp

    markets1 = _get_markets("binance", mock_class, sandbox=False)
    markets2 = _get_markets("binance", mock_class, sandbox=False)

    assert markets1 is markets2
    assert mock_temp.load_markets.call_count == 1


def test_market_data_refreshed_after_ttl():
    """Market data is reloaded after MARKETS_RELOAD_INTERVAL seconds."""
    mock_class = MagicMock()
    mock_temp = MagicMock()
    fresh_markets = {"BTC/USDT": {}}
    refreshed_markets = {"BTC/USDT": {}, "ETH/USDT": {}}
    mock_temp.load_markets.side_effect = [fresh_markets, refreshed_markets]
    mock_class.return_value = mock_temp

    markets1 = _get_markets("binance", mock_class, sandbox=False)

    # Manually expire the cache
    exchange_mod._market_cache["binance:live"] = (
        fresh_markets,
        time.monotonic() - exchange_mod.MARKETS_RELOAD_INTERVAL - 1,
    )

    markets2 = _get_markets("binance", mock_class, sandbox=False)

    assert markets1 is fresh_markets
    assert markets2 is refreshed_markets
    assert mock_temp.load_markets.call_count == 2


def test_sandbox_and_live_have_separate_cache_entries():
    """Sandbox and live market data are cached independently."""
    mock_class = MagicMock()
    live_temp = MagicMock()
    sandbox_temp = MagicMock()
    live_markets = {"BTC/USDT": {"limits": {"cost": {"min": 10}}}}
    sandbox_markets = {"BTC/USDT": {"limits": {"cost": {"min": 1}}}}
    live_temp.load_markets.return_value = live_markets
    sandbox_temp.load_markets.return_value = sandbox_markets
    mock_class.side_effect = [live_temp, sandbox_temp]

    live = _get_markets("binance", mock_class, sandbox=False)
    sandbox = _get_markets("binance", mock_class, sandbox=True)

    assert live is live_markets
    assert sandbox is sandbox_markets
    assert live is not sandbox
    assert "binance:live" in exchange_mod._market_cache
    assert "binance:sandbox" in exchange_mod._market_cache


def test_sandbox_mode_set_on_temp_instance():
    """The credential-free temp instance has sandbox mode enabled when sandbox=True."""
    mock_class = MagicMock()
    mock_temp = MagicMock()
    mock_temp.load_markets.return_value = {}
    mock_class.return_value = mock_temp

    _get_markets("binance", mock_class, sandbox=True)

    mock_temp.set_sandbox_mode.assert_called_once_with(True)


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
