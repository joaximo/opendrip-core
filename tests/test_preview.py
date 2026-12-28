import json
from datetime import date, datetime, timezone
from unittest.mock import MagicMock

import ccxt
import pytest

import opendrip.preview as preview
from opendrip.config.models import ScheduleConfig

NOW = datetime(2026, 12, 28, 18, 30, tzinfo=timezone.utc)  # a Monday


def _schedule(**kwargs):
    return ScheduleConfig(**{"exchange_id": "binance", "pair": "BTC/USDT", "amount": 50, **kwargs})


@pytest.mark.parametrize(
    ("kwargs", "text", "expected"),
    [
        ({"every": 1, "unit": "hours"}, "every hour", "2026-12-28 19:14"),
        ({"every": 1, "unit": "days"}, "every day", "2026-12-29 09:14"),
        ({"every": 1, "unit": "weeks", "day_of_week": 4}, "every week (Fri)", "2027-01-01 09:14"),
        ({"every": 1, "unit": "months", "day_of_month": 31}, "every month (day 31)", "2026-12-31 09:14"),
        ({"days_of_week": [4, 0]}, "Mon, Fri", "2027-01-01 09:14"),
        ({"every": 3, "unit": "days", "start_date": date(2027, 2, 1)}, "every 3 days", "2027-02-01 09:14"),
    ],
)
def test_next_buy_and_description(kwargs, text, expected):
    schedule = _schedule(**kwargs)
    assert preview._describe(schedule) == text
    assert f"{preview.next_buy(schedule, '09:14', NOW):%Y-%m-%d %H:%M}" == expected


def test_next_buy_is_none_when_it_never_fires():
    # Every 12 months from February, on a day February doesn't have
    schedule = _schedule(every=12, unit="months", day_of_month=31, start_date=date(2027, 2, 1))
    assert preview.next_buy(schedule, "09:14", NOW) is None


@pytest.fixture
def config_file(tmp_path, sample_config):
    path = tmp_path / "config.json"
    path.write_text(json.dumps(sample_config))
    return path


@pytest.fixture
def binance(monkeypatch, mock_exchange):
    mock_exchange.markets["BTC/USDT"].update(taker=0.001, quote="USDT")
    mock_exchange.fetch_ticker.return_value = {"ask": 50000.0}
    mock_exchange.amount_to_precision.side_effect = lambda pair, amount: str(amount)
    client_class = MagicMock(return_value=mock_exchange)
    monkeypatch.setattr(ccxt, "binance", client_class)
    return client_class


def test_preview_prints_the_simulated_buy(config_file, binance, capsys):
    assert preview.run_preview(str(config_file)) == 0

    out = capsys.readouterr().out
    assert "0.001 BTC" in out
    assert "0.05 USDT" in out
    binance.assert_called_once_with({"enableRateLimit": True})  # no API keys
    binance.return_value.create_market_buy_order_with_cost.assert_not_called()
    binance.return_value.create_market_buy_order.assert_not_called()


def test_preview_reports_an_unreachable_exchange(config_file, binance, capsys):
    binance.return_value.load_markets.side_effect = ccxt.ExchangeNotAvailable("restricted\nlocation")

    assert preview.run_preview(str(config_file)) == 1
    assert "Error: binance BTC/USDT: ExchangeNotAvailable: restricted location" in capsys.readouterr().out


@pytest.mark.parametrize("content", ["{not json", '{"uuid": "default"}'])
def test_preview_reports_an_invalid_config(tmp_path, content, capsys):
    path = tmp_path / "config.json"
    path.write_text(content)

    assert preview.run_preview(str(path)) == 1
    assert "Can't load" in capsys.readouterr().out


def test_preview_falls_back_to_the_example_config(tmp_path, config_file, binance, monkeypatch, capsys):
    config_file.rename(tmp_path / "config.example.json")
    monkeypatch.chdir(tmp_path)

    assert preview.run_preview("config.json") == 0
    assert "using the example schedules" in capsys.readouterr().out
