import json

import pytest

from opendrip.config.json_config import load_config
from opendrip.config.models import AppConfig, ScheduleConfig


def test_load_valid_config(tmp_path, sample_config):
    config_file = tmp_path / "config.json"
    config_file.write_text(json.dumps(sample_config))

    config = load_config(str(config_file))

    assert config.exchanges[0].id == "binance"
    assert config.schedules[0].pair == "BTC/USDT"


def test_missing_config_file():
    with pytest.raises(FileNotFoundError):
        load_config("nonexistent.json")


def test_invalid_exchange_reference(tmp_path):
    config_data = {
        "uuid": "default",
        "buy_time": "09:00",
        "exchanges": [{"id": "binance", "api_key": "key", "api_secret": "secret"}],
        "schedules": [
            {"exchange_id": "nonexistent", "pair": "BTC/USDT", "amount": 50.0, "every": 1, "unit": "days"}
        ],
    }
    config_file = tmp_path / "config.json"
    config_file.write_text(json.dumps(config_data))

    with pytest.raises(ValueError, match="references exchange 'nonexistent'"):
        load_config(str(config_file))


# ── unit validation ─────────────────────────────────────────────────────────

def test_invalid_unit(tmp_path):
    config_data = {
        "uuid": "default",
        "buy_time": "09:00",
        "exchanges": [{"id": "binance", "api_key": "key", "api_secret": "secret"}],
        "schedules": [
            {"exchange_id": "binance", "pair": "BTC/USDT", "amount": 50.0, "every": 1, "unit": "seconds"}
        ],
    }
    config_file = tmp_path / "config.json"
    config_file.write_text(json.dumps(config_data))

    with pytest.raises(Exception):
        load_config(str(config_file))


# ── day_of_month validation ─────────────────────────────────────────────────

def test_invalid_day_of_month():
    with pytest.raises(Exception):
        AppConfig(
            uuid="default",
            buy_time="09:00",
            exchanges=[{"id": "binance", "api_key": "k", "api_secret": "s"}],
            schedules=[
                {
                    "exchange_id": "binance", "pair": "BTC/USDT", "amount": 50.0,
                    "every": 1, "unit": "months", "day_of_month": 32,
                }
            ],
        )


def test_valid_day_of_month_29_30_31():
    """Days 29-31 are valid — months without that day are simply skipped."""
    for day in (29, 30, 31):
        config = AppConfig(
            uuid="default",
            buy_time="09:00",
            exchanges=[{"id": "binance", "api_key": "k", "api_secret": "s"}],
            schedules=[
                {
                    "exchange_id": "binance", "pair": "BTC/USDT", "amount": 50.0,
                    "every": 1, "unit": "months", "day_of_month": day,
                }
            ],
        )
        assert config.schedules[0].day_of_month == day


# ── mutual exclusivity ──────────────────────────────────────────────────────

def test_must_have_every_or_days_of_week():
    """Must set either (every + unit) or days_of_week."""
    with pytest.raises(Exception, match="must set either"):
        ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0)


def test_cannot_have_both_every_and_days_of_week():
    with pytest.raises(Exception, match="cannot set both"):
        ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0,
                       every=1, unit="days", days_of_week=[0, 2])


def test_every_requires_unit():
    with pytest.raises(Exception, match="every and unit must both be set"):
        ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=2)


def test_unit_requires_every():
    with pytest.raises(Exception, match="every and unit must both be set"):
        ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, unit="days")


def test_every_must_be_positive():
    with pytest.raises(Exception):
        ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=0, unit="days")
    with pytest.raises(Exception):
        ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=-1, unit="days")


# ── days_of_week validation ─────────────────────────────────────────────────

def test_days_of_week_empty_list_rejected():
    with pytest.raises(Exception, match="must not be empty"):
        ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, days_of_week=[])


def test_days_of_week_invalid_day_rejected():
    with pytest.raises(Exception):
        ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, days_of_week=[0, 7])


def test_valid_days_of_week():
    s = ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, days_of_week=[0, 2, 4])
    assert s.days_of_week == [0, 2, 4]


# ── buy_time ────────────────────────────────────────────────────────────────

def _make_config(**kwargs):
    return AppConfig(
        uuid="default",
        exchanges=[{"id": "binance", "api_key": "k", "api_secret": "s"}],
        schedules=[{"exchange_id": "binance", "pair": "BTC/USDT", "amount": 50.0, "every": 1, "unit": "days"}],
        **kwargs,
    )


def test_buy_time_auto_assigned_when_omitted():
    config = _make_config()
    assert config.buy_time is not None
    parts = config.buy_time.split(":")
    assert len(parts) == 2
    assert 0 <= int(parts[0]) <= 23
    assert 0 <= int(parts[1]) <= 59


def test_explicit_buy_time_is_preserved():
    config = _make_config(buy_time="14:30")
    assert config.buy_time == "14:30"


def test_invalid_buy_time_rejected():
    with pytest.raises(Exception):
        _make_config(buy_time="25:00")
    with pytest.raises(Exception):
        _make_config(buy_time="abc")


# ── is_sub_daily property ───────────────────────────────────────────────────

def test_is_sub_daily_true_for_hours():
    s = ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=4, unit="hours")
    assert s.is_sub_daily is True


def test_is_sub_daily_false_for_days():
    s = ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=1, unit="days")
    assert s.is_sub_daily is False


def test_is_sub_daily_false_for_days_of_week():
    s = ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, days_of_week=[0, 2])
    assert s.is_sub_daily is False


# ── schedule.key ─────────────────────────────────────────────────────────────

def test_schedule_key_interval():
    s = ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, every=1, unit="days")
    assert s.key == "binance:BTC-USDT:1:days"


def test_schedule_key_days_of_week():
    s = ScheduleConfig(exchange_id="binance", pair="BTC/USDT", amount=50.0, days_of_week=[0, 2, 4])
    assert s.key == "binance:BTC-USDT:dow:0,2,4"
