import pytest
import yaml

from opendrip.config.models import AppConfig
from opendrip.config.yaml_config import load_config


def test_load_valid_config(tmp_path, sample_config):
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml.dump(sample_config))

    config = load_config(str(config_file))

    assert "test-binance" in config.exchanges
    assert "test-btc" in config.schedules
    assert config.exchanges["test-binance"].exchange == "binance"
    assert config.schedules["test-btc"].pair == "BTC/USDT"


def test_missing_config_file():
    with pytest.raises(FileNotFoundError):
        load_config("nonexistent.yaml")


def test_invalid_exchange_reference(tmp_path):
    config_data = {
        "exchanges": {
            "my-exchange": {
                "exchange": "binance",
                "api_key": "key",
                "api_secret": "secret",
            }
        },
        "schedules": {
            "test-schedule": {
                "exchange": "nonexistent",
                "pair": "BTC/USDT",
                "amount": 50.0,
                "frequency": "daily",
                "time": "09:00",
            }
        },
    }
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml.dump(config_data))

    with pytest.raises(ValueError, match="references exchange 'nonexistent'"):
        load_config(str(config_file))


def test_invalid_frequency(tmp_path):
    config_data = {
        "exchanges": {
            "my-exchange": {
                "exchange": "binance",
                "api_key": "key",
                "api_secret": "secret",
            }
        },
        "schedules": {
            "test-schedule": {
                "exchange": "my-exchange",
                "pair": "BTC/USDT",
                "amount": 50.0,
                "frequency": "hourly",
                "time": "09:00",
            }
        },
    }
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml.dump(config_data))

    with pytest.raises(Exception):
        load_config(str(config_file))


def test_invalid_day_of_month():
    with pytest.raises(Exception):
        AppConfig(
            exchanges={
                "ex": {
                    "exchange": "binance",
                    "api_key": "k",
                    "api_secret": "s",
                }
            },
            schedules={
                "sched": {
                    "exchange": "ex",
                    "pair": "BTC/USDT",
                    "amount": 50.0,
                    "frequency": "monthly",
                    "day_of_month": 31,
                    "time": "09:00",
                }
            },
        )
