from celery.schedules import crontab

from opendrip.config.models import ScheduleConfig
from opendrip.scheduling.beat import build_beat_schedule


def test_daily_schedule():
    schedules = {
        "daily-btc": ScheduleConfig(
            exchange="test", pair="BTC/USDT", amount=50.0,
            frequency="daily", time="09:30",
        )
    }

    result = build_beat_schedule(schedules)

    assert "buy-daily-btc" in result
    entry = result["buy-daily-btc"]
    assert entry["task"] == "opendrip.scheduling.tasks.execute_buy"
    assert entry["args"] == ["daily-btc"]
    assert entry["schedule"] == crontab(hour=9, minute=30)


def test_weekly_schedule():
    schedules = {
        "weekly-btc": ScheduleConfig(
            exchange="test", pair="BTC/USDT", amount=50.0,
            frequency="weekly", day_of_week=4, time="14:00",
        )
    }

    result = build_beat_schedule(schedules)

    entry = result["buy-weekly-btc"]
    assert entry["schedule"] == crontab(hour=14, minute=0, day_of_week=5)


def test_monthly_schedule():
    schedules = {
        "monthly-btc": ScheduleConfig(
            exchange="test", pair="BTC/USDT", amount=100.0,
            frequency="monthly", day_of_month=15, time="08:00",
        )
    }

    result = build_beat_schedule(schedules)

    entry = result["buy-monthly-btc"]
    assert entry["schedule"] == crontab(hour=8, minute=0, day_of_month=15)


def test_biweekly_uses_weekly_crontab():
    schedules = {
        "biweekly-btc": ScheduleConfig(
            exchange="test", pair="BTC/USDT", amount=50.0,
            frequency="biweekly", day_of_week=0, time="09:00",
        )
    }

    result = build_beat_schedule(schedules)

    entry = result["buy-biweekly-btc"]
    # Biweekly fires weekly; the task itself handles skipping
    assert entry["schedule"] == crontab(hour=9, minute=0, day_of_week=1)


def test_multiple_schedules():
    schedules = {
        "s1": ScheduleConfig(exchange="x", pair="BTC/USDT", amount=50.0, frequency="daily", time="09:00"),
        "s2": ScheduleConfig(exchange="x", pair="ETH/USDT", amount=25.0, frequency="weekly", time="10:00"),
    }

    result = build_beat_schedule(schedules)

    assert len(result) == 2
    assert "buy-s1" in result
    assert "buy-s2" in result
