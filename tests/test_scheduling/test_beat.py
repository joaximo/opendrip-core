from datetime import date, datetime, timezone

import pytest

from opendrip.config.models import ScheduleConfig
from opendrip.scheduling.beat import BEAT_SCHEDULE, should_fire


BUY_TIME = "09:30"


def _schedule(**kwargs) -> ScheduleConfig:
    defaults = dict(exchange="x", pair="BTC/USDT", amount=50.0)
    defaults.update(kwargs)
    return ScheduleConfig(**defaults)


def _dt(year=2024, month=1, day=1, hour=9, minute=30) -> datetime:
    """2024-01-01 is a Monday (weekday=0)."""
    return datetime(year, month, day, hour, minute, tzinfo=timezone.utc)


# ── BEAT_SCHEDULE shape ──────────────────────────────────────────────────────

def test_beat_schedule_has_single_dispatcher_entry():
    assert len(BEAT_SCHEDULE) == 1
    assert "dispatcher" in BEAT_SCHEDULE


def test_beat_schedule_dispatcher_points_to_correct_task():
    assert BEAT_SCHEDULE["dispatcher"]["task"] == "opendrip.scheduling.tasks.dispatch_schedules"


# ── unit=hours, every=1 ─────────────────────────────────────────────────────

def test_hourly_fires_at_correct_minute():
    s = _schedule(every=1, unit="hours")
    assert should_fire(s, _dt(hour=9, minute=30), BUY_TIME)
    assert should_fire(s, _dt(hour=23, minute=30), BUY_TIME)
    assert should_fire(s, _dt(hour=0, minute=30), BUY_TIME)


def test_hourly_does_not_fire_at_wrong_minute():
    s = _schedule(every=1, unit="hours")
    assert not should_fire(s, _dt(hour=9, minute=31), BUY_TIME)
    assert not should_fire(s, _dt(hour=9, minute=0), BUY_TIME)


# ── unit=hours, every=4 ─────────────────────────────────────────────────────

def test_every_4_hours_fires_at_correct_hours():
    """buy_hour=9, every=4 → fires at hours where (hour - 9) % 4 == 0:
    i.e., hours 1, 5, 9, 13, 17, 21."""
    s = _schedule(every=4, unit="hours")
    for h in (1, 5, 9, 13, 17, 21):
        assert should_fire(s, _dt(hour=h, minute=30), BUY_TIME), f"should fire at hour {h}"


def test_every_4_hours_does_not_fire_at_wrong_hours():
    s = _schedule(every=4, unit="hours")
    for h in (0, 2, 3, 4, 6, 7, 8, 10, 11, 12, 14, 15, 16, 18, 19, 20, 22, 23):
        assert not should_fire(s, _dt(hour=h, minute=30), BUY_TIME), f"should not fire at hour {h}"


# ── unit=days, every=1 ──────────────────────────────────────────────────────

def test_daily_fires_at_correct_time():
    s = _schedule(every=1, unit="days")
    assert should_fire(s, _dt(hour=9, minute=30), BUY_TIME)


def test_daily_does_not_fire_at_wrong_hour():
    s = _schedule(every=1, unit="days")
    assert not should_fire(s, _dt(hour=10, minute=30), BUY_TIME)


def test_daily_does_not_fire_at_wrong_minute():
    s = _schedule(every=1, unit="days")
    assert not should_fire(s, _dt(hour=9, minute=31), BUY_TIME)


# ── unit=days, every=3 ──────────────────────────────────────────────────────

def test_every_3_days_fires_on_correct_days():
    """ref=2024-01-01, delta=0 → 0%3==0 (fires), delta=3 → 3%3==0 (fires)."""
    s = _schedule(every=3, unit="days", start_date=date(2024, 1, 1))
    assert should_fire(s, _dt(day=1, hour=9, minute=30), BUY_TIME)   # delta=0
    assert should_fire(s, _dt(day=4, hour=9, minute=30), BUY_TIME)   # delta=3


def test_every_3_days_does_not_fire_on_wrong_days():
    s = _schedule(every=3, unit="days", start_date=date(2024, 1, 1))
    assert not should_fire(s, _dt(day=2, hour=9, minute=30), BUY_TIME)  # delta=1
    assert not should_fire(s, _dt(day=3, hour=9, minute=30), BUY_TIME)  # delta=2


def test_every_3_days_with_custom_start_date():
    """start_date shifts the reference: fires on day 2, 5, 8..."""
    s = _schedule(every=3, unit="days", start_date=date(2024, 1, 2))
    assert should_fire(s, _dt(day=2, hour=9, minute=30), BUY_TIME)   # delta=0
    assert should_fire(s, _dt(day=5, hour=9, minute=30), BUY_TIME)   # delta=3
    assert not should_fire(s, _dt(day=1, hour=9, minute=30), BUY_TIME)  # delta=-1, (-1)%3=2


# ── unit=weeks, every=1 ─────────────────────────────────────────────────────

def test_weekly_fires_on_correct_weekday_and_time():
    # 2024-01-01 is a Monday, day_of_week=0
    s = _schedule(every=1, unit="weeks", day_of_week=0)
    assert should_fire(s, _dt(day=1, hour=9, minute=30), BUY_TIME)   # Monday


def test_weekly_does_not_fire_on_wrong_weekday():
    s = _schedule(every=1, unit="weeks", day_of_week=0)
    # 2024-01-02 is Tuesday
    assert not should_fire(s, _dt(day=2, hour=9, minute=30), BUY_TIME)


def test_weekly_does_not_fire_at_wrong_time():
    s = _schedule(every=1, unit="weeks", day_of_week=0)
    assert not should_fire(s, _dt(day=1, hour=10, minute=30), BUY_TIME)


# ── unit=weeks, every=2 (replaces biweekly) ─────────────────────────────────

def test_biweekly_fires_on_correct_weeks():
    """every=2 weeks, ref=2024-01-01 (Monday). Week 0 fires, week 1 skips, week 2 fires."""
    s = _schedule(every=2, unit="weeks", day_of_week=0, start_date=date(2024, 1, 1))
    assert should_fire(s, _dt(day=1, hour=9, minute=30), BUY_TIME)    # week 0
    assert not should_fire(s, _dt(day=8, hour=9, minute=30), BUY_TIME)  # week 1
    assert should_fire(s, _dt(day=15, hour=9, minute=30), BUY_TIME)   # week 2


def test_biweekly_does_not_fire_on_wrong_day():
    s = _schedule(every=2, unit="weeks", day_of_week=0, start_date=date(2024, 1, 1))
    assert not should_fire(s, _dt(day=2, hour=9, minute=30), BUY_TIME)  # Tuesday


# ── unit=months, every=1 ────────────────────────────────────────────────────

def test_monthly_fires_on_correct_day_and_time():
    s = _schedule(every=1, unit="months", day_of_month=15)
    assert should_fire(s, _dt(day=15, hour=9, minute=30), BUY_TIME)


def test_monthly_does_not_fire_on_wrong_day():
    s = _schedule(every=1, unit="months", day_of_month=15)
    assert not should_fire(s, _dt(day=14, hour=9, minute=30), BUY_TIME)
    assert not should_fire(s, _dt(day=16, hour=9, minute=30), BUY_TIME)


def test_monthly_does_not_fire_at_wrong_time():
    s = _schedule(every=1, unit="months", day_of_month=15)
    assert not should_fire(s, _dt(day=15, hour=10, minute=30), BUY_TIME)


# ── unit=months, every=2 ────────────────────────────────────────────────────

def test_every_2_months_fires_correctly():
    """ref=2024-01-01. Jan (month_diff=0) fires, Feb (1) skips, Mar (2) fires."""
    s = _schedule(every=2, unit="months", day_of_month=1, start_date=date(2024, 1, 1))
    assert should_fire(s, _dt(month=1, day=1, hour=9, minute=30), BUY_TIME)   # diff=0
    assert not should_fire(s, _dt(month=2, day=1, hour=9, minute=30), BUY_TIME)  # diff=1
    assert should_fire(s, _dt(month=3, day=1, hour=9, minute=30), BUY_TIME)   # diff=2


# ── days_of_week mode ───────────────────────────────────────────────────────

def test_days_of_week_fires_on_listed_days():
    """Mon=0, Wed=2, Fri=4. 2024-01-01 is Mon, 2024-01-03 is Wed, 2024-01-05 is Fri."""
    s = _schedule(days_of_week=[0, 2, 4])
    assert should_fire(s, _dt(day=1, hour=9, minute=30), BUY_TIME)  # Monday
    assert should_fire(s, _dt(day=3, hour=9, minute=30), BUY_TIME)  # Wednesday
    assert should_fire(s, _dt(day=5, hour=9, minute=30), BUY_TIME)  # Friday


def test_days_of_week_does_not_fire_on_unlisted_days():
    s = _schedule(days_of_week=[0, 2, 4])
    assert not should_fire(s, _dt(day=2, hour=9, minute=30), BUY_TIME)  # Tuesday
    assert not should_fire(s, _dt(day=4, hour=9, minute=30), BUY_TIME)  # Thursday


def test_days_of_week_does_not_fire_at_wrong_time():
    s = _schedule(days_of_week=[0, 2, 4])
    assert not should_fire(s, _dt(day=1, hour=10, minute=30), BUY_TIME)


# ── unknown unit ────────────────────────────────────────────────────────────

def test_unknown_unit_returns_false():
    s = _schedule(every=1, unit="days")
    object.__setattr__(s, "unit", "quarters")
    object.__setattr__(s, "days_of_week", None)
    assert not should_fire(s, _dt(), BUY_TIME)
