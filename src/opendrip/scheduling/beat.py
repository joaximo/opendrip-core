from datetime import date, datetime, timedelta

from opendrip.config.models import ScheduleConfig

# Beat owns exactly one static entry: the dispatcher fires every minute.
# The dispatcher reads config and enqueues execute_buy for each schedule
# that should fire in the current minute — no Beat restart ever needed.
BEAT_SCHEDULE = {
    "dispatcher": {
        "task": "opendrip.scheduling.tasks.dispatch_schedules",
        "schedule": 60.0,  # every 60 seconds
    }
}

# Reference date for interval math when start_date is not set.
# 2024-01-01 is a Monday — a sensible default anchor.
_DEFAULT_REF = date(2024, 1, 1)


def should_fire(schedule: ScheduleConfig, now: datetime, buy_time: str) -> bool:
    """Return True if this schedule should fire in the current minute.

    Uses the global buy_time (HH:MM) to determine when buys execute.
    For sub-daily intervals (unit=hours), only the minute component is
    used. For all other modes, both hour and minute must match.
    """
    buy_hour, buy_minute = map(int, buy_time.split(":"))

    # Mode: specific days of the week
    if schedule.days_of_week is not None:
        return (
            now.hour == buy_hour
            and now.minute == buy_minute
            and now.weekday() in schedule.days_of_week
        )

    # Mode: interval-based (every N units)
    ref = schedule.start_date or _DEFAULT_REF

    match schedule.unit:
        case "hours":
            # Count elapsed hours from a fixed reference point aligned to buy_hour.
            # The naive (now.hour - buy_hour) % every formula breaks for values of
            # every that don't divide 24: Python modulo wraps hours 0-23 instead of
            # counting continuously across days, giving wrong results for e.g. every=5.
            ref_dt = datetime(ref.year, ref.month, ref.day, buy_hour, 0, tzinfo=now.tzinfo)
            elapsed_hours = int((now - ref_dt).total_seconds() // 3600)
            return (
                now.minute == buy_minute
                and elapsed_hours % schedule.every == 0
            )

        case "days":
            return (
                now.hour == buy_hour
                and now.minute == buy_minute
                and (now.date() - ref).days % schedule.every == 0
            )

        case "weeks":
            # Anchor the week count to the first occurrence of day_of_week on or
            # after ref. Without this, the count is relative to ref's weekday,
            # so "every 2 weeks on Friday" fires on different Fridays depending
            # on how ref's Monday aligns to that Friday.
            days_to_first = (schedule.day_of_week - ref.weekday()) % 7
            first_occurrence = ref + timedelta(days=days_to_first)
            weeks_elapsed = (now.date() - first_occurrence).days // 7
            return (
                now.hour == buy_hour
                and now.minute == buy_minute
                and now.weekday() == schedule.day_of_week
                and weeks_elapsed % schedule.every == 0
            )

        case "months":
            return (
                now.hour == buy_hour
                and now.minute == buy_minute
                and now.day == schedule.day_of_month
                and (
                    (now.year - ref.year) * 12 + (now.month - ref.month)
                ) % schedule.every == 0
            )

        case _:
            return False
