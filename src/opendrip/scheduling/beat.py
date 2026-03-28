from datetime import date, datetime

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
            return (
                now.minute == buy_minute
                and (now.hour - buy_hour) % schedule.every == 0
            )

        case "days":
            return (
                now.hour == buy_hour
                and now.minute == buy_minute
                and (now.date() - ref).days % schedule.every == 0
            )

        case "weeks":
            return (
                now.hour == buy_hour
                and now.minute == buy_minute
                and now.weekday() == schedule.day_of_week
                and ((now.date() - ref).days // 7) % schedule.every == 0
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
