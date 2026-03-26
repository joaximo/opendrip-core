from celery.schedules import crontab

from opendrip.config.models import ScheduleConfig


def build_beat_schedule(schedules: dict[str, ScheduleConfig]) -> dict:
    """
    Convert config.yaml schedules into a Celery Beat schedule dict.

    Returns a dict suitable for celery_app.conf.beat_schedule.
    """
    beat_schedule = {}

    for name, schedule in schedules.items():
        hour, minute = map(int, schedule.time.split(":"))
        cron = _frequency_to_crontab(schedule, hour, minute)

        beat_schedule[f"buy-{name}"] = {
            "task": "opendrip.scheduling.tasks.execute_buy",
            "schedule": cron,
            "args": [name],
        }

    return beat_schedule


def _frequency_to_crontab(schedule: ScheduleConfig, hour: int, minute: int) -> crontab:
    """Convert a frequency + time into a Celery crontab."""
    match schedule.frequency:
        case "daily":
            return crontab(hour=hour, minute=minute)

        case "weekly":
            dow = (schedule.day_of_week + 1) % 7
            return crontab(hour=hour, minute=minute, day_of_week=dow)

        case "biweekly":
            # Celery doesn't natively support biweekly. Use weekly crontab
            # and skip every other execution in the task itself.
            dow = (schedule.day_of_week + 1) % 7
            return crontab(hour=hour, minute=minute, day_of_week=dow)

        case "monthly":
            return crontab(hour=hour, minute=minute, day_of_month=schedule.day_of_month)

        case _:
            raise ValueError(f"Unknown frequency: {schedule.frequency}")
