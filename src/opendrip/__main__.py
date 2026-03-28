"""
opendrip-core entrypoint.

Usage:
    python -m opendrip          # Prints help
    python -m opendrip beat     # Starts Celery Beat (reads config.yaml, schedules tasks)
    python -m opendrip worker   # Starts Celery Worker (executes buy tasks)
"""
import sys

import sentry_sdk

from opendrip.config.settings import Settings
from opendrip.logging import setup_logging


def main():
    setup_logging()
    settings = Settings()

    if settings.sentry_dsn:
        sentry_sdk.init(dsn=settings.sentry_dsn, traces_sample_rate=0.1)

    command = sys.argv[1] if len(sys.argv) > 1 else "help"

    match command:
        case "beat":
            _start_beat()

        case "worker":
            import os
            os.execvp("celery", [
                "celery", "-A", "opendrip.scheduling.app", "worker",
                "--loglevel", settings.log_level.lower(),
                "--concurrency", str(settings.worker_concurrency),
            ])

        case _:
            print("OpenDrip Core — Recurring crypto purchase scheduler")
            print()
            print("Usage:")
            print("  python -m opendrip beat     Start the scheduler (reads config.yaml)")
            print("  python -m opendrip worker   Start the task worker (executes buys)")
            print()
            print("Or use Docker Compose:")
            print("  docker compose up -d")


def _start_beat():
    """Start Celery Beat with the static dispatcher schedule."""
    from opendrip.scheduling.app import celery_app
    from opendrip.scheduling.beat import BEAT_SCHEDULE

    import structlog
    log = structlog.get_logger()

    celery_app.conf.beat_schedule = BEAT_SCHEDULE
    log.info("beat_started", schedule=list(BEAT_SCHEDULE.keys()))

    settings = Settings()

    if settings.health_check_enabled:
        from opendrip.health import start_health_server
        start_health_server(settings.health_check_port)

    # Start Celery Beat in-process so beat_schedule set above is used
    celery_app.Beat(
        loglevel=settings.log_level.lower(),
        schedule="/data/celerybeat-schedule",
    ).run()


if __name__ == "__main__":
    main()
