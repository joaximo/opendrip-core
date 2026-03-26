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
            import subprocess
            subprocess.run([
                "celery", "-A", "opendrip.scheduling.app", "worker",
                "--loglevel", settings.log_level.lower(),
                "--concurrency", "4",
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
    """Load config, build beat schedule, start Celery Beat."""
    from opendrip.config.yaml_config import load_config
    from opendrip.scheduling.app import celery_app
    from opendrip.scheduling.beat import build_beat_schedule

    import structlog
    log = structlog.get_logger()

    config = load_config()
    log.info("config_loaded", exchanges=len(config.exchanges), schedules=len(config.schedules))

    beat_schedule = build_beat_schedule(config.schedules)
    celery_app.conf.beat_schedule = beat_schedule
    log.info("beat_schedule_built", tasks=list(beat_schedule.keys()))

    # Start Celery Beat in-process so beat_schedule set above is used
    settings = Settings()
    celery_app.Beat(
        loglevel=settings.log_level.lower(),
        schedule="/tmp/celerybeat-schedule",
    ).run()


if __name__ == "__main__":
    main()
