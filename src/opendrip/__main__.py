"""
opendrip-core entrypoint.

Usage:
    python -m opendrip          # Prints help
    python -m opendrip preview  # Simulates every schedule once (no keys, no Redis, no orders)
    python -m opendrip beat     # Starts Celery Beat (reads config.json, schedules tasks)
    python -m opendrip worker   # Starts Celery Worker (executes buy tasks)
"""

import contextlib
import signal
import sys

import sentry_sdk

from opendrip.config.settings import settings
from opendrip.logging import setup_logging


def main():
    setup_logging()

    if settings.sentry_dsn:
        sentry_sdk.init(dsn=settings.sentry_dsn, traces_sample_rate=0.1)

    command = sys.argv[1] if len(sys.argv) > 1 else "help"

    match command:
        case "preview":
            from opendrip.preview import run_preview

            sys.exit(run_preview(settings.config_path))

        case "beat":
            _start_beat()

        case "worker":
            import os

            queues = _derive_queues()
            # Accept --queues override from CLI
            if "--queues" in sys.argv:
                idx = sys.argv.index("--queues")
                if idx + 1 < len(sys.argv):
                    queues = sys.argv[idx + 1]
            cmd = [
                "celery",
                "-A",
                "opendrip.scheduling.app",
                "worker",
                "--loglevel",
                settings.log_level.lower(),
                "--concurrency",
                str(settings.worker_concurrency),
                "-Q",
                queues,
            ]
            os.execvp("celery", cmd)  # noqa: S606, S607 — fixed command, found on PATH

        case _:
            print("OpenDrip Core — Recurring crypto purchase scheduler")
            print()
            print("Usage:")
            print("  python -m opendrip preview  Simulate every schedule once (no keys, no orders)")
            print("  python -m opendrip beat     Start the scheduler (reads config.json)")
            print("  python -m opendrip worker   Start the task worker (executes buys)")
            print()
            print("Or use Docker Compose:")
            print("  docker compose up -d")


def _derive_queues() -> str:
    """Build comma-separated queue list from config: dispatcher + buys.<exchange> + DLQ."""
    from opendrip.adapters import get_config_provider

    config = get_config_provider().load(settings.user_id)
    exchange_names = sorted({ec.id for ec in config.exchanges})
    buy_queues = [f"buys.{name}" for name in exchange_names]
    return ",".join(["dispatcher", "buys.dlq"] + buy_queues)


def _start_beat():
    """Start Celery Beat with the static dispatcher schedule."""
    # Ensure adapters are initialized before Beat starts firing tasks.
    # If opendrip-saas already called adapters.configure(), this is a no-op.
    from opendrip.adapters import get_config_provider, get_history_writer, get_user_source
    get_config_provider()
    get_history_writer()
    get_user_source()

    import structlog

    from opendrip.scheduling.app import celery_app
    from opendrip.scheduling.beat import BEAT_SCHEDULE

    log = structlog.get_logger()

    celery_app.conf.beat_schedule = BEAT_SCHEDULE
    log.info("beat_started", schedule=list(BEAT_SCHEDULE.keys()))

    if settings.health_check_enabled:
        from opendrip.health import start_health_server

        start_health_server(settings.health_check_port)

    # Start Celery Beat in-process so beat_schedule set above is used
    beat = celery_app.Beat(
        loglevel=settings.log_level.lower(),
        schedule="/data/celerybeat-schedule",
    )

    # Graceful shutdown: save beat schedule state on SIGTERM so Docker
    # stop/restart doesn't lose track of the last tick times.
    def _save_schedule(signum, frame):
        log.info("beat_shutting_down", signal=signum)
        with contextlib.suppress(Exception):  # Best-effort; corruption is recoverable on next start
            beat.sync()
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _save_schedule)
    signal.signal(signal.SIGINT, _save_schedule)

    beat.run()


if __name__ == "__main__":
    main()
