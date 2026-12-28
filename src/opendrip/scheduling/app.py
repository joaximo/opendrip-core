from celery import Celery
from celery.signals import worker_init, worker_ready

from opendrip.config.settings import settings


@worker_init.connect
def on_worker_init(**kwargs):
    from opendrip.logging import setup_logging

    setup_logging()
    if settings.dry_run:
        import structlog

        structlog.get_logger().warning("dry_run_enabled", hint="No real orders. Set DRY_RUN=false in .env to go live")
    if settings.sentry_dsn:
        import sentry_sdk

        sentry_sdk.init(dsn=settings.sentry_dsn, traces_sample_rate=0.1)

    # Ensure adapters are initialized before any task runs.
    # If opendrip-saas (or any custom startup) already called
    # adapters.configure(), this is a no-op (lazy init is skipped).
    # For self-hosted deployments, this registers the file-based defaults.
    from opendrip.adapters import get_config_provider, get_history_writer, get_user_source
    get_config_provider()
    get_history_writer()
    get_user_source()

    try:
        from opendrip.metrics import CIRCUIT_BREAKER_STATE
        from opendrip.redis import get_redis

        r = get_redis()
        for key in r.scan_iter("cb:exchange:*:opened"):
            exchange = key.split(":")[2]
            CIRCUIT_BREAKER_STATE.labels(exchange=exchange).set(1)
    except Exception:  # noqa: S110
        pass  # Non-critical — gauge will correct itself on next transition


@worker_ready.connect
def on_worker_ready(**kwargs):
    if settings.health_check_enabled:
        from opendrip.health import start_health_server

        start_health_server(settings.health_check_port)


celery_app = Celery(
    "opendrip",
    broker=settings.redis_broker_url,
    backend=settings.redis_broker_url,
    include=["opendrip.scheduling.tasks"],
)

celery_app.conf.update(
    # Serialization
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    # Timezone
    timezone="UTC",
    enable_utc=True,
    # Worker settings
    worker_prefetch_multiplier=1,  # One task at a time (buys shouldn't overlap)
    worker_max_memory_per_child=524288,  # Recycle at 512MB — auto-scales with load
    worker_concurrency=settings.worker_concurrency,
    # Task reliability
    task_acks_late=True,  # Ack after completion, not before
    task_reject_on_worker_lost=True,  # Re-queue if worker crashes
    # Result expiration — results are never polled by application code; keep only
    # long enough for ad-hoc debugging via Celery inspect tools.
    result_expires=300,  # Expire task results after 5 minutes
    # Route dispatcher to its own queue so buy tasks can't starve it
    task_routes={
        "opendrip.scheduling.tasks.dispatch_schedules": {"queue": "dispatcher"},
    },
    # Dead-letter queue — failed tasks after max retries are published to
    # buys.dlq via Redis LPUSH (not Celery routing) for admin review.
)
