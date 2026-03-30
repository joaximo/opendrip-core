from celery import Celery
from celery.signals import worker_init, worker_ready

from opendrip.config.settings import Settings

settings = Settings()


@worker_init.connect
def on_worker_init(**kwargs):
    from opendrip.logging import setup_logging
    setup_logging()
    if settings.sentry_dsn:
        import sentry_sdk
        sentry_sdk.init(dsn=settings.sentry_dsn, traces_sample_rate=0.1)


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
    worker_prefetch_multiplier=1,       # One task at a time (buys shouldn't overlap)
    worker_max_memory_per_child=524288, # Recycle at 512MB — auto-scales with load
    worker_concurrency=settings.worker_concurrency,

    # Task reliability
    task_acks_late=True,                # Ack after completion, not before
    task_reject_on_worker_lost=True,    # Re-queue if worker crashes

    # Result expiration — results are never polled by application code; keep only
    # long enough for ad-hoc debugging via Celery inspect tools.
    result_expires=300,                 # Expire task results after 5 minutes

    # Route dispatcher to its own queue so buy tasks can't starve it
    task_routes={
        "opendrip.scheduling.tasks.dispatch_schedules": {"queue": "dispatcher"},
    },
)
