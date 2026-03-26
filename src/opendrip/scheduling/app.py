from celery import Celery

from opendrip.config.settings import Settings

settings = Settings()

celery_app = Celery(
    "opendrip",
    broker=settings.redis_url,
    backend=settings.redis_url,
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
    worker_max_tasks_per_child=100,     # Prevent memory leaks
    worker_concurrency=4,               # 4 concurrent worker processes

    # Task reliability
    task_acks_late=True,                # Ack after completion, not before
    task_reject_on_worker_lost=True,    # Re-queue if worker crashes
)
