import threading

import redis
from redis.backoff import ExponentialBackoff
from redis.retry import Retry

from opendrip.config.settings import settings


class RedisClient:
    _instance = None
    _lock = threading.Lock()

    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance

    def __init__(self):
        if self._initialized:
            return

        max_conn = settings.redis_max_connections
        if max_conn <= 0:
            max_conn = max(settings.worker_concurrency * 4, 16)

        retry = Retry(
            ExponentialBackoff(cap=10, base=1),
            retries=3,
            supported_errors=(redis.ConnectionError, redis.TimeoutError),
        )

        self._client = redis.Redis.from_url(
            settings.redis_url,
            decode_responses=True,
            max_connections=max_conn,
            retry=retry,
            retry_on_error=[redis.ConnectionError, redis.TimeoutError],
            health_check_interval=30,
            socket_timeout=5,
            socket_connect_timeout=3,
        )
        self._initialized = True

    @property
    def client(self) -> redis.Redis:
        return self._client

    def ping(self) -> bool:
        return self._client.ping()


_redis_client: RedisClient | None = None
_redis_client_lock = threading.Lock()


def get_redis() -> redis.Redis:
    global _redis_client
    if _redis_client is None:
        with _redis_client_lock:
            if _redis_client is None:
                _redis_client = RedisClient()
    return _redis_client.client
