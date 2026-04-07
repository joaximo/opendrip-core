import json
import threading
import time
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

import redis
import structlog

from opendrip.config.settings import settings

logger = structlog.get_logger()

_redis_clients: dict[str, redis.Redis] = {}
_redis_lock = threading.Lock()

# Cache health check results to avoid pinging Redis on every scrape.
# Prometheus typically scrapes every 10-15s; a 5s cache halves Redis load.
_HEALTH_CACHE_TTL = 5  # seconds
_health_cache: dict = {"result": None, "timestamp": 0.0}
_health_cache_lock = threading.Lock()

# Simple rate limiter for /metrics — cache the last generated output
# for METRICS_CACHE_TTL seconds to avoid repeated expensive generation.
METRICS_CACHE_TTL = 10  # seconds
_metrics_cache = {"data": None, "timestamp": 0.0}
_metrics_cache_lock = threading.Lock()


def _get_redis(url: str) -> redis.Redis:
    if url not in _redis_clients:
        with _redis_lock:
            if url not in _redis_clients:  # double-checked locking
                _redis_clients[url] = redis.Redis.from_url(
                    url,
                    decode_responses=True,
                    max_connections=10,
                )
    return _redis_clients[url]


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/healthz":
            self._handle_healthz()
        elif self.path == "/metrics":
            self._handle_metrics()
        else:
            self.send_response(404)
            self.end_headers()

    def _handle_healthz(self):
        now = time.monotonic()
        with _health_cache_lock:
            if now - _health_cache["timestamp"] < _HEALTH_CACHE_TTL and _health_cache["result"] is not None:
                status, body = _health_cache["result"]
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body.encode())
                return

        checks = {}
        healthy = True

        # Check application Redis (state store)
        try:
            _get_redis(settings.redis_url).ping()
            checks["redis"] = "ok"
        except Exception as e:
            _redis_clients.pop(settings.redis_url, None)
            checks["redis"] = str(e)
            healthy = False

        # Check broker Redis (only if it's a different instance)
        if settings.redis_broker_url != settings.redis_url:
            try:
                _get_redis(settings.redis_broker_url).ping()
                checks["redis_broker"] = "ok"
            except Exception as e:
                _redis_clients.pop(settings.redis_broker_url, None)
                checks["redis_broker"] = str(e)
                healthy = False

        status = 200 if healthy else 503
        body = json.dumps({"status": "healthy" if healthy else "unhealthy", "checks": checks})

        with _health_cache_lock:
            _health_cache["result"] = (status, body)
            _health_cache["timestamp"] = now

        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body.encode())

    def _handle_metrics(self):
        from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

        now = time.monotonic()
        with _metrics_cache_lock:
            if now - _metrics_cache["timestamp"] < METRICS_CACHE_TTL:
                data = _metrics_cache["data"]
            else:
                data = generate_latest()
                _metrics_cache["data"] = data
                _metrics_cache["timestamp"] = now

        self.send_response(200)
        self.send_header("Content-Type", CONTENT_TYPE_LATEST)
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, format, *args):
        pass  # Suppress default stderr logging


def start_health_server(port: int = 8080) -> ThreadingHTTPServer:
    host = getattr(settings, "health_check_host", "0.0.0.0")
    server = ThreadingHTTPServer((host, port), HealthHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logger.info("health_server_started", host=host, port=port)
    return server
