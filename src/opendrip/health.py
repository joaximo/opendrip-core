import json
import threading
from http.server import HTTPServer, BaseHTTPRequestHandler

import redis
import structlog

from opendrip.config.settings import Settings

logger = structlog.get_logger()

_health_redis: redis.Redis | None = None


def _get_health_redis() -> redis.Redis:
    global _health_redis
    if _health_redis is None:
        _health_redis = redis.Redis.from_url(Settings().redis_url)
    return _health_redis


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/healthz":
            self.send_response(404)
            self.end_headers()
            return

        checks = {}
        healthy = True

        try:
            _get_health_redis().ping()
            checks["redis"] = "ok"
        except Exception as e:
            global _health_redis
            _health_redis = None
            checks["redis"] = str(e)
            healthy = False

        status = 200 if healthy else 503
        body = json.dumps({"status": "healthy" if healthy else "unhealthy", "checks": checks})
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body.encode())

    def log_message(self, format, *args):
        pass  # Suppress default stderr logging


def start_health_server(port: int = 8080) -> HTTPServer:
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logger.info("health_server_started", port=port)
    return server
