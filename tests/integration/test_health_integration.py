"""Integration tests for health endpoint with real Redis."""

import json
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest
import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

import opendrip.health
from opendrip.config.settings import settings
from opendrip.health import start_health_server

pytestmark = pytest.mark.integration


@pytest.fixture
def health_url(monkeypatch):
    """Start a health server backed by the given Redis client, with an empty result cache."""
    servers = []

    def _start(client):
        monkeypatch.setattr(opendrip.health, "get_redis", lambda: client)
        monkeypatch.setattr(opendrip.health, "_health_cache", {"result": None, "timestamp": 0.0})
        # One Redis for state and broker, so only the client above is checked
        monkeypatch.setattr(settings, "redis_broker_url", settings.redis_url)
        server = start_health_server(port=0)
        servers.append(server)
        return f"http://localhost:{server.server_address[1]}/healthz"

    yield _start
    for server in servers:
        server.shutdown()
        server.server_close()


def test_healthz_returns_200_with_real_redis(health_url, redis_client):
    with urlopen(health_url(redis_client), timeout=5) as resp:
        assert resp.status == 200
        body = json.loads(resp.read())
    assert body["status"] == "healthy"
    assert body["checks"]["redis"] == "ok"


def test_healthz_returns_503_with_unreachable_redis(health_url):
    client = redis.Redis(host="localhost", port=19999, socket_connect_timeout=1, retry=Retry(NoBackoff(), 0))
    with pytest.raises(HTTPError) as exc_info:
        urlopen(health_url(client), timeout=5)
    assert exc_info.value.code == 503
    body = json.loads(exc_info.value.read())
    assert body["status"] == "unhealthy"
    assert body["checks"]["redis"] == "error"
