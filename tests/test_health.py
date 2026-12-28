import json
from unittest.mock import MagicMock
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

import opendrip.health
import opendrip.metrics  # noqa: F401  registers the metrics served by /metrics
from opendrip.config.settings import settings
from opendrip.health import start_health_server


@pytest.fixture
def redis_mock(monkeypatch):
    """The Redis client used by /healthz, with an empty result cache."""
    client = MagicMock()
    monkeypatch.setattr(opendrip.health, "get_redis", lambda: client)
    monkeypatch.setattr(opendrip.health, "_health_cache", {"result": None, "timestamp": 0.0})
    monkeypatch.setattr(settings, "redis_broker_url", settings.redis_url)
    return client


@pytest.fixture
def server_url():
    server = start_health_server(port=0)
    yield f"http://localhost:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


def test_healthz_returns_200_when_redis_healthy(redis_mock, server_url):
    with urlopen(f"{server_url}/healthz", timeout=5) as resp:
        assert resp.status == 200
        body = json.loads(resp.read())
    assert body == {"status": "healthy", "checks": {"redis": "ok"}}


def test_healthz_returns_503_when_redis_down(redis_mock, server_url):
    redis_mock.ping.side_effect = ConnectionError("redis://:s3cret@redis:6379 refused")

    with pytest.raises(HTTPError) as exc_info:
        urlopen(f"{server_url}/healthz", timeout=5)

    assert exc_info.value.code == 503
    body = exc_info.value.read().decode()
    assert json.loads(body) == {"status": "unhealthy", "checks": {"redis": "error"}}
    assert "s3cret" not in body  # Redis errors can contain the password


def test_metrics_returns_200(server_url):
    with urlopen(f"{server_url}/metrics", timeout=5) as resp:
        assert resp.status == 200
        assert "opendrip_buy_total" in resp.read().decode()


def test_non_healthz_path_returns_404(server_url):
    with pytest.raises(HTTPError) as exc_info:
        urlopen(f"{server_url}/other", timeout=5)
    assert exc_info.value.code == 404
