import json
from unittest.mock import patch, MagicMock
from urllib.request import urlopen

import opendrip.health
from opendrip.health import start_health_server


def _clear_redis_cache():
    opendrip.health._redis_clients.clear()


def test_healthz_returns_200_when_redis_healthy():
    _clear_redis_cache()
    mock_redis = MagicMock()
    mock_redis.ping.return_value = True

    with patch("opendrip.health.redis.Redis.from_url", return_value=mock_redis):
        server = start_health_server(port=0)  # OS picks a free port
        port = server.server_address[1]
        try:
            resp = urlopen(f"http://localhost:{port}/healthz")
            assert resp.status == 200
            body = json.loads(resp.read())
            assert body["status"] == "healthy"
            assert body["checks"]["redis"] == "ok"
        finally:
            server.shutdown()


def test_healthz_returns_503_when_redis_down():
    _clear_redis_cache()
    mock_redis = MagicMock()
    mock_redis.ping.side_effect = ConnectionError("Connection refused")

    with patch("opendrip.health.redis.Redis.from_url", return_value=mock_redis):
        server = start_health_server(port=0)
        port = server.server_address[1]
        try:
            from urllib.error import HTTPError
            try:
                urlopen(f"http://localhost:{port}/healthz")
                assert False, "Expected HTTPError"
            except HTTPError as e:
                assert e.code == 503
                body = json.loads(e.read())
                assert body["status"] == "unhealthy"
                assert "Connection refused" in body["checks"]["redis"]
        finally:
            server.shutdown()


def test_metrics_returns_200():
    server = start_health_server(port=0)
    port = server.server_address[1]
    try:
        resp = urlopen(f"http://localhost:{port}/metrics")
        assert resp.status == 200
        body = resp.read().decode()
        assert "opendrip_buy_total" in body or "process_" in body
    finally:
        server.shutdown()


def test_non_healthz_path_returns_404():
    server = start_health_server(port=0)
    port = server.server_address[1]
    try:
        from urllib.error import HTTPError
        try:
            urlopen(f"http://localhost:{port}/other")
            assert False, "Expected HTTPError"
        except HTTPError as e:
            assert e.code == 404
    finally:
        server.shutdown()
