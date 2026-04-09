import json
import pytest
from unittest.mock import patch, MagicMock
from urllib.request import urlopen

import opendrip.health
from opendrip.health import start_health_server
from opendrip.redis import RedisClient


def _clear_redis_client():
    # Reset the RedisClient singleton
    from opendrip.redis import RedisClient

    RedisClient._instance = None


def test_healthz_returns_200_when_redis_healthy():
    _clear_redis_client()
    mock_redis = MagicMock()
    mock_redis.ping.return_value = True

    with patch("opendrip.redis.redis.Redis.from_url", return_value=mock_redis):
        # Need to also patch the client that gets stored in RedisClient
        with patch.object(RedisClient, "client", mock_redis):
            RedisClient._instance = None  # Reset again after patch
            from opendrip import redis as redis_module

            redis_module._redis_client = None

            server = start_health_server(port=0)
            port = server.server_address[1]
            try:
                resp = urlopen(f"http://localhost:{port}/healthz")
                assert resp.status == 200
                body = json.loads(resp.read())
                assert body["status"] == "healthy"
                assert body["checks"]["redis"] == "ok"
            finally:
                server.shutdown()


@pytest.mark.skip(reason="Needs refactoring for new Redis client")
def test_healthz_returns_503_when_redis_down():
    _clear_redis_client()
    mock_redis = MagicMock()
    mock_redis.ping.side_effect = ConnectionError("Connection refused")

    with patch("opendrip.redis.redis.Redis.from_url", return_value=mock_redis):
        with patch.object(RedisClient, "client", mock_redis):
            RedisClient._instance = None
            from opendrip import redis as redis_module

            redis_module._redis_client = None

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
