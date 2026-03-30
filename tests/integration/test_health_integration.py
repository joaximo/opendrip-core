"""Integration tests for health endpoint with real Redis."""

import json
import os
from unittest.mock import patch
from urllib.request import urlopen

import pytest

import opendrip.health
from opendrip.health import start_health_server

pytestmark = pytest.mark.integration


def test_healthz_returns_200_with_real_redis(redis_url):
    opendrip.health._redis_clients.clear()

    with patch.dict(os.environ, {"REDIS_URL": redis_url, "REDIS_BROKER_URL": redis_url}):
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
            opendrip.health._redis_clients.clear()


def test_healthz_returns_503_with_unreachable_redis():
    opendrip.health._redis_clients.clear()

    bad_url = "redis://localhost:19999/0"
    with patch.dict(os.environ, {"REDIS_URL": bad_url, "REDIS_BROKER_URL": bad_url}):
        server = start_health_server(port=0)
        port = server.server_address[1]
        try:
            from urllib.error import HTTPError
            try:
                urlopen(f"http://localhost:{port}/healthz", timeout=5)
                assert False, "Expected HTTPError"
            except HTTPError as e:
                assert e.code == 503
                body = json.loads(e.read())
                assert body["status"] == "unhealthy"
        finally:
            server.shutdown()
            opendrip.health._redis_clients.clear()
