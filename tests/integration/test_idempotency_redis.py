"""Integration tests for Redis-backed idempotency keys."""

import time

import pytest

pytestmark = pytest.mark.integration


def test_set_nx_succeeds_first_time(redis_client):
    assert redis_client.set("idem:test:key", "task-1", nx=True, ex=60) is True


def test_set_nx_fails_second_time(redis_client):
    redis_client.set("idem:test:key", "task-1", nx=True, ex=60)
    assert redis_client.set("idem:test:key", "task-2", nx=True, ex=60) is None


def test_ttl_expiry_allows_re_execution(redis_client):
    redis_client.set("idem:test:key", "task-1", nx=True, ex=1)
    time.sleep(1.5)
    assert redis_client.set("idem:test:key", "task-2", nx=True, ex=60) is True


def test_different_users_get_different_keys(redis_client):
    assert redis_client.set("idem:alice:btc", "task-1", nx=True, ex=60) is True
    assert redis_client.set("idem:bob:btc", "task-2", nx=True, ex=60) is True
    assert redis_client.get("idem:alice:btc") == "task-1"
    assert redis_client.get("idem:bob:btc") == "task-2"


def test_delete_releases_key(redis_client):
    redis_client.set("idem:test:key", "task-1", nx=True, ex=60)
    redis_client.delete("idem:test:key")
    assert redis_client.set("idem:test:key", "task-2", nx=True, ex=60) is True
