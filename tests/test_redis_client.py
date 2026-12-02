"""Unit tests for Redis environment configuration."""

import pytest

import app.infrastructure.redis_client as redis_client_module


class FakeRedis:
    def __init__(self, **kwargs):
        self.kwargs = kwargs


ENVIRONMENT_KEYS = (
    "REDIS_HOST",
    "REDIS_PORT",
    "REDIS_DB",
    "HOST",
    "PORT",
    "DB",
    "DB_PORT",
)


@pytest.fixture
def fake_redis(monkeypatch):
    monkeypatch.setattr(redis_client_module, "Redis", FakeRedis)

    for key in ENVIRONMENT_KEYS:
        monkeypatch.delenv(key, raising=False)


def test_redis_connection_uses_standard_environment_variables(
    fake_redis,
    monkeypatch,
):
    monkeypatch.setenv("REDIS_HOST", "redis-service")
    monkeypatch.setenv("REDIS_PORT", "6379")
    monkeypatch.setenv("REDIS_DB", "13")

    connection = redis_client_module.RedisConnectionHandle().connect()

    assert connection.kwargs == {
        "host": "redis-service",
        "port": 6379,
        "db": 13,
        "decode_responses": True,
        "socket_connect_timeout": 5,
        "socket_timeout": 5,
    }


def test_redis_connection_supports_legacy_environment_variables(
    fake_redis,
    monkeypatch,
):
    monkeypatch.setenv("HOST", "127.0.0.1")
    monkeypatch.setenv("PORT", "6380")
    monkeypatch.setenv("DB", "4")

    connection = redis_client_module.RedisConnectionHandle().connect()

    assert connection.kwargs["host"] == "127.0.0.1"
    assert connection.kwargs["port"] == 6380
    assert connection.kwargs["db"] == 4


def test_redis_connection_accepts_legacy_db_port(
    fake_redis,
    monkeypatch,
):
    monkeypatch.setenv("HOST", "localhost")
    monkeypatch.setenv("DB_PORT", "6381")
    monkeypatch.setenv("DB", "2")

    connection = redis_client_module.RedisConnectionHandle().connect()

    assert connection.kwargs["host"] == "localhost"
    assert connection.kwargs["port"] == 6381
    assert connection.kwargs["db"] == 2


def test_redis_connection_has_local_defaults(fake_redis):
    connection = redis_client_module.RedisConnectionHandle().connect()

    assert connection.kwargs["host"] == "127.0.0.1"
    assert connection.kwargs["port"] == 6379
    assert connection.kwargs["db"] == 0


def test_redis_connection_rejects_invalid_port(fake_redis, monkeypatch):
    monkeypatch.setenv("REDIS_PORT", "not-a-port")

    with pytest.raises(ValueError, match="Redis port must be an integer"):
        redis_client_module.RedisConnectionHandle()


def test_redis_connection_rejects_out_of_range_port(fake_redis, monkeypatch):
    monkeypatch.setenv("REDIS_PORT", "70000")

    with pytest.raises(ValueError, match="between 1 and 65535"):
        redis_client_module.RedisConnectionHandle()


def test_redis_connection_rejects_negative_database(fake_redis, monkeypatch):
    monkeypatch.setenv("REDIS_DB", "-1")

    with pytest.raises(ValueError, match="non-negative"):
        redis_client_module.RedisConnectionHandle()


def test_redis_connection_reuses_the_same_client(fake_redis):
    handle = redis_client_module.RedisConnectionHandle()

    first = handle.connect()
    second = handle.connect()

    assert first is second
