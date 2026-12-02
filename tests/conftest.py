import pytest
from redis import Redis

from collections.abc import Iterator
from app.infrastructure.redis_client import RedisConnectionHandle


@pytest.fixture
def redis_conn() -> Iterator[Redis]:
    connection = RedisConnectionHandle().connect()

    try:
        connection.ping()
    except Exception as exc:
        connection.close()
        pytest.skip(f"Redis is unavailable for this test: {exc}")

    try:
        yield connection
    finally:
        connection.close()