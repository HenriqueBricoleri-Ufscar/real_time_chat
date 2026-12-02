from flask import Flask
from redis.exceptions import ConnectionError as RedisConnectionError

from app.api import register_routes


class FakeRedis:
    def __init__(self, error=None):
        self.error = error
        self.ping_calls = 0

    def ping(self):
        self.ping_calls += 1
        if self.error is not None:
            raise self.error
        return True


class FakeSubscriber:
    def __init__(self, is_ready=True):
        self.is_ready = is_ready


def make_client(redis=None, subscriber=None):
    app = Flask(__name__)
    register_routes(app)

    if redis is not None:
        app.extensions["redis"] = redis

    if subscriber is not None:
        app.extensions["redis_subscriber"] = subscriber

    return app.test_client()


def test_liveness_does_not_depend_on_redis_or_subscriber():
    client = make_client()

    response = client.get("/health/live")

    assert response.status_code == 200
    assert response.get_json() == {"status": "alive"}


def test_readiness_succeeds_when_redis_and_subscriber_are_ready():
    redis = FakeRedis()
    subscriber = FakeSubscriber(is_ready=True)
    client = make_client(redis, subscriber)

    response = client.get("/health/ready")

    assert response.status_code == 200
    assert response.get_json() == {"status": "ready"}
    assert redis.ping_calls == 1


def test_readiness_fails_when_redis_is_unavailable():
    redis = FakeRedis(error=RedisConnectionError("Redis unavailable"))
    subscriber = FakeSubscriber(is_ready=True)
    client = make_client(redis, subscriber)

    response = client.get("/health/ready")

    assert response.status_code == 503
    assert response.get_json()["reason"] == "redis_unavailable"
    assert redis.ping_calls == 1


def test_readiness_fails_when_subscriber_is_not_ready():
    redis = FakeRedis()
    subscriber = FakeSubscriber(is_ready=False)
    client = make_client(redis, subscriber)

    response = client.get("/health/ready")

    assert response.status_code == 503
    assert response.get_json()["reason"] == "redis_subscriber_not_ready"


def test_readiness_fails_when_subscriber_was_not_initialized():
    client = make_client(FakeRedis())

    response = client.get("/health/ready")

    assert response.status_code == 503
    assert response.get_json()["reason"] == "redis_subscriber_not_initialized"


def test_readiness_fails_when_redis_client_was_not_initialized():
    client = make_client(subscriber=FakeSubscriber())

    response = client.get("/health/ready")

    assert response.status_code == 503
    assert response.get_json()["reason"] == "redis_client_not_initialized"
