import pytest

from flask import Flask

from app.api import register_routes
from app.api import presence as presence_api


class FakePresenceService:
    def __init__(self, heartbeat_result=None, presence_result=None, error=None):
        self.heartbeat_result = heartbeat_result or {
            "room_id": 1,
            "user_id": "user-1",
            "status": "online",
            "became_online": True,
        }
        self.presence_result = presence_result or {
            "room_id": 1,
            "users": [
                {"user_id": "user-1", "last_seen_ms": 1_800_000_000_000}
            ],
            "count": 1,
        }
        self.error = error
        self.heartbeat_calls = []
        self.list_calls = []

    def heartbeat(self, room_id, user_id):
        self.heartbeat_calls.append(
            {"room_id": room_id, "user_id": user_id}
        )
        if self.error is not None:
            raise self.error
        return self.heartbeat_result

    def list_presence(self, room_id):
        self.list_calls.append(room_id)
        if self.error is not None:
            raise self.error
        return self.presence_result


@pytest.fixture
def app():
    flask_app = Flask(__name__)
    register_routes(flask_app)
    return flask_app


def test_heartbeat_and_presence_routes_are_registered(app):
    routes = {rule.rule for rule in app.url_map.iter_rules()}

    assert "/rooms/<int:room_id>/heartbeat" in routes
    assert "/rooms/<int:room_id>/presence" in routes


def test_heartbeat_route_accepts_post_only(app):
    route = next(
        rule
        for rule in app.url_map.iter_rules()
        if rule.rule == "/rooms/<int:room_id>/heartbeat"
    )

    assert "POST" in route.methods
    assert "GET" not in route.methods


def test_presence_route_accepts_get_only(app):
    route = next(
        rule
        for rule in app.url_map.iter_rules()
        if rule.rule == "/rooms/<int:room_id>/presence"
    )

    assert "GET" in route.methods
    assert "POST" not in route.methods


def test_heartbeat_returns_service_result_and_passes_room_and_user(app):
    service = FakePresenceService()
    app.extensions["presence_service"] = service

    response = app.test_client().post(
        "/rooms/1/heartbeat",
        json={"user_id": "user-1"},
    )

    assert response.status_code == 200
    assert response.json == service.heartbeat_result
    assert service.heartbeat_calls == [
        {"room_id": 1, "user_id": "user-1"}
    ]


def test_repeated_heartbeat_returns_200_and_became_online_false(app):
    result = {
        "room_id": 1,
        "user_id": "user-1",
        "status": "online",
        "became_online": False,
    }
    service = FakePresenceService(heartbeat_result=result)
    app.extensions["presence_service"] = service

    response = app.test_client().post(
        "/rooms/1/heartbeat",
        json={"user_id": "user-1"},
    )

    assert response.status_code == 200
    assert response.json["became_online"] is False


def test_heartbeat_requires_json_object(app):
    client = app.test_client()

    response_without_json = client.post("/rooms/1/heartbeat")
    response_with_array = client.post(
        "/rooms/1/heartbeat",
        json=["user-1"],
    )

    assert response_without_json.status_code == 400
    assert response_with_array.status_code == 400
    assert response_without_json.json["error"] == (
        "A valid JSON object is required."
    )


def test_heartbeat_requires_user_id(app):
    app.extensions["presence_service"] = FakePresenceService()

    response = app.test_client().post(
        "/rooms/1/heartbeat",
        json={"username": "user-1"},
    )

    assert response.status_code == 400
    assert response.json["error"] == "user_id is required."


def test_heartbeat_maps_service_validation_errors_to_400(app):
    app.extensions["presence_service"] = FakePresenceService(
        error=ValueError("user_id must not be empty.")
    )

    response = app.test_client().post(
        "/rooms/1/heartbeat",
        json={"user_id": "   "},
    )

    assert response.status_code == 400
    assert response.json["error"] == "user_id must not be empty."


def test_heartbeat_maps_invalid_user_type_to_400(app):
    app.extensions["presence_service"] = FakePresenceService(
        error=TypeError("user_id must be a string or integer.")
    )

    response = app.test_client().post(
        "/rooms/1/heartbeat",
        json={"user_id": {"unexpected": "object"}},
    )

    assert response.status_code == 400
    assert response.json["error"] == (
        "user_id must be a string or integer."
    )


def test_get_presence_returns_service_result(app):
    service = FakePresenceService()
    app.extensions["presence_service"] = service

    response = app.test_client().get("/rooms/1/presence")

    assert response.status_code == 200
    assert response.json == service.presence_result
    assert service.list_calls == [1]


def test_get_presence_returns_empty_list_when_room_has_no_online_users(app):
    result = {"room_id": 1, "users": [], "count": 0}
    app.extensions["presence_service"] = FakePresenceService(
        presence_result=result
    )

    response = app.test_client().get("/rooms/1/presence")

    assert response.status_code == 200
    assert response.json == result


@pytest.mark.parametrize("path,method", [
    ("/rooms/999/heartbeat", "post"),
    ("/rooms/999/presence", "get"),
])
def test_unknown_room_maps_to_404(app, path, method):
    app.extensions["presence_service"] = FakePresenceService(
        error=LookupError("Room not found.")
    )
    client = app.test_client()

    if method == "get":
        response = client.get(path)
    else:
        response = client.post(path, json={"user_id": "user-1"})

    assert response.status_code == 404
    assert response.json["error"] == "Room not found."


@pytest.mark.parametrize("path,method", [
    ("/rooms/1/heartbeat", "post"),
    ("/rooms/1/presence", "get"),
])
def test_missing_presence_service_and_redis_returns_503(app, path, method):
    client = app.test_client()

    if method == "get":
        response = client.get(path)
    else:
        response = client.post(path, json={"user_id": "user-1"})

    assert response.status_code == 503
    assert response.json["error"] == "Presence service is not initialized."


def test_presence_service_is_created_from_redis_and_cached(app, monkeypatch):
    fake_redis_conn = object()
    app.extensions["redis"] = fake_redis_conn
    calls = []
    service = FakePresenceService()

    def fake_service_factory(redis_conn):
        calls.append(redis_conn)
        return service

    monkeypatch.setattr(
        presence_api,
        "PresenceService",
        fake_service_factory,
    )

    client = app.test_client()

    first = client.get("/rooms/1/presence")
    second = client.post(
        "/rooms/1/heartbeat",
        json={"user_id": "user-1"},
    )

    assert first.status_code == 200
    assert second.status_code == 200
    assert calls == [fake_redis_conn]
    assert app.extensions["presence_service"] is service


def test_invalid_room_id_is_rejected_by_service_as_400(app):
    app.extensions["presence_service"] = FakePresenceService(
        error=ValueError("room_id must be positive.")
    )

    response = app.test_client().get("/rooms/0/presence")

    assert response.status_code == 400
    assert response.json["error"] == "room_id must be positive."
