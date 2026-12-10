import pytest

from flask import Flask

from app.api import register_routes


@pytest.fixture
def app():
    flask_app = Flask(__name__)
    register_routes(flask_app)
    return flask_app


@pytest.mark.parametrize(
    "path, expected_method",
    [
        ("/rooms", "GET"),
        ("/rooms", "POST"),

        ("/rooms/<int:room_id>/messages", "GET"),
        ("/rooms/<int:room_id>/messages", "POST"),

        (
            "/rooms/<int:room_id>/messages/<int:message_seq>",
            "DELETE",
        ),

        ("/rooms/<int:room_id>/events", "GET"),
        ("/rooms/<int:room_id>/heartbeat", "POST"),
        ("/rooms/<int:room_id>/presence", "GET"),

        ("/health/live", "GET"),
        ("/health/ready", "GET"),
    ],
)
def test_required_rest_routes_are_registered(
    app,
    path,
    expected_method,
):
    matching_routes = [
        rule
        for rule in app.url_map.iter_rules()
        if rule.rule == path
    ]

    assert matching_routes, f"Route {path} was not registered."

    assert any(
        expected_method in rule.methods
        for rule in matching_routes
    ), (
        f"Method {expected_method} is not registered for {path}."
    )


@pytest.mark.parametrize(
    "path",
    [
        "/api/rooms",
        "/api/rooms/<int:room_id>/messages",
        "/api/rooms/<int:room_id>/messages/<int:message_seq>",
    ],
)
def test_api_prefixed_routes_are_registered(app, path):
    registered_routes = {
        rule.rule
        for rule in app.url_map.iter_rules()
    }

    assert path in registered_routes