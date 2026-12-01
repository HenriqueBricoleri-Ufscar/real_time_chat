from flask import Flask

from app.api import register_routes


def test_event_route_is_registered():
    app = Flask(__name__)
    register_routes(app)

    registered_routes = {rule.rule for rule in app.url_map.iter_rules()}
    assert "/rooms/<int:room_id>/events" in registered_routes


def test_event_route_accepts_get():
    app = Flask(__name__)
    register_routes(app)

    event_route = next(
        rule
        for rule in app.url_map.iter_rules()
        if rule.rule == "/rooms/<int:room_id>/events"
    )

    assert "GET" in event_route.methods


def test_heartbeat_route_is_registered():
    app = Flask(__name__)
    register_routes(app)

    registered_routes = {rule.rule for rule in app.url_map.iter_rules()}
    assert "/rooms/<int:room_id>/heartbeat" in registered_routes


def test_heartbeat_route_accepts_post():
    app = Flask(__name__)
    register_routes(app)

    heartbeat_route = next(
        rule
        for rule in app.url_map.iter_rules()
        if rule.rule == "/rooms/<int:room_id>/heartbeat"
    )

    assert "POST" in heartbeat_route.methods


def test_presence_route_is_registered():
    app = Flask(__name__)
    register_routes(app)

    registered_routes = {rule.rule for rule in app.url_map.iter_rules()}
    assert "/rooms/<int:room_id>/presence" in registered_routes


def test_presence_route_accepts_get():
    app = Flask(__name__)
    register_routes(app)

    presence_route = next(
        rule
        for rule in app.url_map.iter_rules()
        if rule.rule == "/rooms/<int:room_id>/presence"
    )

    assert "GET" in presence_route.methods
