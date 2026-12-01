
import pytest

from flask import Flask
from flask_restful import Api

from app.api.events import RoomEventsResource


class FakeEventService:

    def __init__(self, stream=None, error=None):

        self.stream = stream or iter([
            "id: 1\nevent: message\ndata: {\"event_seq\":1}\n\n"
        ])

        self.error = error
        self.received_arguments = None

    def open_stream(self, room_id, after_seq):

        self.received_arguments = {
            "room_id": room_id,
            "after_seq": after_seq,
        }

        if self.error:
            raise self.error

        return self.stream


@pytest.fixture
def app():

    app = Flask(__name__)

    api = Api(app)

    api.add_resource(
        RoomEventsResource,
        "/rooms/<int:room_id>/events",
    )

    app.extensions["event_dispatcher"] = object()

    return app


def test_sse_endpoint_returns_correct_content_type(app):

    service = FakeEventService()

    app.extensions["event_service"] = service

    client = app.test_client()

    response = client.get(
        "/rooms/1/events",
        buffered=False,
    )

    assert response.status_code == 200

    assert response.mimetype == "text/event-stream"

    assert response.headers["Cache-Control"] == "no-cache"

    assert response.headers["X-Accel-Buffering"] == "no"

    first_chunk = next(response.response)

    assert b"id: 1" in first_chunk

    response.close()


def test_query_cursor_is_used_when_header_is_absent(app):

    service = FakeEventService()

    app.extensions["event_service"] = service

    client = app.test_client()

    response = client.get(
        "/rooms/1/events?after_seq=10",
        buffered=False,
    )

    assert response.status_code == 200

    assert service.received_arguments == {
        "room_id": 1,
        "after_seq": 10,
    }

    response.close()


def test_last_event_id_has_priority_over_query_parameter(app):

    service = FakeEventService()

    app.extensions["event_service"] = service

    client = app.test_client()

    response = client.get(
        "/rooms/1/events?after_seq=10",
        headers={
            "Last-Event-ID": "20"
        },
        buffered=False,
    )

    assert response.status_code == 200

    assert service.received_arguments == {
        "room_id": 1,
        "after_seq": 20,
    }

    response.close()


@pytest.mark.parametrize(
    "cursor",
    [
        "-1",
        "abc",
        "",
        "1.5",
    ],
)
def test_invalid_cursor_returns_400(app, cursor):

    client = app.test_client()

    response = client.get(
        "/rooms/1/events",
        headers={
            "Last-Event-ID": cursor
        },
    )

    assert response.status_code == 400


def test_unknown_room_returns_404(app):

    service = FakeEventService(
        error=LookupError("Room not found.")
    )

    app.extensions["event_service"] = service

    client = app.test_client()

    response = client.get("/rooms/999/events")

    assert response.status_code == 404

    assert response.json["error"] == "Room not found."


def test_missing_dispatcher_returns_503():

    app = Flask(__name__)

    api = Api(app)

    api.add_resource(
        RoomEventsResource,
        "/rooms/<int:room_id>/events",
    )

    client = app.test_client()

    response = client.get("/rooms/1/events")

    assert response.status_code == 503
