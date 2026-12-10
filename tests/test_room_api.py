from uuid import uuid4

import pytest

from flask import Flask

from app.api import register_routes
from app.repositories.room_repository import RoomRepository


pytestmark = pytest.mark.integration


@pytest.fixture
def room_api_environment(redis_conn):
    repository = RoomRepository(redis_conn)

    app = Flask(__name__)
    app.config.update(TESTING=True)

    app.extensions["redis"] = redis_conn

    register_routes(app)

    created_room_ids = []

    yield app, redis_conn, created_room_ids

    for room_id in created_room_ids:
        keys = list(
            redis_conn.scan_iter(
                match=f"chat:rooms:{room_id}:*"
            )
        )

        if keys:
            redis_conn.delete(*keys)

        redis_conn.srem(
            RoomRepository.ROOMS_KEY,
            room_id,
        )

        redis_conn.delete(
            repository._meta_key(room_id)
        )


def test_create_room_returns_201_and_list_returns_created_room(
    room_api_environment,
):
    app, _, created_room_ids = room_api_environment

    room_name = f"pytest-room-{uuid4().hex}"

    with app.test_client() as client:
        created = client.post(
            "/rooms",
            json={
                "name": f"  {room_name}  ",
            },
        )

        assert created.status_code == 201

        room = created.get_json()["room"]

        assert room["name"] == room_name
        assert room["id"] is not None
        assert room["created_at"] is not None

        created_room_ids.append(int(room["id"]))

        listed = client.get("/rooms")

    assert listed.status_code == 200

    rooms = listed.get_json()["rooms"]

    assert any(
        str(item["id"]) == str(room["id"])
        and item["name"] == room_name
        for item in rooms
    )


@pytest.mark.parametrize(
    "payload",
    [
        [],
        {},
        {"name": None},
        {"name": ""},
        {"name": "   "},
        {"name": "x" * 81},
        {"name": 123},
    ],
)
def test_create_room_rejects_invalid_payload(
    room_api_environment,
    payload,
):
    app, _, _ = room_api_environment

    with app.test_client() as client:
        response = client.post(
            "/rooms",
            json=payload,
        )

    assert response.status_code == 400


def test_create_room_rejects_invalid_json(
    room_api_environment,
):
    app, _, _ = room_api_environment

    with app.test_client() as client:
        response = client.post(
            "/rooms",
            data="not-json",
            content_type="application/json",
        )

    assert response.status_code == 400


def test_list_rooms_returns_rooms_array(
    room_api_environment,
):
    app, _, _ = room_api_environment

    with app.test_client() as client:
        response = client.get("/rooms")

    assert response.status_code == 200
    assert isinstance(response.get_json()["rooms"], list)