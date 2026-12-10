from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest

from flask import Flask

from app.api import register_routes
from app.repositories.room_repository import RoomRepository


pytestmark = pytest.mark.integration


@pytest.fixture
def message_api_environment(redis_conn):
    room_repository = RoomRepository(redis_conn)

    room = room_repository.createRoom(
        f"pytest-message-api-{uuid4().hex}"
    )

    room_id = int(room["id"])

    app = Flask(__name__)
    app.config.update(TESTING=True)

    app.extensions["redis"] = redis_conn

    register_routes(app)

    yield app, redis_conn, room_id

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
        room_repository._meta_key(room_id)
    )


def post_message(
    client,
    room_id,
    content,
    idempotency_key,
    author="Henrique",
):
    return client.post(
        f"/rooms/{room_id}/messages",
        json={
            "author": author,
            "content": content,
        },
        headers={
            "Idempotency-Key": idempotency_key,
        },
    )


def test_post_message_returns_201_and_duplicate_returns_200(
    message_api_environment,
):
    app, redis_conn, room_id = message_api_environment

    with app.test_client() as client:
        first = post_message(
            client,
            room_id,
            "Idempotent message",
            "api-idempotency-001",
        )

        duplicate = post_message(
            client,
            room_id,
            "Idempotent message",
            "api-idempotency-001",
        )

    assert first.status_code == 201
    assert duplicate.status_code == 200

    assert (
        first.get_json()["message"]
        == duplicate.get_json()["message"]
    )

    assert redis_conn.get(
        f"chat:rooms:{room_id}:message_seq"
    ) == "1"

    assert redis_conn.get(
        f"chat:rooms:{room_id}:event_seq"
    ) == "1"

    assert redis_conn.llen(
        f"chat:rooms:{room_id}:event_history"
    ) == 1


def test_post_message_returns_422_for_idempotency_conflict(
    message_api_environment,
):
    app, redis_conn, room_id = message_api_environment

    with app.test_client() as client:
        first = post_message(
            client,
            room_id,
            "Original payload",
            "api-conflict-001",
        )

        conflict = post_message(
            client,
            room_id,
            "Different payload",
            "api-conflict-001",
        )

    assert first.status_code == 201
    assert conflict.status_code == 422

    assert redis_conn.get(
        f"chat:rooms:{room_id}:message_seq"
    ) == "1"

    assert redis_conn.get(
        f"chat:rooms:{room_id}:event_seq"
    ) == "1"


def test_concurrent_http_requests_with_same_key_create_one_message(
    message_api_environment,
):
    app, redis_conn, room_id = message_api_environment

    request_count = 12
    barrier = Barrier(request_count)

    def send_request():
        with app.test_client() as client:
            barrier.wait(timeout=10)

            response = post_message(
                client,
                room_id,
                "Concurrent HTTP message",
                "api-concurrent-same-key",
            )

            return response.status_code, response.get_json()

    with ThreadPoolExecutor(
        max_workers=request_count
    ) as executor:

        futures = [
            executor.submit(send_request)
            for _ in range(request_count)
        ]

        results = [
            future.result(timeout=20)
            for future in futures
        ]

    statuses = [
        status
        for status, _ in results
    ]

    payloads = [
        payload
        for _, payload in results
    ]

    assert statuses.count(201) == 1
    assert statuses.count(200) == request_count - 1

    original_message = payloads[0]["message"]

    assert all(
        payload["message"] == original_message
        for payload in payloads
    )

    assert original_message["seq"] == 1

    # The API must expose only one stored message and one event.
    assert redis_conn.get(
        f"chat:rooms:{room_id}:message_seq"
    ) == "1"

    assert redis_conn.get(
        f"chat:rooms:{room_id}:event_seq"
    ) == "1"

    assert redis_conn.hlen(
        f"chat:rooms:{room_id}:messages"
    ) == 1

    assert redis_conn.llen(
        f"chat:rooms:{room_id}:event_history"
    ) == 1


def test_post_message_requires_idempotency_key(
    message_api_environment,
):
    app, _, room_id = message_api_environment

    with app.test_client() as client:
        response = client.post(
            f"/rooms/{room_id}/messages",
            json={
                "author": "Henrique",
                "content": "Missing key",
            },
        )

    assert response.status_code == 400


def test_post_message_rejects_empty_idempotency_key(
    message_api_environment,
):
    app, _, room_id = message_api_environment

    with app.test_client() as client:
        response = post_message(
            client,
            room_id,
            "Empty key",
            "",
        )

    assert response.status_code == 400


@pytest.mark.parametrize(
    "payload",
    [
        [],
        {"content": "Missing author"},
        {"author": None, "content": "Invalid author"},
        {"author": "Henrique", "content": ""},
        {"author": "Henrique", "content": None},
    ],
)
def test_post_message_rejects_invalid_payload(
    message_api_environment,
    payload,
):
    app, _, room_id = message_api_environment

    with app.test_client() as client:
        response = client.post(
            f"/rooms/{room_id}/messages",
            json=payload,
            headers={
                "Idempotency-Key": f"invalid-{uuid4().hex}"
            },
        )

    assert response.status_code == 400


def test_post_message_rejects_invalid_json(
    message_api_environment,
):
    app, _, room_id = message_api_environment

    with app.test_client() as client:
        response = client.post(
            f"/rooms/{room_id}/messages",
            data="not-json",
            content_type="application/json",
        )

    assert response.status_code == 400


def test_get_messages_supports_after_seq(
    message_api_environment,
):
    app, _, room_id = message_api_environment

    with app.test_client() as client:
        for index in range(1, 4):
            response = post_message(
                client,
                room_id,
                f"Message {index}",
                f"get-{index}",
            )

            assert response.status_code == 201

        response = client.get(
            f"/rooms/{room_id}/messages?after_seq=1"
        )

    assert response.status_code == 200

    payload = response.get_json()

    assert [
        message["seq"]
        for message in payload["messages"]
    ] == [2, 3]

    assert payload["history_truncated"] is False


@pytest.mark.parametrize(
    "after_seq",
    [
        "-1",
        "abc",
        "1.5",
    ],
)
def test_get_messages_rejects_invalid_cursor(
    message_api_environment,
    after_seq,
):
    app, _, room_id = message_api_environment

    with app.test_client() as client:
        response = client.get(
            f"/rooms/{room_id}/messages?after_seq={after_seq}"
        )

    assert response.status_code == 400


def test_get_messages_returns_404_for_unknown_room(
    message_api_environment,
):
    app, _, _ = message_api_environment

    with app.test_client() as client:
        response = client.get(
            "/rooms/999999999/messages"
        )

    assert response.status_code == 404


def test_delete_message_creates_tombstone(
    message_api_environment,
):
    app, redis_conn, room_id = message_api_environment

    with app.test_client() as client:
        created = post_message(
            client,
            room_id,
            "Message to delete",
            "delete-api-001",
        )

        message_seq = created.get_json()["message"]["seq"]

        response = client.delete(
            f"/rooms/{room_id}/messages/{message_seq}",
            json={"author": "Henrique"},
        )

    assert created.status_code == 201
    assert response.status_code == 200

    payload = response.get_json()

    assert payload["deleted"] is True
    assert payload["message"]["deleted"] is True
    assert payload["message"]["content"] is None
    assert payload["message"]["deleted_at"] is not None

    assert redis_conn.get(
        f"chat:rooms:{room_id}:event_seq"
    ) == "2"


def test_delete_message_rejects_different_author(
    message_api_environment,
):
    app, redis_conn, room_id = message_api_environment

    with app.test_client() as client:
        created = post_message(
            client,
            room_id,
            "Protected message",
            "delete-api-002",
        )

        message_seq = created.get_json()["message"]["seq"]

        response = client.delete(
            f"/rooms/{room_id}/messages/{message_seq}",
            json={"author": "AnotherUser"},
        )

    assert response.status_code == 403

    assert redis_conn.get(
        f"chat:rooms:{room_id}:event_seq"
    ) == "1"


def test_repeated_delete_does_not_create_another_event(
    message_api_environment,
):
    app, redis_conn, room_id = message_api_environment

    with app.test_client() as client:
        created = post_message(
            client,
            room_id,
            "Repeated deletion",
            "delete-api-003",
        )

        message_seq = created.get_json()["message"]["seq"]

        first_delete = client.delete(
            f"/rooms/{room_id}/messages/{message_seq}",
            json={"author": "Henrique"},
        )

        second_delete = client.delete(
            f"/rooms/{room_id}/messages/{message_seq}",
            json={"author": "Henrique"},
        )

    assert first_delete.status_code == 200
    assert first_delete.get_json()["deleted"] is True

    assert second_delete.status_code == 200
    assert second_delete.get_json()["deleted"] is False

    assert redis_conn.get(
        f"chat:rooms:{room_id}:event_seq"
    ) == "2"


def test_delete_nonexistent_message_returns_404(
    message_api_environment,
):
    app, _, room_id = message_api_environment

    with app.test_client() as client:
        response = client.delete(
            f"/rooms/{room_id}/messages/999",
            json={"author": "Henrique"},
        )

    assert response.status_code == 404