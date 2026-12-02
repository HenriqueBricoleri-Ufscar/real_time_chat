"""Concurrent HTTP load tests for message history and sequence invariants.

These tests use Flask's real route stack and the configured Redis database.
They are integration/load tests, but do not need separate run.py processes.
"""

from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
from flask import Flask

from app.api import register_routes
from app.repositories.message_repository import MessageRepository
from app.repositories.room_repository import RoomRepository


pytestmark = [pytest.mark.integration, pytest.mark.load]


@pytest.fixture
def load_environment(redis_conn):
    room_repository = RoomRepository(redis_conn)
    room = room_repository.createRoom(f"pytest-load-{uuid4().hex}")
    room_id = int(room["id"])

    app = Flask(__name__)
    app.config.update(TESTING=True)
    app.extensions["redis"] = redis_conn
    register_routes(app)

    yield app, redis_conn, room_id

    keys = list(redis_conn.scan_iter(match=f"chat:rooms:{room_id}:*"))
    if keys:
        redis_conn.delete(*keys)
    redis_conn.srem(RoomRepository.ROOMS_KEY, room_id)
    redis_conn.delete(room_repository._meta_key(room_id))


def _post_message(app, room_id, index, run_id):
    author = "pytest-load"
    content = f"load-{run_id}-{index}"
    idempotency_key = f"load-{run_id}-{index}"

    with app.test_client() as client:
        response = client.post(
            f"/rooms/{room_id}/messages",
            json={"author": author, "content": content},
            headers={"Idempotency-Key": idempotency_key},
        )
        return {
            "status": response.status_code,
            "payload": response.get_json(),
            "content": content,
        }


def _send_concurrently(app, room_id, request_count, workers=12):
    run_id = uuid4().hex
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [
            executor.submit(_post_message, app, room_id, index, run_id)
            for index in range(request_count)
        ]
        return [future.result() for future in futures]


def _assert_all_requests_succeeded(responses, expected_count):
    assert len(responses) == expected_count, "A request did not produce a collected response."

    failures = [response for response in responses if response["status"] != 201]
    assert not failures, f"Valid message requests did not all return HTTP 201: {failures[:3]}"

    response_sequences = []
    for response in responses:
        assert isinstance(response["payload"], dict)
        assert isinstance(response["payload"].get("message"), dict)
        assert response["payload"]["message"]["content"] == response["content"]
        response_sequences.append(response["payload"]["message"]["seq"])

    assert len(response_sequences) == len(set(response_sequences)), (
        "Successful HTTP responses contain duplicate message sequences."
    )


def _message_sequences(messages):
    sequences = [message["seq"] for message in messages]
    assert len(sequences) == len(set(sequences)), "Stored message sequences contain duplicates."
    assert sequences == sorted(sequences), "Stored messages are not ordered by sequence."
    return sequences


def test_load_below_history_limit_returns_one_201_per_stored_message(
    load_environment,
    monkeypatch,
):
    app, redis_conn, room_id = load_environment
    history_limit = 100
    request_count = 72
    monkeypatch.setattr(MessageRepository, "HISTORY_LIMIT", history_limit)

    responses = _send_concurrently(app, room_id, request_count)
    _assert_all_requests_succeeded(responses, request_count)

    repository = MessageRepository(redis_conn)
    stored = repository.get_messages(room_id, after_seq=0)["messages"]
    sequences = _message_sequences(stored)

    assert len(stored) <= history_limit
    assert sequences == list(range(1, request_count + 1))

    created_responses = sum(response["status"] == 201 for response in responses)
    assert created_responses == request_count
    assert created_responses == len(stored)


def test_load_above_history_limit_retains_exact_last_contiguous_messages(
    load_environment,
    monkeypatch,
):
    app, redis_conn, room_id = load_environment
    history_limit = 24
    request_count = 61
    monkeypatch.setattr(MessageRepository, "HISTORY_LIMIT", history_limit)

    responses = _send_concurrently(app, room_id, request_count)
    _assert_all_requests_succeeded(responses, request_count)

    repository = MessageRepository(redis_conn)
    stored = repository.get_messages(room_id, after_seq=0)["messages"]
    sequences = _message_sequences(stored)

    expected_sequences = list(
        range(request_count - history_limit + 1, request_count + 1)
    )
    assert len(stored) == history_limit
    assert sequences == expected_sequences
    assert len(stored) <= history_limit

    response_content_by_sequence = {
        response["payload"]["message"]["seq"]: response["content"]
        for response in responses
    }
    assert {
        message["seq"]: message["content"] for message in stored
    } == {
        sequence: response_content_by_sequence[sequence]
        for sequence in expected_sequences
    }

    # This is intentionally NOT compared to retained message count: older
    # successful messages were discarded by the configured history limit.
    assert sum(response["status"] == 201 for response in responses) == request_count
    assert request_count > len(stored)
