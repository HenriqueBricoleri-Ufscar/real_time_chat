"""Concurrent HTTP load tests for message sequencing and retention."""

import json

from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest

from flask import Flask

from app.api import register_routes
from app.repositories.message_repository import MessageRepository
from app.repositories.room_repository import RoomRepository


pytestmark = [
    pytest.mark.integration,
    pytest.mark.load,
]


@pytest.fixture
def load_environment(redis_conn):
    """
    Creates an isolated room and Flask application for each load test.
    """

    room_repository = RoomRepository(redis_conn)

    room = room_repository.createRoom(
        f"pytest-load-{uuid4().hex}"
    )

    room_id = int(room["id"])

    app = Flask(__name__)
    app.config.update(TESTING=True)

    app.extensions["redis"] = redis_conn

    register_routes(app)

    yield app, redis_conn, room_id

    # Remove all room-specific Redis keys.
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


def _post_message(app, room_id, index, run_id):
    """
    Sends one HTTP message request with a unique idempotency key.
    """

    content = f"load-{run_id}-{index}"
    idempotency_key = f"load-{run_id}-{index}"

    with app.test_client() as client:
        response = client.post(
            f"/rooms/{room_id}/messages",
            json={
                "author": "pytest-load",
                "content": content,
            },
            headers={
                "Idempotency-Key": idempotency_key,
            },
        )

        return {
            "status": response.status_code,
            "payload": response.get_json(),
            "content": content,
        }


def _send_concurrently(
    app,
    room_id,
    request_count,
    workers=24,
):
    """
    Sends concurrent HTTP requests using a bounded thread pool.

    The executor schedules up to `workers` requests simultaneously.
    No synchronization barrier is required.
    """

    if request_count <= 0:
        raise ValueError("request_count must be positive.")

    if workers <= 0:
        raise ValueError("workers must be positive.")

    run_id = uuid4().hex

    def send(index):
        return _post_message(
            app,
            room_id,
            index,
            run_id,
        )

    with ThreadPoolExecutor(
        max_workers=min(workers, request_count)
    ) as executor:

        futures = [
            executor.submit(send, index)
            for index in range(request_count)
        ]

        return [
            future.result(timeout=60)
            for future in futures
        ]


def _assert_all_requests_succeeded(
    responses,
    expected_count,
):
    """
    Verifies successful HTTP responses and unique message sequences.

    Returns a mapping between the generated sequence and its content.
    """

    assert len(responses) == expected_count

    failures = [
        response
        for response in responses
        if response["status"] != 201
    ]

    assert not failures, (
        f"Some valid requests failed: {failures[:5]}"
    )

    sequences = []
    content_by_sequence = {}

    for response in responses:
        payload = response["payload"]

        assert isinstance(payload, dict)
        assert isinstance(payload.get("message"), dict)

        message = payload["message"]

        sequence = message["seq"]

        assert isinstance(sequence, int)
        assert message["author"] == "pytest-load"
        assert message["content"] == response["content"]

        sequences.append(sequence)
        content_by_sequence[sequence] = response["content"]

    # No duplicated sequence numbers.
    assert len(sequences) == len(set(sequences))

    # No gaps in the generated sequence.
    assert sorted(sequences) == list(
        range(1, expected_count + 1)
    )

    return content_by_sequence


def _read_event_history(redis_conn, room_id):
    raw_events = redis_conn.lrange(
        f"chat:rooms:{room_id}:event_history",
        0,
        -1,
    )

    return [
        json.loads(event)
        for event in raw_events
    ]


def test_load_below_history_limit_preserves_all_messages(
    load_environment,
    monkeypatch,
):
    """
    Scenario 1:
    All concurrent messages fit inside the configured history.

    Expected:
    - Every request returns HTTP 201.
    - Message sequences are contiguous.
    - No messages are discarded.
    - Every message has exactly one persisted event.
    """

    app, redis_conn, room_id = load_environment

    history_limit = 128
    event_history_limit = 128
    request_count = 96

    monkeypatch.setenv(
        "MESSAGE_HISTORY_LIMIT",
        str(history_limit),
    )

    monkeypatch.setattr(
        MessageRepository,
        "EVENT_HISTORY_LIMIT",
        event_history_limit,
    )

    responses = _send_concurrently(
        app,
        room_id,
        request_count,
    )

    _assert_all_requests_succeeded(
        responses,
        request_count,
    )

    repository = MessageRepository(redis_conn)

    result = repository.get_messages(
        room_id,
        after_seq=0,
    )

    stored_messages = result["messages"]

    sequences = [
        message["seq"]
        for message in stored_messages
    ]

    assert result["history_truncated"] is False

    assert len(stored_messages) == request_count

    assert sequences == list(
        range(1, request_count + 1)
    )

    assert redis_conn.llen(
        repository._order_key(room_id)
    ) == request_count

    assert redis_conn.hlen(
        repository._messages_key(room_id)
    ) == request_count

    # All events must also be retained in this scenario.
    events = _read_event_history(redis_conn, room_id)

    assert len(events) == request_count

    assert [
        event["event_seq"]
        for event in events
    ] == list(range(1, request_count + 1))

    assert redis_conn.get(
        repository._seq_key(room_id)
    ) == str(request_count)

    assert redis_conn.get(
        repository._event_seq_key(room_id)
    ) == str(request_count)


def test_load_above_history_limit_retains_exact_last_messages(
    load_environment,
    monkeypatch,
):
    """
    Scenario 2:
    More messages are submitted than the configured history can retain.

    Expected:
    - Every valid request returns HTTP 201.
    - All generated message sequences remain unique and contiguous.
    - Only the latest messages remain in the message history.
    - Event history also retains exactly its configured suffix.
    - Sequence counters are not reset by retention.
    """

    app, redis_conn, room_id = load_environment

    history_limit = 32
    event_history_limit = 48
    request_count = 180

    monkeypatch.setenv(
        "MESSAGE_HISTORY_LIMIT",
        str(history_limit),
    )

    monkeypatch.setattr(
        MessageRepository,
        "EVENT_HISTORY_LIMIT",
        event_history_limit,
    )

    responses = _send_concurrently(
        app,
        room_id,
        request_count,
    )

    response_content_by_sequence = (
        _assert_all_requests_succeeded(
            responses,
            request_count,
        )
    )

    repository = MessageRepository(redis_conn)

    result = repository.get_messages(
        room_id,
        after_seq=0,
    )

    stored_messages = result["messages"]

    expected_message_sequences = list(
        range(
            request_count - history_limit + 1,
            request_count + 1,
        )
    )

    stored_sequences = [
        message["seq"]
        for message in stored_messages
    ]

    # Message history must contain exactly its configured capacity.
    assert result["history_truncated"] is True

    assert len(stored_messages) == history_limit

    assert stored_sequences == expected_message_sequences

    assert redis_conn.llen(
        repository._order_key(room_id)
    ) == history_limit

    assert redis_conn.hlen(
        repository._messages_key(room_id)
    ) == history_limit

    # Check that the retained content corresponds to the original
    # successful HTTP responses.
    for message in stored_messages:
        assert message["content"] == (
            response_content_by_sequence[message["seq"]]
        )

    # The event history must retain exactly its latest configured suffix.
    events = _read_event_history(redis_conn, room_id)

    expected_event_sequences = list(
        range(
            request_count - event_history_limit + 1,
            request_count + 1,
        )
    )

    assert len(events) == event_history_limit

    assert [
        event["event_seq"]
        for event in events
    ] == expected_event_sequences

    assert [
        event["message_seq"]
        for event in events
    ] == expected_event_sequences

    # Retention must not reset the global room-local counters.
    assert redis_conn.get(
        repository._seq_key(room_id)
    ) == str(request_count)

    assert redis_conn.get(
        repository._event_seq_key(room_id)
    ) == str(request_count)