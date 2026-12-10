import json

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest

from app.repositories.message_repository import (
    MessageRepository,
    IdempotencyConflict,
)


pytestmark = pytest.mark.integration


@pytest.fixture
def repository_environment(redis_conn):
    """
    Creates an isolated room namespace for each test.

    All Redis keys belonging to this room are removed after the test.
    """

    room_id = (
        1_000_000_000_000
        + int(uuid4().int % 1_000_000_000)
    )

    repository = MessageRepository(redis_conn)

    yield redis_conn, repository, room_id

    keys = list(
        redis_conn.scan_iter(
            match=f"chat:rooms:{room_id}:*"
        )
    )

    if keys:
        redis_conn.delete(*keys)


def test_send_message_creates_message_and_event(
    repository_environment,
):
    redis_conn, repository, room_id = repository_environment

    message, created = repository.send_message(
        room_id=room_id,
        author="Henrique",
        content="Primeira mensagem",
        idempotency_key="send-001",
    )

    assert created is True
    assert message["seq"] == 1
    assert message["author"] == "Henrique"
    assert message["content"] == "Primeira mensagem"
    assert message["deleted"] is False

    assert redis_conn.get(
        repository._seq_key(room_id)
    ) == "1"

    assert redis_conn.get(
        repository._event_seq_key(room_id)
    ) == "1"

    raw_events = redis_conn.lrange(
        repository._event_history_key(room_id),
        0,
        -1,
    )

    assert len(raw_events) == 1

    event = json.loads(raw_events[0])

    assert event["event_seq"] == 1
    assert event["room_id"] == str(room_id)
    assert event["type"] == "message"
    assert event["message_seq"] == 1
    assert event["data"]["content"] == "Primeira mensagem"


def test_same_idempotency_key_returns_original_message(
    repository_environment,
):
    redis_conn, repository, room_id = repository_environment

    original, created = repository.send_message(
        room_id=room_id,
        author="Henrique",
        content="Mensagem original",
        idempotency_key="same-key",
    )

    assert created is True

    duplicate, created = repository.send_message(
        room_id=room_id,
        author="Henrique",
        content="Mensagem original",
        idempotency_key="same-key",
    )

    assert created is False
    assert duplicate == original

    assert redis_conn.get(
        repository._seq_key(room_id)
    ) == "1"

    assert redis_conn.get(
        repository._event_seq_key(room_id)
    ) == "1"

    assert redis_conn.llen(
        repository._event_history_key(room_id)
    ) == 1

    assert redis_conn.hlen(
        repository._messages_key(room_id)
    ) == 1


def test_same_idempotency_key_with_different_payload_conflicts(
    repository_environment,
):
    redis_conn, repository, room_id = repository_environment

    repository.send_message(
        room_id=room_id,
        author="Henrique",
        content="Payload original",
        idempotency_key="conflict-key",
    )

    with pytest.raises(IdempotencyConflict):
        repository.send_message(
            room_id=room_id,
            author="Henrique",
            content="Payload diferente",
            idempotency_key="conflict-key",
        )

    assert redis_conn.get(
        repository._seq_key(room_id)
    ) == "1"

    assert redis_conn.get(
        repository._event_seq_key(room_id)
    ) == "1"

    assert redis_conn.llen(
        repository._event_history_key(room_id)
    ) == 1


def test_concurrent_requests_with_same_key_create_one_message(
    repository_environment,
):
    """
    Concurrent requests using the same idempotency key and payload
    must produce exactly one message and one event.
    """

    redis_conn, repository, room_id = repository_environment

    request_count = 12
    barrier = Barrier(request_count)

    def send_concurrently():
        barrier.wait(timeout=10)

        return repository.send_message(
            room_id=room_id,
            author="Henrique",
            content="Concurrent message",
            idempotency_key="concurrent-same-key",
        )

    with ThreadPoolExecutor(
        max_workers=request_count
    ) as executor:

        futures = [
            executor.submit(send_concurrently)
            for _ in range(request_count)
        ]

        results = [
            future.result(timeout=15)
            for future in futures
        ]

    messages = [
        message
        for message, _ in results
    ]

    created_flags = [
        created
        for _, created in results
    ]

    # Exactly one request performs the actual insertion.
    assert sum(created_flags) == 1

    # Every caller receives the same original message.
    assert all(
        message == messages[0]
        for message in messages
    )

    assert messages[0]["seq"] == 1
    assert messages[0]["content"] == "Concurrent message"

    # Only one message sequence and one event sequence are consumed.
    assert redis_conn.get(
        repository._seq_key(room_id)
    ) == "1"

    assert redis_conn.get(
        repository._event_seq_key(room_id)
    ) == "1"

    assert redis_conn.hlen(
        repository._messages_key(room_id)
    ) == 1

    assert redis_conn.llen(
        repository._event_history_key(room_id)
    ) == 1


def test_message_sequences_are_independent_of_event_sequences(
    repository_environment,
):
    redis_conn, repository, room_id = repository_environment

    first, first_created = repository.send_message(
        room_id=room_id,
        author="Henrique",
        content="First",
        idempotency_key="sequence-001",
    )

    second, second_created = repository.send_message(
        room_id=room_id,
        author="Henrique",
        content="Second",
        idempotency_key="sequence-002",
    )

    assert first_created is True
    assert second_created is True

    assert first["seq"] == 1
    assert second["seq"] == 2

    assert redis_conn.get(
        repository._seq_key(room_id)
    ) == "2"

    assert redis_conn.get(
        repository._event_seq_key(room_id)
    ) == "2"


def test_delete_creates_tombstone_and_event_only_once(
    repository_environment,
):
    redis_conn, repository, room_id = repository_environment

    message, _ = repository.send_message(
        room_id=room_id,
        author="Henrique",
        content="Message to delete",
        idempotency_key="delete-001",
    )

    deleted_message, deleted = repository.delete_message(
        room_id=room_id,
        message_seq=message["seq"],
        author="Henrique",
    )

    assert deleted is True
    assert deleted_message["deleted"] is True
    assert deleted_message["content"] is None
    assert deleted_message["deleted_at"] is not None

    assert redis_conn.get(
        repository._event_seq_key(room_id)
    ) == "2"

    # Repeating the deletion must not publish another event.
    repeated_message, deleted = repository.delete_message(
        room_id=room_id,
        message_seq=message["seq"],
        author="Henrique",
    )

    assert deleted is False
    assert repeated_message["deleted"] is True

    assert redis_conn.get(
        repository._event_seq_key(room_id)
    ) == "2"

    assert redis_conn.llen(
        repository._event_history_key(room_id)
    ) == 2


def test_delete_by_different_author_is_rejected(
    repository_environment,
):
    redis_conn, repository, room_id = repository_environment

    message, _ = repository.send_message(
        room_id=room_id,
        author="Henrique",
        content="Protected message",
        idempotency_key="protected-001",
    )

    with pytest.raises(PermissionError):
        repository.delete_message(
            room_id=room_id,
            message_seq=message["seq"],
            author="AnotherUser",
        )

    # Unauthorized deletion must not create a new event.
    assert redis_conn.get(
        repository._event_seq_key(room_id)
    ) == "1"

    assert redis_conn.llen(
        repository._event_history_key(room_id)
    ) == 1


def test_delete_nonexistent_message_raises_key_error(
    repository_environment,
):
    redis_conn, repository, room_id = repository_environment

    with pytest.raises(KeyError):
        repository.delete_message(
            room_id=room_id,
            message_seq=999,
            author="Henrique",
        )

    assert redis_conn.get(
        repository._event_seq_key(room_id)
    ) is None


def test_message_and_event_history_retention(
    repository_environment,
):
    redis_conn, repository, room_id = repository_environment

    repository.HISTORY_LIMIT = 3
    repository.EVENT_HISTORY_LIMIT = 3

    for index in range(1, 6):
        message, created = repository.send_message(
            room_id=room_id,
            author="Henrique",
            content=f"Message {index}",
            idempotency_key=f"retention-{index}",
        )

        assert created is True
        assert message["seq"] == index

    stored_messages = repository.get_messages(
        room_id=room_id,
        after_seq=0,
    )["messages"]

    assert [
        message["seq"]
        for message in stored_messages
    ] == [3, 4, 5]

    raw_events = redis_conn.lrange(
        repository._event_history_key(room_id),
        0,
        -1,
    )

    events = [
        json.loads(raw_event)
        for raw_event in raw_events
    ]

    assert [
        event["event_seq"]
        for event in events
    ] == [3, 4, 5]

    # Retention must not reset either sequence counter.
    assert redis_conn.get(
        repository._seq_key(room_id)
    ) == "5"

    assert redis_conn.get(
        repository._event_seq_key(room_id)
    ) == "5"