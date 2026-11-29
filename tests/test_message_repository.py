
import json
from uuid import uuid4

from app.infrastructure.redis_client import RedisConnectionHandle
from app.repositories.message_repository import (
    MessageRepository,
    IdempotencyConflict
)


def create_test_room_id() -> int:
    return 1_000_000_000_000 + int(uuid4().int % 1_000_000_000)


def cleanup_room(redis_conn, repository, room_id, idempotency_keys):
    """
    Removes all Redis keys created by a test room.
    """

    keys = [
        repository._seq_key(room_id),
        repository._order_key(room_id),
        repository._messages_key(room_id),
        repository._event_seq_key(room_id),
        repository._event_history_key(room_id),
    ]

    keys.extend(
        repository._idempotency_key(room_id, key)
        for key in idempotency_keys
    )

    redis_conn.delete(*keys)


def main():

    redis_conn = RedisConnectionHandle().connect()
    redis_conn.ping()

    repository = MessageRepository(redis_conn)

    basic_room = create_test_room_id()
    retention_room = create_test_room_id()

    basic_keys = [
        "test-send-001",
        "test-send-002"
    ]

    retention_keys = [
        f"test-retention-{i}"
        for i in range(1, 6)
    ]

    try:

        # --------------------------------------------------
        # TEST 1: Send a new message and generate an event
        # --------------------------------------------------

        message, created = repository.send_message(
            room_id=basic_room,
            author="Henrique",
            content="Primeira mensagem de teste",
            idempotency_key=basic_keys[0]
        )

        assert created is True
        assert message["seq"] == 1
        assert message["author"] == "Henrique"
        assert message["deleted"] is False

        event_seq = redis_conn.get(
            repository._event_seq_key(basic_room)
        )

        assert event_seq == "1"

        raw_events = redis_conn.lrange(
            repository._event_history_key(basic_room),
            0,
            -1
        )

        assert len(raw_events) == 1

        event = json.loads(raw_events[0])

        assert event["event_seq"] == 1
        assert event["room_id"] == str(basic_room)
        assert event["type"] == "message"
        assert event["message_seq"] == 1
        assert event["data"]["content"] == "Primeira mensagem de teste"

        print("[OK] New message and event creation")

        # --------------------------------------------------
        # TEST 2: Repeat the same idempotent request
        # --------------------------------------------------

        duplicate, created = repository.send_message(
            room_id=basic_room,
            author="Henrique",
            content="Primeira mensagem de teste",
            idempotency_key=basic_keys[0]
        )

        assert created is False
        assert duplicate == message

        assert redis_conn.get(
            repository._event_seq_key(basic_room)
        ) == "1"

        assert redis_conn.llen(
            repository._event_history_key(basic_room)
        ) == 1

        print("[OK] Idempotency prevents duplicate events")

        # --------------------------------------------------
        # TEST 3: Same key with a different payload
        # --------------------------------------------------

        try:

            repository.send_message(
                room_id=basic_room,
                author="Henrique",
                content="Conteúdo diferente",
                idempotency_key=basic_keys[0]
            )

            raise AssertionError(
                "Expected IdempotencyConflict was not raised."
            )

        except IdempotencyConflict:
            pass

        assert redis_conn.get(
            repository._event_seq_key(basic_room)
        ) == "1"

        assert redis_conn.llen(
            repository._event_history_key(basic_room)
        ) == 1

        print("[OK] Idempotency conflict does not generate events")

        # --------------------------------------------------
        # TEST 4: Send a second message
        # --------------------------------------------------

        second_message, created = repository.send_message(
            room_id=basic_room,
            author="Henrique",
            content="Segunda mensagem de teste",
            idempotency_key=basic_keys[1]
        )

        assert created is True
        assert second_message["seq"] == 2

        assert redis_conn.get(
            repository._event_seq_key(basic_room)
        ) == "2"

        print("[OK] Independent message and event sequences")

        # --------------------------------------------------
        # TEST 5: Unauthorized deletion
        # --------------------------------------------------

        try:

            repository.delete_message(
                room_id=basic_room,
                message_seq=2,
                author="OutroUsuario"
            )

            raise AssertionError(
                "Expected PermissionError was not raised."
            )

        except PermissionError:
            pass

        assert redis_conn.get(
            repository._event_seq_key(basic_room)
        ) == "2"

        assert redis_conn.llen(
            repository._event_history_key(basic_room)
        ) == 2

        print("[OK] Unauthorized deletion does not generate events")

        # --------------------------------------------------
        # TEST 6: Successful deletion
        # --------------------------------------------------

        deleted_message, deleted = repository.delete_message(
            room_id=basic_room,
            message_seq=2,
            author="Henrique"
        )

        assert deleted is True
        assert deleted_message["seq"] == 2
        assert deleted_message["deleted"] is True
        assert deleted_message["content"] is None
        assert deleted_message["deleted_at"] is not None

        assert redis_conn.get(
            repository._event_seq_key(basic_room)
        ) == "3"

        print("[OK] Tombstone and delete event creation")

        # --------------------------------------------------
        # TEST 7: Repeated deletion
        # --------------------------------------------------

        repeated_message, deleted = repository.delete_message(
            room_id=basic_room,
            message_seq=2,
            author="Henrique"
        )

        assert deleted is False
        assert repeated_message["deleted"] is True

        assert redis_conn.get(
            repository._event_seq_key(basic_room)
        ) == "3"

        assert redis_conn.llen(
            repository._event_history_key(basic_room)
        ) == 3

        print("[OK] Repeated deletion does not generate events")

        # --------------------------------------------------
        # TEST 8: Deletion of a nonexistent message
        # --------------------------------------------------

        try:

            repository.delete_message(
                room_id=basic_room,
                message_seq=999,
                author="Henrique"
            )

            raise AssertionError(
                "Expected KeyError was not raised."
            )

        except KeyError:
            pass

        assert redis_conn.get(
            repository._event_seq_key(basic_room)
        ) == "3"

        print("[OK] Nonexistent message deletion")

        # --------------------------------------------------
        # TEST 9: Validate event history
        # --------------------------------------------------

        raw_events = redis_conn.lrange(
            repository._event_history_key(basic_room),
            0,
            -1
        )

        events = [
            json.loads(raw_event)
            for raw_event in raw_events
        ]

        assert [event["event_seq"] for event in events] == [1, 2, 3]

        assert [
            event["type"] for event in events
        ] == ["message", "message", "delete"]

        delete_event = events[2]

        assert delete_event["message_seq"] == 2
        assert delete_event["data"]["deleted"] is True
        assert delete_event["data"]["content"] is None

        print("[OK] Event history ordering and structure")

        # --------------------------------------------------
        # TEST 10: Message and event history retention
        # --------------------------------------------------

        # Use a small retention limit to test trimming.
        repository.HISTORY_LIMIT = 3
        repository.EVENT_HISTORY_LIMIT = 3

        for i, idempotency_key in enumerate(retention_keys, start=1):

            message, created = repository.send_message(
                room_id=retention_room,
                author="Henrique",
                content=f"Mensagem {i}",
                idempotency_key=idempotency_key
            )

            assert created is True
            assert message["seq"] == i

        # Message history must retain only the last 3 messages.
        message_order = redis_conn.lrange(
            repository._order_key(retention_room),
            0,
            -1
        )

        assert message_order == ["3", "4", "5"]

        assert redis_conn.hlen(
            repository._messages_key(retention_room)
        ) == 3

        # Event history must retain only the last 3 events.
        raw_events = redis_conn.lrange(
            repository._event_history_key(retention_room),
            0,
            -1
        )

        events = [
            json.loads(raw_event)
            for raw_event in raw_events
        ]

        assert [
            event["event_seq"] for event in events
        ] == [3, 4, 5]

        # The sequence counter must not be trimmed.
        assert redis_conn.get(
            repository._event_seq_key(retention_room)
        ) == "5"

        assert redis_conn.get(
            repository._seq_key(retention_room)
        ) == "5"

        print("[OK] Message and event history retention")

        print("\nAll MessageRepository tests passed.")

    finally:

        cleanup_room(
            redis_conn,
            repository,
            basic_room,
            basic_keys
        )

        cleanup_room(
            redis_conn,
            repository,
            retention_room,
            retention_keys
        )

        redis_conn.close()


if __name__ == "__main__":
    main()
