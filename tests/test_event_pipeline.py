
import json
from queue import Empty
from uuid import uuid4

from app.infrastructure.redis_client import RedisConnectionHandle
from app.repositories.message_repository import MessageRepository
from app.services.event_dispatcher import EventDispatcher
from app.services.redis_subscriber import RedisSubscriber


def create_test_room_id() -> int:
    return 1_000_000_000_000 + int(uuid4().int % 1_000_000_000)


def assert_no_event(subscription, timeout=0.3):
    try:
        subscription.get(timeout=timeout)
        raise AssertionError("Unexpected event received.")

    except Empty:
        pass


def main():

    redis_conn = RedisConnectionHandle().connect()
    redis_conn.ping()

    repository = MessageRepository(redis_conn)

    room_id = create_test_room_id()
    unrelated_room_id = room_id + 1

    idempotency_key = f"pipeline-test-{uuid4().hex}"

    # --------------------------------------------------
    # 1. Create two independent local dispatchers
    # --------------------------------------------------

    dispatcher_a = EventDispatcher()
    dispatcher_b = EventDispatcher()

    # Client connected to instance A.
    client_a = dispatcher_a.subscribe(room_id)

    # Client connected to instance B.
    client_b = dispatcher_b.subscribe(room_id)

    # Clients connected to another room.
    unrelated_client_a = dispatcher_a.subscribe(
        unrelated_room_id
    )

    unrelated_client_b = dispatcher_b.subscribe(
        unrelated_room_id
    )

    # --------------------------------------------------
    # 2. Create two independent Redis subscribers
    # --------------------------------------------------

    subscriber_a = RedisSubscriber(
        redis_conn=redis_conn,
        event_handler=dispatcher_a.dispatch
    )

    subscriber_b = RedisSubscriber(
        redis_conn=redis_conn,
        event_handler=dispatcher_b.dispatch
    )

    try:

        subscriber_a.start()
        subscriber_b.start()

        assert subscriber_a.wait_until_ready(timeout=5), (
            "Subscriber A failed to subscribe."
        )

        assert subscriber_b.wait_until_ready(timeout=5), (
            "Subscriber B failed to subscribe."
        )

        print("[OK] Both Redis subscribers are ready")

        # --------------------------------------------------
        # 3. Send a message through MessageRepository
        # --------------------------------------------------

        message, created = repository.send_message(
            room_id=room_id,
            author="Henrique",
            content="Teste de integração Redis Pub/Sub",
            idempotency_key=idempotency_key
        )

        assert created is True

        # Wait for both independent subscribers.
        event_a = client_a.get(timeout=3)
        event_b = client_b.get(timeout=3)

        assert event_a == event_b

        assert event_a["event_seq"] == 1
        assert event_a["room_id"] == str(room_id)
        assert event_a["type"] == "message"
        assert event_a["message_seq"] == message["seq"]

        assert event_a["data"]["content"] == (
            "Teste de integração Redis Pub/Sub"
        )

        print("[OK] Message event delivered to both instances")

        # --------------------------------------------------
        # 4. Verify room isolation
        # --------------------------------------------------

        assert_no_event(unrelated_client_a)
        assert_no_event(unrelated_client_b)

        print("[OK] Events are isolated by room")

        # --------------------------------------------------
        # 5. Verify idempotency
        # --------------------------------------------------

        duplicate, created = repository.send_message(
            room_id=room_id,
            author="Henrique",
            content="Teste de integração Redis Pub/Sub",
            idempotency_key=idempotency_key
        )

        assert created is False
        assert duplicate == message

        assert redis_conn.get(
            repository._event_seq_key(room_id)
        ) == "1"

        assert_no_event(client_a)
        assert_no_event(client_b)

        print("[OK] Idempotency prevents duplicate notifications")

        # --------------------------------------------------
        # 6. Delete the message
        # --------------------------------------------------

        deleted_message, deleted = repository.delete_message(
            room_id=room_id,
            message_seq=message["seq"],
            author="Henrique"
        )

        assert deleted is True
        assert deleted_message["deleted"] is True

        delete_event_a = client_a.get(timeout=3)
        delete_event_b = client_b.get(timeout=3)

        assert delete_event_a == delete_event_b

        assert delete_event_a["event_seq"] == 2
        assert delete_event_a["type"] == "delete"
        assert delete_event_a["message_seq"] == message["seq"]
        assert delete_event_a["data"]["deleted"] is True

        print("[OK] Delete event delivered to both instances")

        # --------------------------------------------------
        # 7. Verify persisted event history
        # --------------------------------------------------

        raw_history = redis_conn.lrange(
            repository._event_history_key(room_id),
            0,
            -1
        )

        events = [
            json.loads(raw_event)
            for raw_event in raw_history
        ]

        assert len(events) == 2

        assert [
            event["event_seq"] for event in events
        ] == [1, 2]

        assert [
            event["type"] for event in events
        ] == ["message", "delete"]

        print("[OK] Persistent event history")

        print("\nAll event pipeline tests passed.")

    finally:

        subscriber_a.stop()
        subscriber_b.stop()

        dispatcher_a.close_all()
        dispatcher_b.close_all()

        cleanup_keys = [
            repository._seq_key(room_id),
            repository._order_key(room_id),
            repository._messages_key(room_id),
            repository._event_seq_key(room_id),
            repository._event_history_key(room_id),
            repository._idempotency_key(
                room_id,
                idempotency_key
            )
        ]

        redis_conn.delete(*cleanup_keys)
        redis_conn.close()


if __name__ == "__main__":
    main()
