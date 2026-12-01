import json
from queue import Empty
from uuid import uuid4

from app.infrastructure.redis_client import RedisConnectionHandle
from app.repositories.message_repository import MessageRepository
from app.repositories.presence_repository import PresenceRepository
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

    message_repository = MessageRepository(redis_conn)
    presence_repository = PresenceRepository(redis_conn)

    room_id = create_test_room_id()
    unrelated_room_id = room_id + 1
    idempotency_key = f"pipeline-test-{uuid4().hex}"

    dispatcher_a = EventDispatcher()
    dispatcher_b = EventDispatcher()

    client_a = dispatcher_a.subscribe(room_id)
    client_b = dispatcher_b.subscribe(room_id)
    unrelated_client_a = dispatcher_a.subscribe(unrelated_room_id)
    unrelated_client_b = dispatcher_b.subscribe(unrelated_room_id)

    subscriber_a = RedisSubscriber(
        redis_conn=redis_conn,
        event_handler=dispatcher_a.dispatch,
    )
    subscriber_b = RedisSubscriber(
        redis_conn=redis_conn,
        event_handler=dispatcher_b.dispatch,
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

        # 1. Message event reaches both independent subscribers.
        message, created = message_repository.send_message(
            room_id=room_id,
            author="Henrique",
            content="Teste de integração Redis Pub/Sub",
            idempotency_key=idempotency_key,
        )
        assert created is True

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

        # 2. Room isolation remains unchanged.
        assert_no_event(unrelated_client_a)
        assert_no_event(unrelated_client_b)
        print("[OK] Events are isolated by room")

        # 3. Idempotency still suppresses duplicate message events.
        duplicate, created = message_repository.send_message(
            room_id=room_id,
            author="Henrique",
            content="Teste de integração Redis Pub/Sub",
            idempotency_key=idempotency_key,
        )
        assert created is False
        assert duplicate == message
        assert redis_conn.get(
            message_repository._event_seq_key(room_id)
        ) == "1"
        assert_no_event(client_a)
        assert_no_event(client_b)
        print("[OK] Idempotency prevents duplicate notifications")

        # 4. Delete event reaches both subscribers.
        deleted_message, deleted = message_repository.delete_message(
            room_id=room_id,
            message_seq=message["seq"],
            author="Henrique",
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

        # 5. Presence event must use the same sequence, channel and dispatchers.
        became_online = presence_repository.record_heartbeat(
            room_id=room_id,
            user_id="pipeline-user",
            timeout_ms=30_000,
        )
        assert became_online is True

        online_event_a = client_a.get(timeout=3)
        online_event_b = client_b.get(timeout=3)
        assert online_event_a == online_event_b
        assert online_event_a["event_seq"] == 3
        assert online_event_a["type"] == "user_online"
        assert online_event_a["data"]["user_id"] == "pipeline-user"

        # A repeated heartbeat updates the score but emits no second event.
        assert presence_repository.record_heartbeat(
            room_id=room_id,
            user_id="pipeline-user",
            timeout_ms=30_000,
        ) is False
        assert redis_conn.get(
            message_repository._event_seq_key(room_id)
        ) == "3"
        assert_no_event(client_a)
        assert_no_event(client_b)
        print("[OK] Presence event delivered and duplicate online event suppressed")

        # 6. Persisted history preserves total order across event categories.
        raw_history = redis_conn.lrange(
            message_repository._event_history_key(room_id),
            0,
            -1,
        )
        events = [json.loads(raw_event) for raw_event in raw_history]

        assert len(events) == 3
        assert [event["event_seq"] for event in events] == [1, 2, 3]
        assert [event["type"] for event in events] == [
            "message",
            "delete",
            "user_online",
        ]
        print("[OK] Shared event sequence and persistent history")
        print("\nAll event pipeline tests passed.")

    finally:
        subscriber_a.stop()
        subscriber_b.stop()
        dispatcher_a.close_all()
        dispatcher_b.close_all()

        cleanup_keys = [
            message_repository._seq_key(room_id),
            message_repository._order_key(room_id),
            message_repository._messages_key(room_id),
            message_repository._event_seq_key(room_id),
            message_repository._event_history_key(room_id),
            message_repository._idempotency_key(room_id, idempotency_key),
            presence_repository._presence_key(room_id),
        ]
        redis_conn.delete(*cleanup_keys)
        redis_conn.close()


if __name__ == "__main__":
    main()
