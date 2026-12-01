import json
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest

from app.infrastructure.redis_client import RedisConnectionHandle
from app.repositories.message_repository import MessageRepository
from app.repositories.presence_repository import PresenceRepository


TIMEOUT_MS = 30_000


@pytest.fixture
def presence_environment():
    redis_conn = RedisConnectionHandle().connect()
    redis_conn.ping()

    # Large unique IDs prevent collisions with application or other tests.
    room_id = 1_000_000_000_000 + int(uuid4().int % 1_000_000_000)
    repository = PresenceRepository(redis_conn)

    try:
        yield redis_conn, repository, room_id
    finally:
        redis_conn.delete(
            PresenceRepository._presence_key(room_id),
            PresenceRepository._event_seq_key(room_id),
            PresenceRepository._event_history_key(room_id),
        )
        redis_conn.close()


def read_event_history(redis_conn, room_id):
    raw_events = redis_conn.lrange(
        PresenceRepository._event_history_key(room_id),
        0,
        -1,
    )
    return [json.loads(raw_event) for raw_event in raw_events]


def redis_now_ms(redis_conn):
    seconds, microseconds = redis_conn.time()
    return seconds * 1000 + microseconds // 1000


def test_first_heartbeat_registers_user_and_persists_online_event(
    presence_environment,
):
    redis_conn, repository, room_id = presence_environment

    became_online = repository.record_heartbeat(
        room_id,
        "user-1",
        TIMEOUT_MS,
    )

    assert became_online is True

    active_users = repository.get_active_users(room_id, TIMEOUT_MS)
    assert len(active_users) == 1
    assert active_users[0]["user_id"] == "user-1"
    assert isinstance(active_users[0]["last_seen_ms"], int)

    events = read_event_history(redis_conn, room_id)
    assert len(events) == 1
    assert events[0]["event_seq"] == 1
    assert events[0]["room_id"] == str(room_id)
    assert events[0]["type"] == "user_online"
    assert events[0]["data"]["user_id"] == "user-1"
    assert redis_conn.get(
        PresenceRepository._event_seq_key(room_id)
    ) == "1"


def test_repeated_heartbeat_updates_score_without_duplicate_online_event(
    presence_environment,
):
    redis_conn, repository, room_id = presence_environment
    presence_key = PresenceRepository._presence_key(room_id)

    assert repository.record_heartbeat(
        room_id,
        "user-1",
        TIMEOUT_MS,
    ) is True

    previous_score = float(redis_conn.zscore(presence_key, "user-1"))

    # Ensure the Redis millisecond timestamp can advance between calls.
    time.sleep(0.01)

    assert repository.record_heartbeat(
        room_id,
        "user-1",
        TIMEOUT_MS,
    ) is False

    current_score = float(redis_conn.zscore(presence_key, "user-1"))
    assert current_score >= previous_score
    assert len(read_event_history(redis_conn, room_id)) == 1
    assert redis_conn.get(
        PresenceRepository._event_seq_key(room_id)
    ) == "1"



def test_concurrent_heartbeats_emit_only_one_online_transition(
    presence_environment,
):
    redis_conn, repository, room_id = presence_environment

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(
            executor.map(
                lambda _: repository.record_heartbeat(
                    room_id, "same-user", TIMEOUT_MS
                ),
                range(2),
            )
        )

    assert sorted(results) == [False, True]
    events = read_event_history(redis_conn, room_id)
    assert len(events) == 1
    assert events[0]["type"] == "user_online"
    assert redis_conn.get(
        PresenceRepository._event_seq_key(room_id)
    ) == "1"

def test_heartbeat_after_staleness_creates_a_new_online_transition(
    presence_environment,
):
    redis_conn, repository, room_id = presence_environment
    presence_key = PresenceRepository._presence_key(room_id)

    assert repository.record_heartbeat(
        room_id,
        "user-1",
        TIMEOUT_MS,
    ) is True

    stale_score = redis_now_ms(redis_conn) - TIMEOUT_MS - 1
    redis_conn.zadd(presence_key, {"user-1": stale_score})

    assert repository.record_heartbeat(
        room_id,
        "user-1",
        TIMEOUT_MS,
    ) is True

    events = read_event_history(redis_conn, room_id)
    assert [event["type"] for event in events] == [
        "user_online",
        "user_offline",
        "user_online",
    ]
    assert [event["event_seq"] for event in events] == [1, 2, 3]


def test_get_active_users_excludes_stale_members(presence_environment):
    redis_conn, repository, room_id = presence_environment
    presence_key = PresenceRepository._presence_key(room_id)

    repository.record_heartbeat(room_id, "active-user", TIMEOUT_MS)

    stale_score = redis_now_ms(redis_conn) - TIMEOUT_MS - 1
    redis_conn.zadd(presence_key, {"stale-user": stale_score})

    active_users = repository.get_active_users(room_id, TIMEOUT_MS)
    assert [user["user_id"] for user in active_users] == ["active-user"]


def test_expiration_removes_stale_users_and_emits_offline_once(
    presence_environment,
):
    redis_conn, repository, room_id = presence_environment
    presence_key = PresenceRepository._presence_key(room_id)

    repository.record_heartbeat(room_id, "user-1", TIMEOUT_MS)
    repository.record_heartbeat(room_id, "user-2", TIMEOUT_MS)

    stale_score = redis_now_ms(redis_conn) - TIMEOUT_MS - 1
    redis_conn.zadd(
        presence_key,
        {"user-1": stale_score, "user-2": stale_score},
    )

    expired_users = repository.expire_inactive_users(room_id, TIMEOUT_MS)
    assert set(expired_users) == {"user-1", "user-2"}
    assert redis_conn.zcard(presence_key) == 0

    events = read_event_history(redis_conn, room_id)
    assert [event["event_seq"] for event in events] == [1, 2, 3, 4]
    assert [event["type"] for event in events] == [
        "user_online",
        "user_online",
        "user_offline",
        "user_offline",
    ]
    assert {
        event["data"]["user_id"]
        for event in events
        if event["type"] == "user_offline"
    } == {"user-1", "user-2"}

    # A second cleanup must not produce duplicate offline transitions.
    assert repository.expire_inactive_users(room_id, TIMEOUT_MS) == []
    assert redis_conn.get(
        PresenceRepository._event_seq_key(room_id)
    ) == "4"
    assert len(read_event_history(redis_conn, room_id)) == 4



def test_concurrent_cleanup_workers_emit_offline_only_once(
    presence_environment,
):
    redis_conn, repository, room_id = presence_environment
    presence_key = PresenceRepository._presence_key(room_id)

    repository.record_heartbeat(room_id, "user-1", TIMEOUT_MS)
    stale_score = redis_now_ms(redis_conn) - TIMEOUT_MS - 1
    redis_conn.zadd(presence_key, {"user-1": stale_score})

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(
            executor.map(
                lambda _: repository.expire_inactive_users(
                    room_id, TIMEOUT_MS
                ),
                range(2),
            )
        )

    assert sum(len(result) for result in results) == 1
    assert {user_id for result in results for user_id in result} == {"user-1"}

    events = read_event_history(redis_conn, room_id)
    assert [event["type"] for event in events] == [
        "user_online",
        "user_offline",
    ]
    assert [event["event_seq"] for event in events] == [1, 2]

def test_expiration_respects_batch_size(presence_environment):
    redis_conn, repository, room_id = presence_environment
    presence_key = PresenceRepository._presence_key(room_id)

    repository.record_heartbeat(room_id, "user-1", TIMEOUT_MS)
    repository.record_heartbeat(room_id, "user-2", TIMEOUT_MS)

    stale_score = redis_now_ms(redis_conn) - TIMEOUT_MS - 1
    redis_conn.zadd(
        presence_key,
        {"user-1": stale_score, "user-2": stale_score},
    )

    first_batch = repository.expire_inactive_users(
        room_id,
        TIMEOUT_MS,
        batch_size=1,
    )
    second_batch = repository.expire_inactive_users(
        room_id,
        TIMEOUT_MS,
        batch_size=1,
    )

    assert len(first_batch) == 1
    assert len(second_batch) == 1
    assert set(first_batch + second_batch) == {"user-1", "user-2"}
    assert redis_conn.get(
        PresenceRepository._event_seq_key(room_id)
    ) == "4"


def test_online_event_is_published_to_the_room_channel(presence_environment):
    redis_conn, repository, room_id = presence_environment
    channel = PresenceRepository._events_channel(room_id)
    pubsub = redis_conn.pubsub()

    try:
        pubsub.subscribe(channel)
        confirmation = pubsub.get_message(timeout=2)
        assert confirmation is not None
        assert confirmation["type"] == "subscribe"

        repository.record_heartbeat(room_id, "user-1", TIMEOUT_MS)

        published = pubsub.get_message(timeout=2)
        assert published is not None
        assert published["type"] == "message"
        assert published["channel"] == channel

        event = json.loads(published["data"])
        assert event["type"] == "user_online"
        assert event["data"]["user_id"] == "user-1"
    finally:
        pubsub.close()


def test_presence_events_share_the_message_event_sequence(
    presence_environment,
):
    redis_conn, presence_repository, room_id = presence_environment
    message_repository = MessageRepository(redis_conn)
    idempotency_key = f"presence-test-{uuid4().hex}"

    try:
        message, created = message_repository.send_message(
            room_id=room_id,
            author="test-author",
            content="message before presence event",
            idempotency_key=idempotency_key,
        )
        assert created is True
        assert message["seq"] == 1

        assert presence_repository.record_heartbeat(
            room_id,
            "user-1",
            TIMEOUT_MS,
        ) is True

        events = read_event_history(redis_conn, room_id)
        assert [event["event_seq"] for event in events] == [1, 2]
        assert [event["type"] for event in events] == [
            "message",
            "user_online",
        ]
        assert redis_conn.get(
            PresenceRepository._event_seq_key(room_id)
        ) == "2"
    finally:
        redis_conn.delete(
            message_repository._seq_key(room_id),
            message_repository._order_key(room_id),
            message_repository._messages_key(room_id),
            message_repository._idempotency_key(room_id, idempotency_key),
        )


@pytest.mark.parametrize("invalid_room_id", [0, -1, True, "1"])
def test_invalid_room_id_is_rejected(presence_environment, invalid_room_id):
    _, repository, _ = presence_environment

    with pytest.raises((TypeError, ValueError)):
        repository.record_heartbeat(
            invalid_room_id,
            "user-1",
            TIMEOUT_MS,
        )


@pytest.mark.parametrize("invalid_timeout", [0, -1, True, "30000"])
def test_invalid_timeout_is_rejected(presence_environment, invalid_timeout):
    _, repository, room_id = presence_environment

    with pytest.raises((TypeError, ValueError)):
        repository.get_active_users(room_id, invalid_timeout)


def test_invalid_user_id_is_rejected(presence_environment):
    _, repository, room_id = presence_environment

    with pytest.raises((TypeError, ValueError)):
        repository.record_heartbeat(room_id, "   ", TIMEOUT_MS)

    with pytest.raises(TypeError):
        repository.record_heartbeat(room_id, True, TIMEOUT_MS)


def test_invalid_expiration_batch_size_is_rejected(presence_environment):
    _, repository, room_id = presence_environment

    with pytest.raises((TypeError, ValueError)):
        repository.expire_inactive_users(room_id, TIMEOUT_MS, batch_size=0)

    with pytest.raises(ValueError):
        repository.expire_inactive_users(
            room_id,
            TIMEOUT_MS,
            batch_size=PresenceRepository.MAX_EXPIRATION_BATCH_SIZE + 1,
        )
