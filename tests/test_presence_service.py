import pytest

from app.services.presence_service import PresenceService


class FakePresenceRepository:
    def __init__(self):
        self.heartbeat_calls = []
        self.list_calls = []
        self.expiration_calls = []
        self.heartbeat_result = True
        self.active_users = []
        self.expired_users = []

    def record_heartbeat(self, room_id, user_id, timeout_ms):
        self.heartbeat_calls.append(
            {
                "room_id": room_id,
                "user_id": user_id,
                "timeout_ms": timeout_ms,
            }
        )
        return self.heartbeat_result

    def get_active_users(self, room_id, timeout_ms):
        self.list_calls.append(
            {"room_id": room_id, "timeout_ms": timeout_ms}
        )
        return list(self.active_users)

    def expire_inactive_users(self, room_id, timeout_ms, batch_size):
        self.expiration_calls.append(
            {
                "room_id": room_id,
                "timeout_ms": timeout_ms,
                "batch_size": batch_size,
            }
        )
        return list(self.expired_users)


class FakeRoomRepository:
    def __init__(self, existing_rooms=None):
        self.existing_rooms = (
            set(existing_rooms) if existing_rooms is not None else {1}
        )
        self.calls = []

    def getRoom(self, room_id):
        self.calls.append(room_id)
        if room_id not in self.existing_rooms:
            return None
        return {"id": str(room_id), "name": "Test room"}


def make_service(
    *,
    existing_rooms=None,
    presence_repository=None,
):
    presence_repository = presence_repository or FakePresenceRepository()
    room_repository = FakeRoomRepository(existing_rooms)

    service = PresenceService(
        redis_conn=None,
        presence_repository=presence_repository,
        room_repository=room_repository,
    )
    return service, presence_repository, room_repository


def test_heartbeat_uses_thirty_second_timeout_and_returns_online_transition():
    service, repository, room_repository = make_service()
    repository.heartbeat_result = True

    result = service.heartbeat(1, " user-1 ")

    assert result == {
        "room_id": 1,
        "user_id": "user-1",
        "status": "online",
        "became_online": True,
    }
    assert repository.heartbeat_calls == [
        {
            "room_id": 1,
            "user_id": "user-1",
            "timeout_ms": 30_000,
        }
    ]
    assert room_repository.calls == [1]


def test_repeated_heartbeat_reports_no_new_online_transition():
    service, repository, _ = make_service()
    repository.heartbeat_result = False

    result = service.heartbeat(1, "user-1")

    assert result["status"] == "online"
    assert result["became_online"] is False
    assert len(repository.heartbeat_calls) == 1


def test_integer_user_id_is_normalized_to_string():
    service, repository, _ = make_service()

    result = service.heartbeat(1, 42)

    assert result["user_id"] == "42"
    assert repository.heartbeat_calls[0]["user_id"] == "42"


def test_list_presence_returns_repository_users_and_count():
    service, repository, _ = make_service()
    repository.active_users = [
        {"user_id": "user-1", "last_seen_ms": 1_800_000_000_000},
        {"user_id": "user-2", "last_seen_ms": 1_800_000_000_100},
    ]

    result = service.list_presence(1)

    assert result == {
        "room_id": 1,
        "users": repository.active_users,
        "count": 2,
    }
    assert repository.list_calls == [
        {"room_id": 1, "timeout_ms": 30_000}
    ]


def test_list_presence_returns_empty_list_when_no_users_are_active():
    service, repository, _ = make_service()
    repository.active_users = []

    result = service.list_presence(1)

    assert result == {"room_id": 1, "users": [], "count": 0}


def test_expire_inactive_users_uses_timeout_and_default_batch_size():
    service, repository, _ = make_service()
    repository.expired_users = ["user-1", "user-2"]

    result = service.expire_inactive_users(1)

    assert result == {
        "room_id": 1,
        "expired_users": ["user-1", "user-2"],
        "count": 2,
    }
    assert repository.expiration_calls == [
        {
            "room_id": 1,
            "timeout_ms": 30_000,
            "batch_size": 100,
        }
    ]


def test_expire_inactive_users_accepts_custom_batch_size():
    service, repository, _ = make_service()
    repository.expired_users = ["user-1"]

    result = service.expire_inactive_users(1, batch_size=1)

    assert result["count"] == 1
    assert repository.expiration_calls[0]["batch_size"] == 1


@pytest.mark.parametrize("operation", ["heartbeat", "list_presence", "expire"])
def test_unknown_room_is_rejected_before_repository_operation(operation):
    service, repository, _ = make_service(existing_rooms=set())

    with pytest.raises(LookupError, match="Room not found"):
        if operation == "heartbeat":
            service.heartbeat(999, "user-1")
        elif operation == "list_presence":
            service.list_presence(999)
        else:
            service.expire_inactive_users(999)

    assert repository.heartbeat_calls == []
    assert repository.list_calls == []
    assert repository.expiration_calls == []


@pytest.mark.parametrize("invalid_room_id", [0, -1, True, "1", 1.5])
def test_invalid_room_id_is_rejected(invalid_room_id):
    service, repository, room_repository = make_service()

    with pytest.raises((TypeError, ValueError)):
        service.heartbeat(invalid_room_id, "user-1")

    assert room_repository.calls == []
    assert repository.heartbeat_calls == []


@pytest.mark.parametrize("invalid_user_id", [None, True, False, 1.5, [], {}])
def test_invalid_user_id_type_is_rejected(invalid_user_id):
    service, repository, _ = make_service()

    with pytest.raises(TypeError):
        service.heartbeat(1, invalid_user_id)

    assert repository.heartbeat_calls == []


@pytest.mark.parametrize("invalid_user_id", ["", "   "])
def test_empty_user_id_is_rejected(invalid_user_id):
    service, repository, _ = make_service()

    with pytest.raises(ValueError):
        service.heartbeat(1, invalid_user_id)

    assert repository.heartbeat_calls == []


@pytest.mark.parametrize("invalid_batch_size", [0, -1, True, 1.5, "10"])
def test_invalid_batch_size_is_rejected(invalid_batch_size):
    service, repository, _ = make_service()

    with pytest.raises((TypeError, ValueError)):
        service.expire_inactive_users(1, batch_size=invalid_batch_size)

    assert repository.expiration_calls == []


def test_batch_size_above_service_limit_is_rejected():
    service, repository, _ = make_service()

    with pytest.raises(ValueError, match="must not exceed"):
        service.expire_inactive_users(
            1,
            batch_size=PresenceService.MAX_CLEANUP_BATCH_SIZE + 1,
        )

    assert repository.expiration_calls == []


def test_constructor_requires_redis_when_dependencies_are_not_injected():
    with pytest.raises(ValueError, match="redis_conn is required"):
        PresenceService()
