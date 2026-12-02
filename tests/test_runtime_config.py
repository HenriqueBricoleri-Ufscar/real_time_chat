import pytest

from app.utils.config import positive_int_from_env


def test_positive_int_from_env_uses_default_when_missing(monkeypatch):
    monkeypatch.delenv("MESSAGE_HISTORY_LIMIT", raising=False)

    assert positive_int_from_env("MESSAGE_HISTORY_LIMIT", 1000) == 1000


def test_positive_int_from_env_reads_positive_integer(monkeypatch):
    monkeypatch.setenv("MESSAGE_HISTORY_LIMIT", "250")

    assert positive_int_from_env("MESSAGE_HISTORY_LIMIT", 1000) == 250


@pytest.mark.parametrize("value", ["0", "-1"])
def test_positive_int_from_env_rejects_non_positive_values(monkeypatch, value):
    monkeypatch.setenv("MESSAGE_HISTORY_LIMIT", value)

    with pytest.raises(ValueError, match="greater than zero"):
        positive_int_from_env("MESSAGE_HISTORY_LIMIT", 1000)


def test_positive_int_from_env_rejects_non_integer(monkeypatch):
    monkeypatch.setenv("MESSAGE_HISTORY_LIMIT", "many")

    with pytest.raises(ValueError, match="must be an integer"):
        positive_int_from_env("MESSAGE_HISTORY_LIMIT", 1000)


def test_message_service_applies_history_limit_from_environment(
    monkeypatch,
):
    import app.services.message_service as message_service_module

    class FakeMessageRepository:
        HISTORY_LIMIT = 1000

        def __init__(self, redis_client):
            self.redis_client = redis_client

    class FakeRoomRepository:
        def __init__(self, redis_client):
            self.redis_client = redis_client

    monkeypatch.setattr(
        message_service_module,
        "MessageRepository",
        FakeMessageRepository,
    )
    monkeypatch.setattr(
        message_service_module,
        "RoomRepository",
        FakeRoomRepository,
    )
    monkeypatch.setenv("MESSAGE_HISTORY_LIMIT", "75")

    service = message_service_module.MessageService(redis_client=object())

    assert service.message_repository.HISTORY_LIMIT == 75
