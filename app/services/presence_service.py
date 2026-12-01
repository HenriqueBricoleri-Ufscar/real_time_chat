from typing import Any


class PresenceService:
    """Apply the room-presence business rules over PresenceRepository.

    The repository owns Redis operations and atomic event publication. This
    service owns input validation, room existence checks, and the presence
    timing policy shared by all Flask replicas.
    """

    HEARTBEAT_INTERVAL_SECONDS = 10
    OFFLINE_TIMEOUT_SECONDS = 30
    OFFLINE_TIMEOUT_MS = OFFLINE_TIMEOUT_SECONDS * 1000

    DEFAULT_CLEANUP_BATCH_SIZE = 100
    MAX_CLEANUP_BATCH_SIZE = 1000

    def __init__(self, redis_conn: Any = None, presence_repository: Any = None, room_repository: Any = None) -> None:
        # Imports are delayed so this service can be unit-tested with fake
        # repositories without requiring a live Redis connection.
        if presence_repository is None or room_repository is None:
            if redis_conn is None:
                raise ValueError("redis_conn is required when repositories are not injected.")

            if presence_repository is None:
                from app.repositories.presence_repository import PresenceRepository

                presence_repository = PresenceRepository(redis_conn)

            if room_repository is None:
                from app.repositories.room_repository import RoomRepository

                room_repository = RoomRepository(redis_conn)

        self.presence_repository = presence_repository
        self.room_repository = room_repository

    # ------------------------------------------------------------------
    # Validation
    # ------------------------------------------------------------------

    @staticmethod
    def _validate_room_id(room_id: int) -> None:
        if isinstance(room_id, bool) or not isinstance(room_id, int):
            raise TypeError("room_id must be an integer.")

        if room_id <= 0:
            raise ValueError("room_id must be positive.")

    @staticmethod
    def _normalize_user_id(user_id: str | int) -> str:
        if isinstance(user_id, bool) or not isinstance(user_id, (str, int)):
            raise TypeError("user_id must be a string or integer.")

        normalized = str(user_id).strip()
        if not normalized:
            raise ValueError("user_id must not be empty.")

        return normalized

    @staticmethod
    def _validate_batch_size(batch_size: int) -> None:
        if isinstance(batch_size, bool) or not isinstance(batch_size, int):
            raise TypeError("batch_size must be an integer.")

        if batch_size <= 0:
            raise ValueError("batch_size must be positive.")

        if batch_size > PresenceService.MAX_CLEANUP_BATCH_SIZE:
            raise ValueError(
                "batch_size must not exceed "
                f"{PresenceService.MAX_CLEANUP_BATCH_SIZE}."
            )

    def _validate_room_exists(self, room_id: int) -> None:
        self._validate_room_id(room_id)

        if not self.room_repository.getRoom(room_id):
            raise LookupError("Room not found.")

    # ------------------------------------------------------------------
    # Presence operations
    # ------------------------------------------------------------------

    def heartbeat(self, room_id: int, user_id: str | int) -> dict[str, Any]:
        """Refresh a user's activity and return the resulting online state.

        A new ``user_online`` transition is emitted by the repository only
        when the user was absent or had already exceeded the 30-second
        inactivity timeout. Repeated heartbeats do not create extra events.
        """
        self._validate_room_exists(room_id)
        normalized_user_id = self._normalize_user_id(user_id)

        became_online = self.presence_repository.record_heartbeat(
            room_id=room_id,
            user_id=normalized_user_id,
            timeout_ms=self.OFFLINE_TIMEOUT_MS,
        )

        return {
            "room_id": room_id,
            "user_id": normalized_user_id,
            "status": "online",
            "became_online": became_online,
        }

    def list_presence(self, room_id: int) -> dict[str, Any]:
        """Return users with a heartbeat inside the 30-second window."""
        self._validate_room_exists(room_id)

        users = self.presence_repository.get_active_users(
            room_id=room_id,
            timeout_ms=self.OFFLINE_TIMEOUT_MS,
        )

        return {
            "room_id": room_id,
            "users": users,
            "count": len(users),
        }

    def expire_inactive_users(self, room_id: int, batch_size: int = DEFAULT_CLEANUP_BATCH_SIZE) -> dict[str, Any]:
        """Expire one bounded batch of inactive users.

        This method is the service-layer entry point for the periodic cleanup
        worker planned for P4.4. Scheduling and worker lifecycle are not part
        of this class.
        """
        self._validate_room_exists(room_id)
        self._validate_batch_size(batch_size)

        expired_users = self.presence_repository.expire_inactive_users(
            room_id=room_id,
            timeout_ms=self.OFFLINE_TIMEOUT_MS,
            batch_size=batch_size,
        )

        return {
            "room_id": room_id,
            "expired_users": expired_users,
            "count": len(expired_users),
        }
