import logging
import threading
from collections.abc import Mapping
from typing import Any


logger = logging.getLogger(__name__)


class PresenceCleanupWorker:
    """Periodically expire inactive users from every room.

    Each Flask process may run one worker. This is safe because the
    PresenceRepository performs stale-member removal, event sequence updates,
    event-history persistence and Pub/Sub publication atomically in Redis.

    A full batch is followed by another batch for the same room. This drains
    rooms with more stale users than ``batch_size`` without delaying the
    remaining users until the next worker cycle.
    """

    DEFAULT_INTERVAL_SECONDS = 10.0
    DEFAULT_BATCH_SIZE = 100
    MAX_BATCH_SIZE = 1000

    def __init__(
        self,
        presence_service: Any,
        room_repository: Any | None = None,
        interval_seconds: float = DEFAULT_INTERVAL_SECONDS,
        batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> None:
        if presence_service is None:
            raise ValueError("presence_service is required.")

        if (
            isinstance(interval_seconds, bool)
            or not isinstance(interval_seconds, (int, float))
        ):
            raise TypeError("interval_seconds must be a number.")
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be positive.")

        self._validate_batch_size(batch_size)

        if room_repository is None:
            room_repository = getattr(presence_service, "room_repository", None)

        if room_repository is None:
            raise ValueError("room_repository is required when it is not exposed by presence_service.")

        if not callable(getattr(room_repository, "getRooms", None)):
            raise TypeError("room_repository must provide getRooms().")

        if not callable(getattr(presence_service, "expire_inactive_users", None)):
            raise TypeError("presence_service must provide expire_inactive_users().")

        self._presence_service = presence_service
        self._room_repository = room_repository
        self._interval_seconds = float(interval_seconds)
        self._batch_size = batch_size

        self._stop_event = threading.Event()
        self._lifecycle_lock = threading.Lock()
        self._run_lock = threading.Lock()
        self._thread: threading.Thread | None = None

    @classmethod
    def _validate_batch_size(cls, batch_size: int) -> None:
        if isinstance(batch_size, bool) or not isinstance(batch_size, int):
            raise TypeError("batch_size must be an integer.")
        if batch_size <= 0:
            raise ValueError("batch_size must be positive.")
        if batch_size > cls.MAX_BATCH_SIZE:
            raise ValueError(f"batch_size must not exceed {cls.MAX_BATCH_SIZE}.")

    @staticmethod
    def _room_id(room: Mapping[str, Any]) -> int:
        if not isinstance(room, Mapping):
            raise ValueError("RoomRepository returned an invalid room record.")

        raw_room_id = room.get("id")
        if isinstance(raw_room_id, bool) or not isinstance(raw_room_id, (str, int)):
            raise ValueError("RoomRepository returned an invalid room ID.")

        try:
            room_id = int(raw_room_id)
        except (TypeError, ValueError) as err:
            raise ValueError("RoomRepository returned an invalid room ID.") from err

        if room_id <= 0:
            raise ValueError("RoomRepository returned an invalid room ID.")

        return room_id

    def _expire_room(self, room_id: int) -> int:
        """Drain all currently expired users from one room in bounded calls."""
        total_expired = 0

        while True:
            result = self._presence_service.expire_inactive_users(
                room_id=room_id,
                batch_size=self._batch_size,
            )

            if not isinstance(result, Mapping):
                raise RuntimeError("PresenceService returned an invalid cleanup result.")

            count = result.get("count")
            expired_users = result.get("expired_users")

            if isinstance(count, bool) or not isinstance(count, int):
                raise RuntimeError("PresenceService returned an invalid expired-user count.")
            
            if count < 0 or count > self._batch_size:
                raise RuntimeError("PresenceService returned a count outside the requested batch.")
            
            if not isinstance(expired_users, list) or len(expired_users) != count:
                raise RuntimeError("PresenceService returned an inconsistent expired-user list.")

            total_expired += count

            # A short batch proves that no further stale users were available
            # at the time of the final atomic Redis operation.
            if count < self._batch_size:
                return total_expired

    def run_once(self) -> dict[str, Any]:
        """Run one cleanup cycle synchronously.

        Errors are isolated per room: a transient failure in one room does
        not prevent the worker from processing the remaining rooms.
        """
        with self._run_lock:
            rooms = self._room_repository.getRooms()
            if rooms is None:
                raise RuntimeError("RoomRepository returned no room collection.")

            summary: dict[str, Any] = {
                "rooms_scanned": 0,
                "users_expired": 0,
                "errors": [],
            }

            for room in rooms:
                room_id: int | None = None

                try:
                    room_id = self._room_id(room)
                    summary["rooms_scanned"] += 1
                    summary["users_expired"] += self._expire_room(room_id)

                except Exception as err:
                    logger.exception(
                        "Presence cleanup failed for room %s.",
                        room_id if room_id is not None else room,
                    )
                    summary["errors"].append(
                        {
                            "room_id": room_id,
                            "error": str(err),
                        }
                    )

            return summary

    def _run(self) -> None:
        """Worker thread loop. The first cleanup cycle runs immediately."""
        while not self._stop_event.is_set():
            try:
                summary = self.run_once()
                if summary["errors"]:
                    logger.warning(
                        "Presence cleanup cycle completed with %s room error(s).",
                        len(summary["errors"]),
                    )
                else:
                    logger.debug(
                        "Presence cleanup cycle: %s room(s), %s user(s) expired.",
                        summary["rooms_scanned"],
                        summary["users_expired"],
                    )

            except Exception:
                logger.exception("Presence cleanup cycle failed.")

            # Event.wait() makes shutdown responsive; it interrupts the sleep.
            if self._stop_event.wait(self._interval_seconds):
                break

    def start(self) -> bool:
        """Start the background thread once; return False if already running."""
        with self._lifecycle_lock:
            if self._thread is not None:
                if self._thread.is_alive():
                    return False
                raise RuntimeError("PresenceCleanupWorker cannot be restarted.")

            if self._stop_event.is_set():
                raise RuntimeError("PresenceCleanupWorker cannot start after it has been stopped.")

            self._thread = threading.Thread(
                target=self._run,
                name="presence-cleanup-worker",
                daemon=True,
            )
            self._thread.start()
            return True

    def stop(self) -> None:
        """Request shutdown and wait for the current cleanup cycle to finish."""
        self._stop_event.set()

        with self._lifecycle_lock:
            thread = self._thread

        if thread is not None and thread is not threading.current_thread():
            thread.join()

    @property
    def is_running(self) -> bool:
        with self._lifecycle_lock:
            return self._thread is not None and self._thread.is_alive()
