import threading
import time

import pytest

from app.services.presence_cleanup_worker import PresenceCleanupWorker


class FakeRoomRepository:
    def __init__(self, rooms=None, error=None):
        self.rooms = rooms if rooms is not None else [
            {"id": "1", "name": "Room 1"},
            {"id": "2", "name": "Room 2"},
        ]
        self.error = error
        self.calls = 0

    def getRooms(self):
        self.calls += 1
        if self.error is not None:
            raise self.error
        return self.rooms


class FakePresenceService:
    def __init__(self, batch_results=None, errors=None, room_repository=None):
        self.room_repository = room_repository
        self.batch_results = batch_results or {}
        self.errors = errors or {}
        self.calls = []
        self._positions = {}
        self._lock = threading.Lock()

    def expire_inactive_users(self, room_id, batch_size):
        with self._lock:
            self.calls.append((room_id, batch_size))
            if room_id in self.errors:
                raise self.errors[room_id]

            results = self.batch_results.get(room_id, [{"expired_users": [], "count": 0}])
            position = self._positions.get(room_id, 0)
            self._positions[room_id] = position + 1
            return results[min(position, len(results) - 1)]


def make_worker(rooms=None, batch_results=None, errors=None, interval_seconds=10, batch_size=2):
    room_repository = FakeRoomRepository(rooms=rooms)
    service = FakePresenceService(
        batch_results=batch_results,
        errors=errors,
        room_repository=room_repository,
    )
    worker = PresenceCleanupWorker(
        presence_service=service,
        interval_seconds=interval_seconds,
        batch_size=batch_size,
    )
    return worker, service, room_repository


def test_run_once_scans_each_room_and_expires_stale_users():
    worker, service, room_repository = make_worker(
        batch_results={
            1: [{"expired_users": ["a"], "count": 1}],
            2: [{"expired_users": ["b", "c"], "count": 2}, {"expired_users": [], "count": 0}],
        }
    )

    result = worker.run_once()

    assert result == {
        "rooms_scanned": 2,
        "users_expired": 3,
        "errors": [],
    }
    assert room_repository.calls == 1
    assert service.calls == [(1, 2), (2, 2), (2, 2)]


def test_run_once_drains_multiple_full_batches_until_a_short_batch():
    worker, service, _ = make_worker(
        rooms=[{"id": 7}],
        batch_results={
            7: [
                {"expired_users": ["a", "b"], "count": 2},
                {"expired_users": ["c", "d"], "count": 2},
                {"expired_users": ["e"], "count": 1},
            ]
        },
    )

    result = worker.run_once()

    assert result["users_expired"] == 5
    assert service.calls == [(7, 2), (7, 2), (7, 2)]


def test_run_once_performs_extra_empty_call_after_exact_full_batch():
    worker, service, _ = make_worker(
        rooms=[{"id": 7}],
        batch_results={
            7: [
                {"expired_users": ["a", "b"], "count": 2},
                {"expired_users": [], "count": 0},
            ]
        },
    )

    result = worker.run_once()

    assert result["users_expired"] == 2
    assert service.calls == [(7, 2), (7, 2)]


def test_run_once_continues_with_other_rooms_after_one_room_fails():
    worker, service, _ = make_worker(
        rooms=[{"id": 1}, {"id": 2}],
        errors={1: RuntimeError("temporary Redis failure")},
        batch_results={2: [{"expired_users": ["user-2"], "count": 1}]},
    )

    result = worker.run_once()

    assert result["rooms_scanned"] == 2
    assert result["users_expired"] == 1
    assert result["errors"] == [
        {"room_id": 1, "error": "temporary Redis failure"}
    ]
    assert service.calls == [(1, 2), (2, 2)]


def test_run_once_reports_invalid_room_records_and_continues():
    worker, service, _ = make_worker(
        rooms=[None, {"id": "not-an-int"}, {"id": "3"}],
        batch_results={3: [{"expired_users": [], "count": 0}]},
    )

    result = worker.run_once()

    assert result["rooms_scanned"] == 1
    assert result["users_expired"] == 0
    assert len(result["errors"]) == 2
    assert service.calls == [(3, 2)]


def test_run_once_rejects_inconsistent_service_result():
    worker, _, _ = make_worker(
        rooms=[{"id": 1}],
        batch_results={
            1: [{"expired_users": ["a"], "count": 2}]
        },
    )

    result = worker.run_once()

    assert result["users_expired"] == 0
    assert result["errors"][0]["room_id"] == 1
    assert "inconsistent" in result["errors"][0]["error"]


def test_run_once_propagates_room_list_failure_for_worker_loop_to_retry():
    room_repository = FakeRoomRepository(error=RuntimeError("Redis unavailable"))
    service = FakePresenceService(room_repository=room_repository)
    worker = PresenceCleanupWorker(service)

    with pytest.raises(RuntimeError, match="Redis unavailable"):
        worker.run_once()


def test_constructor_requires_presence_service():
    with pytest.raises(ValueError, match="presence_service is required"):
        PresenceCleanupWorker(None, room_repository=FakeRoomRepository())


def test_constructor_can_use_room_repository_exposed_by_service():
    room_repository = FakeRoomRepository(rooms=[])
    service = FakePresenceService(room_repository=room_repository)

    worker = PresenceCleanupWorker(service)

    assert worker.run_once()["rooms_scanned"] == 0


@pytest.mark.parametrize("interval", [0, -1, True, "10", None])
def test_constructor_rejects_invalid_interval(interval):
    worker, service, room_repository = make_worker()

    with pytest.raises((TypeError, ValueError)):
        PresenceCleanupWorker(
            service,
            room_repository=room_repository,
            interval_seconds=interval,
        )


def test_constructor_rejects_invalid_batch_size():
    worker, service, room_repository = make_worker()

    for batch_size, error in [
        (True, TypeError),
        (1.5, TypeError),
        (0, ValueError),
        (-1, ValueError),
        (1001, ValueError),
    ]:
        with pytest.raises(error):
            PresenceCleanupWorker(
                service,
                room_repository=room_repository,
                batch_size=batch_size,
            )


def test_start_runs_cleanup_immediately_and_stop_terminates_thread():
    first_cycle_finished = threading.Event()

    class SignalingPresenceService(FakePresenceService):
        def expire_inactive_users(self, room_id, batch_size):
            result = super().expire_inactive_users(room_id, batch_size)
            first_cycle_finished.set()
            return result

    room_repository = FakeRoomRepository(rooms=[{"id": 1}])
    service = SignalingPresenceService(room_repository=room_repository)
    worker = PresenceCleanupWorker(
        service,
        interval_seconds=30,
        batch_size=2,
    )

    assert worker.start() is True
    assert first_cycle_finished.wait(timeout=1)
    assert worker.is_running is True

    worker.stop()

    assert worker.is_running is False


def test_start_is_idempotent_while_worker_is_running():
    entered = threading.Event()
    release = threading.Event()

    class BlockingPresenceService(FakePresenceService):
        def expire_inactive_users(self, room_id, batch_size):
            entered.set()
            release.wait(timeout=2)
            return {"expired_users": [], "count": 0}

    room_repository = FakeRoomRepository(rooms=[{"id": 1}])
    service = BlockingPresenceService(room_repository=room_repository)
    worker = PresenceCleanupWorker(service, interval_seconds=30)

    assert worker.start() is True
    assert entered.wait(timeout=1)
    assert worker.start() is False

    release.set()
    worker.stop()


def test_stop_before_start_prevents_later_start():
    worker, _, _ = make_worker(rooms=[])

    worker.stop()

    with pytest.raises(RuntimeError, match="after it has been stopped"):
        worker.start()


def test_worker_survives_top_level_cycle_failure_and_retries():
    cycle_finished = threading.Event()

    class FlakyRoomRepository(FakeRoomRepository):
        def getRooms(self):
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("temporary Redis failure")
            return [{"id": 1}]

    class SignalingPresenceService(FakePresenceService):
        def expire_inactive_users(self, room_id, batch_size):
            cycle_finished.set()
            return {"expired_users": [], "count": 0}

    room_repository = FlakyRoomRepository()
    service = SignalingPresenceService(room_repository=room_repository)
    worker = PresenceCleanupWorker(
        service,
        interval_seconds=0.02,
        batch_size=2,
    )

    worker.start()
    assert cycle_finished.wait(timeout=1)
    worker.stop()

    assert room_repository.calls >= 2


def test_stop_interrupts_periodic_wait():
    cycle_finished = threading.Event()

    class SignalingPresenceService(FakePresenceService):
        def expire_inactive_users(self, room_id, batch_size):
            cycle_finished.set()
            return {"expired_users": [], "count": 0}

    room_repository = FakeRoomRepository(rooms=[{"id": 1}])
    service = SignalingPresenceService(room_repository=room_repository)
    worker = PresenceCleanupWorker(
        service,
        interval_seconds=60,
    )

    worker.start()
    assert cycle_finished.wait(timeout=1)

    started = time.monotonic()
    worker.stop()
    elapsed = time.monotonic() - started

    assert elapsed < 1
    assert not worker.is_running
