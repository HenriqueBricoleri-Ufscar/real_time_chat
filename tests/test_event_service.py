
import json

import pytest

from queue import Empty

from app.services.event_service import EventService
from app.services.event_dispatcher import EventDispatcher


class FakeEventRepository:

    def __init__(self, events=None, latest_seq=None, truncated=False):

        self.events = events or []
        self.latest_seq = (
            latest_seq
            if latest_seq is not None
            else (self.events[-1]["event_seq"] if self.events else 0)
        )

        self.truncated = truncated
        self.calls = []

    def get_events_after(self, room_id, after_seq=0):

        self.calls.append((room_id, after_seq))

        events = [
            event
            for event in self.events
            if event["event_seq"] > after_seq
        ]

        oldest_seq = (
            self.events[0]["event_seq"]
            if self.events
            else None
        )

        return {
            "events": events,
            "oldest_seq": oldest_seq,
            "latest_seq": self.latest_seq,
            "history_truncated": self.truncated,
            "cursor_ahead": after_seq > self.latest_seq,
        }


class FakeRoomRepository:

    def getRoom(self, room_id):
        return {"id": str(room_id), "name": "Test room"}


def make_event(sequence, event_type="message"):

    return {
        "event_seq": sequence,
        "room_id": "1",
        "type": event_type,
        "message_seq": sequence,
        "data": {
            "content": f"Message {sequence}"
        },
    }


def make_service(events=None, latest_seq=None, truncated=False):

    dispatcher = EventDispatcher()

    event_repository = FakeEventRepository(
        events=events,
        latest_seq=latest_seq,
        truncated=truncated,
    )

    room_repository = FakeRoomRepository()

    service = EventService(
        redis_conn=None,
        dispatcher=dispatcher,
        event_repository=event_repository,
        room_repository=room_repository,
    )

    return service, dispatcher, event_repository


def test_replays_events_in_order():

    events = [
        make_event(1),
        make_event(2),
        make_event(3),
    ]

    service, dispatcher, _ = make_service(events)

    stream = service.open_stream(1, after_seq=0)

    assert dispatcher.subscriber_count(1) == 1

    first = next(stream)
    second = next(stream)
    third = next(stream)

    assert "id: 1\n" in first
    assert "id: 2\n" in second
    assert "id: 3\n" in third

    stream.close()

    assert dispatcher.subscriber_count(1) == 0


def test_replay_respects_cursor():

    events = [
        make_event(1),
        make_event(2),
        make_event(3),
    ]

    service, _, _ = make_service(events)

    stream = service.open_stream(1, after_seq=2)

    event = next(stream)

    assert "id: 3\n" in event

    stream.close()


def test_live_event_is_delivered_after_replay():

    events = [make_event(1)]

    service, dispatcher, _ = make_service(events)

    stream = service.open_stream(1, after_seq=0)

    replayed = next(stream)

    assert "id: 1\n" in replayed

    # Simulate an event arriving through Redis Pub/Sub.
    dispatcher.dispatch(
        "chat:rooms:1:events",
        make_event(2),
    )

    live_event = next(stream)

    assert "id: 2\n" in live_event

    stream.close()


def test_duplicate_event_is_ignored():

    events = [make_event(1)]

    service, dispatcher, _ = make_service(events)

    stream = service.open_stream(1, after_seq=0)

    first = next(stream)

    assert "id: 1\n" in first

    # The same event appears in the local queue.
    dispatcher.dispatch(
        "chat:rooms:1:events",
        make_event(1),
    )

    # A newer event must be delivered, not the duplicate.
    dispatcher.dispatch(
        "chat:rooms:1:events",
        make_event(2),
    )

    second = next(stream)

    assert "id: 2\n" in second

    stream.close()



def test_sequence_gap_is_recovered_from_history():

    class GapEventRepository:

        def __init__(self):
            self.calls = 0

        def get_events_after(self, room_id, after_seq=0):

            self.calls += 1

            if self.calls == 1:
                # Initial snapshot contains only event 1.
                return {
                    "events": [make_event(1)],
                    "oldest_seq": 1,
                    "latest_seq": 1,
                    "history_truncated": False,
                    "cursor_ahead": False,
                }

            # A later query recovers events 2 and 3.
            return {
                "events": [
                    make_event(2),
                    make_event(3),
                ],
                "oldest_seq": 1,
                "latest_seq": 3,
                "history_truncated": False,
                "cursor_ahead": False,
            }

    dispatcher = EventDispatcher()
    repository = GapEventRepository()

    service = EventService(
        redis_conn=None,
        dispatcher=dispatcher,
        event_repository=repository,
        room_repository=FakeRoomRepository(),
    )

    stream = service.open_stream(1, after_seq=0)

    # Initial replay.
    assert "id: 1\n" in next(stream)

    # Simulate Pub/Sub delivering event 3 without event 2.
    dispatcher.dispatch(
        "chat:rooms:1:events",
        make_event(3),
    )

    # The service must recover event 2 from persistent history.
    recovered = next(stream)

    assert "id: 2\n" in recovered

    # Event 3 is recovered from history as well.
    recovered = next(stream)

    assert "id: 3\n" in recovered

    assert repository.calls == 2

    stream.close()



def test_history_truncation_is_reported():

    service, _, _ = make_service(
        events=[
            make_event(3),
            make_event(4),
        ],
        latest_seq=4,
        truncated=True,
    )

    stream = service.open_stream(1, after_seq=0)

    control_event = next(stream)

    assert "event: history_truncated\n" in control_event

    first_available = next(stream)

    assert "id: 3\n" in first_available

    stream.close()


def test_invalid_cursor_is_rejected():

    service, dispatcher, _ = make_service()

    with pytest.raises(ValueError):
        service.open_stream(1, after_seq=-1)

    with pytest.raises(ValueError):
        service.open_stream(1, after_seq=True)

    assert dispatcher.subscriber_count() == 0


def test_unknown_room_is_rejected():

    class MissingRoomRepository:

        def getRoom(self, room_id):
            return None

    service = EventService(
        redis_conn=None,
        dispatcher=EventDispatcher(),
        event_repository=FakeEventRepository(),
        room_repository=MissingRoomRepository(),
    )

    with pytest.raises(LookupError):
        service.open_stream(999, 0)


def test_cursor_ahead_is_rejected():

    service, dispatcher, _ = make_service(
        events=[make_event(1)],
        latest_seq=1,
    )

    with pytest.raises(ValueError):
        service.open_stream(1, after_seq=10)

    # Subscription must be cleaned up after the error.
    assert dispatcher.subscriber_count(1) == 0


def test_sse_format_contains_required_fields():

    event = make_event(1)

    encoded = EventService._encode_event(event)

    assert "id: 1\n" in encoded
    assert "event: message\n" in encoded
    assert "data: " in encoded
    assert encoded.endswith("\n\n")

    payload = encoded.split("data: ", 1)[1].strip()

    assert json.loads(payload) == event
