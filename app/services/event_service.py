import logging
import json

from redis import Redis
from typing import Any, Iterator
from queue import Empty

from app.services.event_dispatcher import (EventDispatcher, EVENT_QUEUE_OVERFLOW)
from app.repositories.event_repository import EventRepository
from app.repositories.room_repository import RoomRepository

logger = logging.getLogger(__name__)


class EventService:
    KEEP_ALIVE_INTERVAL = 15
    
    def __init__(self, redis_conn: Redis, dispatcher: EventDispatcher, 
                 event_repository: EventRepository | None = None, room_repository: RoomRepository | None = None) -> None:
        
        self._dispatcher = dispatcher
        
        self._event_repository = event_repository if event_repository is not None else EventRepository(redis_conn)
        self._room_repository = room_repository if room_repository is not None else RoomRepository(redis_conn)
        
    @staticmethod
    def _validate_cursor(after_seq: int) -> None:
        if isinstance(after_seq, bool) or not isinstance(after_seq, int):
            raise ValueError("Event Cursor must be an integer.")
        
        if after_seq < 0:
            raise ValueError("Event cursor must be non-negative.")
        
    @staticmethod
    def _event_sequence(event: dict[str, Any]) -> int:
        if not isinstance(event, dict):
            raise RuntimeError("Invalid event received.")
        
        sequence = event.get("event_seq")
        
        if isinstance(sequence, bool) or not isinstance(sequence, int):
            raise RuntimeError("Event contains an invalid event_seq")
        
        return sequence
    
    @staticmethod
    def _encode_event(event: dict[str, Any]) -> str:
        sequence = EventService._event_sequence(event)
        event_type = event.get("type")
        
        if not isinstance(event_type, str) or not event_type:
            raise RuntimeError("Event contains an invalid type.")
        
        data = json.dumps(
            event,
            ensure_ascii=True,
            separators=(",", ":")
        )
        
        return (
            f"id: {sequence}\n"
            f"event: {event_type}\n"
            f"data: {data}\n\n" 
        )
        
    @staticmethod
    def _encode_control_event(event_type: str, data: dict[str, any]) -> str:
        payload = json.dumps(
            data,
            ensure_ascii=False,
            separators=(",", ":")
        )
        
        return f"event: {event_type}\ndata: {payload}\n\n"
    
    def open_stream(self, room_id: int, after_seq: int=0) -> Iterator[str]:
        """
        Opens an SSE stream.

        The local subscription is registered BEFORE reading Redis
        history. This prevents events from being lost between replay
        and live delivery.

        Returns a generator that must be consumed by the HTTP response.
        """
        
        self._validate_cursor(after_seq)
        
        if isinstance(room_id, bool) or not isinstance(room_id, int) or room_id <= 0:
            raise ValueError("Invalid room ID.")
        
        room = self._room_repository.getRoom(room_id)
        
        if not room:
            raise LookupError("Room not found.")
        
        # subscribe before reading the event history.
        subscription = self._dispatcher.subscribe(room_id)
        
        try:
            snapshot = self._event_repository.get_events_after(room_id, after_seq)
            
            if snapshot["cursor_ahead"]:
                raise ValueError("Event cursor is ahead of the current room sequence.")
        
        except Exception:
            self._dispatcher.unsubscribe(room_id, subscription)
            raise
        
        return self._generate_stream(room_id, after_seq, snapshot, subscription)
        
    def _generate_stream(self, room_id: int, after_seq: int, snapshot: dict[str, Any], subscription) -> Iterator[str]:
        last_event_seq = after_seq
        
        try:
            # --------------------------------------------------
            # 1. Notify the client if part of the history is gone.
            # --------------------------------------------------

            if snapshot["history_truncated"]:
                yield self._encode_control_event(
                    "history_truncated",
                    {
                        "room_id": room_id,
                        "requested_after_seq": after_seq,
                        "oldest_available_seq": snapshot["oldest_seq"],
                        "latest_seq": snapshot["latest_seq"],
                    },
                )

            # --------------------------------------------------
            # 2. Replay events from persistent Redis history.
            # --------------------------------------------------

            for event in snapshot["events"]:
                sequence = self._event_sequence(event)

                if sequence <= last_event_seq:
                    continue

                yield self._encode_event(event)

                last_event_seq = sequence

            # --------------------------------------------------
            # 3. Consume events received through local Pub/Sub.
            # --------------------------------------------------

            while True:
                try:

                    event = subscription.get(
                        timeout=self.KEEP_ALIVE_INTERVAL
                    )

                except Empty:
                    # SSE comment: keeps the connection alive.
                    yield ": keep-alive\n\n"
                    continue

                # --------------------------------------------------
                # 4. Handle queue overflow.
                # --------------------------------------------------

                if event is EVENT_QUEUE_OVERFLOW:

                    logger.warning(
                        "SSE queue overflow for room %s. "
                        "Closing stream to allow replay.",
                        room_id,
                    )

                    yield self._encode_control_event(
                        "resync",
                        {
                            "room_id": room_id,
                            "reason": "queue_overflow",
                            "last_event_seq": last_event_seq,
                        },
                    )

                    return

                sequence = self._event_sequence(event)

                # --------------------------------------------------
                # 5. Ignore events already delivered by replay.
                # --------------------------------------------------

                if sequence <= last_event_seq:
                    continue

                # --------------------------------------------------
                # 6. Recover missing events if a sequence gap exists.
                # --------------------------------------------------

                if sequence > last_event_seq + 1:

                    logger.warning(
                        "Event sequence gap in room %s: "
                        "expected %s, received %s.",
                        room_id,
                        last_event_seq + 1,
                        sequence,
                    )

                    recovery = self._event_repository.get_events_after(
                        room_id=room_id,
                        after_seq=last_event_seq,
                    )

                    if recovery["history_truncated"]:

                        yield self._encode_control_event(
                            "history_truncated",
                            {
                                "room_id": room_id,
                                "requested_after_seq": last_event_seq,
                                "oldest_available_seq": recovery["oldest_seq"],
                                "latest_seq": recovery["latest_seq"],
                            },
                        )

                    for recovered_event in recovery["events"]:

                        recovered_seq = self._event_sequence(
                            recovered_event
                        )

                        if recovered_seq <= last_event_seq:
                            continue

                        yield self._encode_event(recovered_event)

                        last_event_seq = recovered_seq

                # --------------------------------------------------
                # 7. Deliver the event if it was not recovered already.
                # --------------------------------------------------

                if sequence > last_event_seq:

                    yield self._encode_event(event)

                    last_event_seq = sequence
            
        finally:
            self._dispatcher.unsubscribe(room_id, subscription)
            
            logger.info("SSE stream closed for room %s. Last event %s", room_id, last_event_seq)