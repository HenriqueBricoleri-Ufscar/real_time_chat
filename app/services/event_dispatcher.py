
import logging
import queue
import threading

from copy import deepcopy
from typing import Any


logger = logging.getLogger(__name__)


class _QueueOverflow:
    """
    Sentinel indicating that a client's event queue overflowed.
    The SSE connection should close and recover through Redis replay.
    """
    pass


EVENT_QUEUE_OVERFLOW = _QueueOverflow()


class EventSubscription:

    def __init__(self, room_id: str, max_queue_size: int) -> None:

        self.room_id = room_id

        self._events: queue.Queue = queue.Queue(maxsize=max_queue_size)

        self._lock = threading.Lock()
        self._closed = False
        self._overflowed = False

    def offer(self, event: dict[str, Any]) -> bool:
        """
        Attempts to insert an event into this client's queue.

        Returns False if the subscription is closed or its queue
        overflows.
        """

        with self._lock:
            if self._closed:
                return False
            try:
                self._events.put_nowait(deepcopy(event))
                return True
            except queue.Full:
                logger.warning("Event queue overflow for room %s.", self.room_id)
                self._closed = True
                self._overflowed = True
                
                # Remove pending events because they will be recovered
                # through the persistent Redis event history.
                while True:
                    try:
                        self._events.get_nowait()

                    except queue.Empty:
                        break

                # Notify the SSE consumer that it must reconnect.
                self._events.put_nowait(EVENT_QUEUE_OVERFLOW)

                return False

    def get(self, timeout: float | None = None) -> Any:
        """
        Retrieves the next event from the client's queue.
        May raise queue.Empty when the timeout expires.
        """

        return self._events.get(timeout=timeout)

    def close(self) -> None:
        """
        Marks this subscription as closed.
        """

        with self._lock:
            self._closed = True

    @property
    def overflowed(self) -> bool:
        return self._overflowed

    @property
    def is_closed(self) -> bool:
        return self._closed


class EventDispatcher:

    CHANNEL_PREFIX = "chat:rooms:"
    CHANNEL_SUFFIX = ":events"

    DEFAULT_QUEUE_SIZE = 1000

    def __init__(self, max_queue_size: int = DEFAULT_QUEUE_SIZE) -> None:
        if max_queue_size <= 0:
            raise ValueError("max_queue_size must be greater than zero.")

        self._max_queue_size = max_queue_size
        self._subscriptions: dict[str, set[EventSubscription]] = {}
        self._lock = threading.Lock()

    @staticmethod
    def _normalize_room_id(room_id: str | int) -> str:
        if room_id is None or not str(room_id).strip():
            raise ValueError("Invalid room ID.")

        return str(room_id)

    def _extract_room_id(self, channel: str) -> str | None:
        """
        Extracts the room ID from a Redis channel.
        Example:
            chat:rooms:1:events -> 1
        """

        if isinstance(channel, bytes):
            channel = channel.decode("utf-8")

        if not isinstance(channel, str):
            return None

        if not channel.startswith(self.CHANNEL_PREFIX):
            return None

        if not channel.endswith(self.CHANNEL_SUFFIX):
            return None

        room_id = channel[len(self.CHANNEL_PREFIX): -len(self.CHANNEL_SUFFIX)]

        if not room_id:
            return None

        return room_id

    def subscribe(self, room_id: str | int) -> EventSubscription:
        """
        Registers a new local SSE client.

        Returns an individual event queue for that client.
        """

        room_id = self._normalize_room_id(room_id)

        subscription = EventSubscription(room_id=room_id, max_queue_size=self._max_queue_size)

        with self._lock:
            self._subscriptions.setdefault(room_id, set()).add(subscription)

        logger.info("New SSE subscription registered for room %s.", room_id)

        return subscription

    def unsubscribe(self, room_id: str | int, subscription: EventSubscription) -> None:
        """
        Removes a local SSE client and closes its subscription.
        """

        room_id = self._normalize_room_id(room_id)

        with self._lock:
            room_subscriptions = self._subscriptions.get(room_id)

            if room_subscriptions is not None:
                room_subscriptions.discard(subscription)

                if not room_subscriptions:
                    self._subscriptions.pop(room_id, None)

        subscription.close()

        logger.info("SSE subscription removed from room %s.", room_id)

    def dispatch(self, channel: str, event: dict[str, Any]) -> int:
        """
        Distributes a Redis event to all local SSE clients
        connected to the corresponding room.

        Returns the number of clients that received the event.
        """

        room_id = self._extract_room_id(channel)

        if room_id is None:
            logger.warning("Ignoring event from invalid Redis channel: %s", channel)

            return 0

        if not isinstance(event, dict):
            logger.warning("Ignoring invalid event received from channel %s.", channel)

            return 0

        event_room_id = event.get("room_id")

        if (event_room_id is not None and str(event_room_id) != room_id):
            logger.warning("Event room ID does not match Redis channel %s.", channel)

            return 0

        # Copy the subscription set to avoid holding the dispatcher
        # lock while inserting events into individual queues.
        with self._lock:
            subscriptions = list(self._subscriptions.get(room_id, set()))

        delivered = 0

        for subscription in subscriptions:
            if subscription.offer(event):

                delivered += 1

            else:

                # Closed or overflowed subscriptions must no longer
                # receive new events.
                self.unsubscribe(room_id, subscription)

        return delivered

    def subscriber_count(self, room_id: str | int | None = None) -> int:
        """
        Returns the number of currently registered local clients.

        Useful for testing and debugging.
        """

        with self._lock:

            if room_id is not None:
                room_id = self._normalize_room_id(room_id)
                
                return len(self._subscriptions.get(room_id, set()))

            return sum(len(subscriptions) for subscriptions in self._subscriptions.values())

    def close_all(self) -> None:
        """
        Closes and removes all local subscriptions.

        Useful during application shutdown.
        """

        with self._lock:
            subscriptions = [
                subscription
                for room_subscriptions in self._subscriptions.values()
                for subscription in room_subscriptions
            ]

            self._subscriptions.clear()

        for subscription in subscriptions:
            subscription.close()

        logger.info("All local SSE subscriptions were closed.")
