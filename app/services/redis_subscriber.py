import threading
import logging
import json

from collections.abc import Callable
from redis import Redis
from redis.exceptions import RedisError
from typing import Any

"""
    This class is resposible for maintaining an independet PUB/SUB
    inscription for each Flask process 
    
"""
logger = logging.getLogger(__name__)
EventHandler = Callable[[str, dict[str, any]], None]

class RedisSubscriber:
    
    CHANNEL_PATTERN = "chat:rooms:*:events"
    
    def __init__(self, redis_conn: Redis, event_handler: EventHandler, reconnect_delay: float = 2.0) -> None:
        
        self._conn = redis_conn
        self._event_handler = event_handler
        self._reconnect_delay = reconnect_delay
        
        self._stop_event = threading.Event()
        self._ready_event = threading.Event()
        
        self._thread = threading.Thread()
        self._lock = threading.Lock()
        
    def start(self) -> None:
        """
        Starts the Redis Pub/Sub subscriber in a background thread
        """
        
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                logger.warning("Redis subscriber is already running")
                return
            
            self._stop_event.clear()
            self._ready_event.clear()
            
            self._thread = threading.Thread(
                target=self._run,
                name="redis-pub-sub",
                daemon=True
            )
        
            self._thread.start()
            logger.info("Redis subscriber thread started")
            
    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            
            if self._thread.is_alive():
                logger.warning("Redis subscriber did not stop within the timeout")
    
    def wait_until_ready(self, timeout: float = 5.0) -> bool:
        return self._ready_event.wait(timeout=timeout)
    
    @property
    def is_ready(self) -> bool:
        return self._ready_event.is_set()
    
    def _run(self) -> None:
        while not self._stop_event.is_set():
            pubsub = None
            
            try:
                pubsub = self._conn.pubsub(ignore_subscribe_messages=False)
                pubsub.psubscribe(self.CHANNEL_PATTERN)
                
                logger.info("Subscribing to Redis pattern: %s", self.CHANNEL_PATTERN)
                
                while not self._stop_event.is_set():
                    message = pubsub.get_message(timeout=1.0)
                    if message is None:
                        continue
                    
                    message_type = message.get("type")
                    
                    if message_type == "psubscribe":
                        self._ready_event.set()
                        
                        logger.info("successfully subscribed to Redis event")
                        
                    elif message_type == "pmessage":
                        self._handle_message(message)
            
            except RedisError:
                logger.exception("Redis connection error. Subscriber will reconnect")
                
            except Exception:
                logger.exception("Unexpected error in Redis subscriber")
                
            finally:
                self._ready_event.clear()
                
                if pubsub is not None:
                    try:
                        pubsub.punsubscribe(self.CHANNEL_PATTERN)
                    except RedisError:
                        pass
                    
                    try:
                        pubsub.close()
                    except RedisError:
                        pass
                
            if not self._stop_event.is_set():
                logger.info("Retrying Redis subscriber in %.1f seconds", self._reconnect_delay)
                    
                self._stop_event.wait(self._reconnect_delay)
                
        logger.info("Redis subscriber stopped.")
    
    def _handle_message(self, message: dict[str, Any]) -> None:
        channel = message.get("channel")
        payload = message.get("data")

        try:
            event = json.loads(payload)
            
            logger.info(
                "Received Redis event: channel=%s, event_seq=%s, type=%s",
                channel,
                event.get("event_seq"),
                event.get("type")
            )

            if not isinstance(event, dict):
                logger.warning("Ignoring invalid event from channel %s.",channel)
                return

            self._event_handler(channel, event)

        except (json.JSONDecodeError, TypeError):
            logger.exception("Could not decode event received from Redis.")

        except Exception:
            logger.exception("Local event handler failed while processing Redis event.")
                
         
                
                
        