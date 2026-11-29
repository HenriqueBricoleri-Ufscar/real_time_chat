import json

from typing import Any
from redis import Redis

class EventRepository:
    def __init__(self, redis_conn: Redis) -> None:
        self._conn = redis_conn
        
    @staticmethod
    def _history_key(room_id: int) -> str:
        return f"chat:rooms:{room_id}:event_history"
    
    @staticmethod
    def _seq_key(room_id: int) -> str:
        return f"chat:rooms:{room_id}:event_seq"
    
    @staticmethod
    def _decode_event(raw_event: str | bytes) -> dict[str, Any]:
        try:
            event = json.loads(raw_event)
        
        except (json.JSONDecodeError, UnicodeDecodeError) as err:
            raise RuntimeError("Invalid JSON found in event history.")
        
        if not isinstance(event, dict):
            raise RuntimeError("Event history contains a non-object JSON value.")
        
        event_seq = event.get("event_seq")

        if isinstance(event_seq, bool) or not isinstance(event_seq, int):
            raise RuntimeError("Event history contains a invalid event_seq.")
        
        return event
    
    def get_events_after(self, room_id: int, after_seq: int=0) -> dict[str, Any]:
        """
            Returns events after the supplied cursor.

            Reads the event history and sequence counter in a single
            Redis transaction to obtain a consistent snapshot.
        """
        
        history_key = self._history_key(room_id)
        seq_key = self._seq_key(room_id)
        
        with self._conn.pipeline(transaction=True) as pipe:
            pipe.lrange(history_key, 0, -1)
            pipe.get(seq_key)
            
            raw_history, raw_latest_seq = pipe.execute()
            
        latest_seq = int(raw_latest_seq) if raw_latest_seq else 0
        
        if latest_seq < 0:
            raise RuntimeError("Invalid event sequence counter.")
        
        history = [self._decode_event(raw_event) for raw_event in raw_history]
        
        sequences = [event["event_seq"] for event in history]
        
        if sequences != sorted(set(sequences)):
            raise RuntimeError("Event history is not in strictly increasing order.")
        
        if sequences and sequences[-1] > latest_seq:
            raise RuntimeError("Event sequence is behind the event history.")
        
        oldest_seq = sequences[0] if sequences else None
        
        events = [event for event in history if event["event_seq"] > after_seq]
        
        history_truncated = False
        
        if after_seq < latest_seq:
            if not sequences:
                history_truncated = True
            elif after_seq < oldest_seq - 1:
                history_truncated = True
            else:
                expected_seq = after_seq + 1
                
                for seq in sequences:
                    if seq < expected_seq:
                        continue
                    if seq > latest_seq:
                        break
                    
                    if seq != expected_seq:
                        history_truncated=True
                        break
                    
                    expected_seq += 1
                
                if expected_seq <= latest_seq:
                    history_truncated=True
                    
        return {
            "events": events,
            "oldest_seq": oldest_seq,
            "latest_seq": latest_seq,
            "history_truncated": history_truncated,
            "cursor_ahead": after_seq > latest_seq
        }      
        