
from uuid import uuid4

from app.infrastructure.redis_client import RedisConnectionHandle
from app.repositories.event_repository import EventRepository


def main():

    redis_conn = RedisConnectionHandle().connect()

    room_id = f"test-{uuid4().hex}"

    seq_key = f"chat:rooms:{room_id}:event_seq"
    history_key = f"chat:rooms:{room_id}:event_history"

    repository = EventRepository(redis_conn)

    try:

        # Create five events.
        for seq in range(1, 6):

            event = {
                "event_seq": seq,
                "room_id": room_id,
                "type": "message",
                "message_seq": seq,
                "data": {
                    "author": "Henrique",
                    "content": f"Message {seq}"
                }
            }

            with redis_conn.pipeline(transaction=True) as pipe:

                pipe.incr(seq_key)
                pipe.rpush(history_key, __import__("json").dumps(event))

                pipe.execute()

        # Test 1: Retrieve all events.
        result = repository.get_events_after(room_id, 0)

        assert len(result["events"]) == 5
        assert result["oldest_seq"] == 1
        assert result["latest_seq"] == 5
        assert result["history_truncated"] is False

        # Test 2: Retrieve events after cursor 3.
        result = repository.get_events_after(room_id, 3)

        assert [
            event["event_seq"]
            for event in result["events"]
        ] == [4, 5]

        assert result["history_truncated"] is False

        # Test 3: Simulate retention limit.
        redis_conn.ltrim(history_key, -3, -1)

        result = repository.get_events_after(room_id, 0)

        assert [
            event["event_seq"]
            for event in result["events"]
        ] == [3, 4, 5]

        assert result["oldest_seq"] == 3
        assert result["latest_seq"] == 5
        assert result["history_truncated"] is True

        # Test 4: Cursor immediately before oldest event.
        result = repository.get_events_after(room_id, 2)

        assert result["history_truncated"] is False

        # Test 5: Cursor ahead of current sequence.
        result = repository.get_events_after(room_id, 6)

        assert result["events"] == []
        assert result["cursor_ahead"] is True

        print("All EventRepository tests passed.")

    finally:
        redis_conn.delete(seq_key, history_key)


if __name__ == "__main__":
    main()
