
from app.infrastructure.redis_client import RedisConnectionHandle

redis_conn = RedisConnectionHandle().connect()

try:
    print("Redis PING:", redis_conn.ping())

    pubsub = redis_conn.pubsub(
        ignore_subscribe_messages=False
    )

    channel_pattern = "chat:rooms:*:events"

    print("Subscribing to:", channel_pattern)

    pubsub.psubscribe(channel_pattern)

    response = pubsub.get_message(timeout=5.0)

    print("Subscription response:", repr(response))

    if response is None:
        raise RuntimeError("Redis did not confirm the subscription.")

    assert response["type"] == "psubscribe"

    print("Pub/Sub subscription successful.")

finally:
    if "pubsub" in locals():
        pubsub.close()

    redis_conn.close()
