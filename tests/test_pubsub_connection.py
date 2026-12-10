from time import monotonic

import pytest


pytestmark = pytest.mark.integration


def test_redis_accepts_pattern_subscription(redis_conn):
    pubsub = redis_conn.pubsub(
        ignore_subscribe_messages=False
    )

    channel_pattern = "chat:rooms:*:events"

    try:
        pubsub.psubscribe(channel_pattern)

        deadline = monotonic() + 5
        subscription_response = None

        while monotonic() < deadline:
            response = pubsub.get_message(timeout=0.2)

            if (
                response is not None
                and response.get("type") == "psubscribe"
            ):
                subscription_response = response
                break

        assert subscription_response is not None

        assert subscription_response["type"] == "psubscribe"

        assert subscription_response["pattern"] is None

    finally:
        pubsub.close()