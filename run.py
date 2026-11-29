
import sys

from app import create_app
from app.services.event_dispatcher import EventDispatcher
from app.services.redis_subscriber import RedisSubscriber


app = create_app()

import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)


if __name__ == "__main__":

    if len(sys.argv) != 2:
        raise SystemExit("Usage: python run.py <port>\n Example: python run.py 5001")

    try:
        port = int(sys.argv[1])

        if not 1 <= port <= 65535:
            raise ValueError

    except ValueError:
        raise SystemExit("Invalid port number.")

    # Get the Redis connection created by create_app().
    redis_conn = app.extensions["redis"]

    # Create one local dispatcher per Flask process.
    dispatcher = EventDispatcher()

    # Create one independent Redis subscriber per Flask process.
    subscriber = RedisSubscriber(
        redis_conn=redis_conn,
        event_handler=dispatcher.dispatch
    )

    # Make the components accessible through Flask.
    app.extensions["event_dispatcher"] = dispatcher
    app.extensions["redis_subscriber"] = subscriber

    # Start the Pub/Sub subscriber.
    subscriber.start()

    # Wait until Redis confirms the subscription.
    if not subscriber.wait_until_ready(timeout=5):
        subscriber.stop()
        dispatcher.close_all()
        redis_conn.close()

        raise RuntimeError("Could not establish Redis Pub/Sub subscription.")

    print(f"Starting Flask instance on port {port}...")

    try:
        app.run(
            host="127.0.0.1",
            port=port,
            debug=True,
            use_reloader=False,
            threaded=True
        )

    finally:

        print("Shutting down Flask instance...")

        subscriber.stop()
        dispatcher.close_all()
        redis_conn.close()
