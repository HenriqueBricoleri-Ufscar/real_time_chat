import logging
import sys

from app import create_app
from app.services.event_dispatcher import EventDispatcher
from app.services.presence_cleanup_worker import PresenceCleanupWorker
from app.services.presence_service import PresenceService
from app.services.redis_subscriber import RedisSubscriber

app = create_app()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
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

    redis_conn = app.extensions["redis"]

    dispatcher = EventDispatcher()
    presence_service = PresenceService(redis_conn=redis_conn)
    cleanup_worker = PresenceCleanupWorker(
        presence_service=presence_service,
        interval_seconds=PresenceService.HEARTBEAT_INTERVAL_SECONDS,
        batch_size=PresenceService.DEFAULT_CLEANUP_BATCH_SIZE,
    )

    subscriber = RedisSubscriber(
        redis_conn=redis_conn,
        event_handler=dispatcher.dispatch,
    )

    app.extensions["event_dispatcher"] = dispatcher
    app.extensions["redis_subscriber"] = subscriber
    app.extensions["presence_service"] = presence_service
    app.extensions["presence_cleanup_worker"] = cleanup_worker

    subscriber.start()

    if not subscriber.wait_until_ready(timeout=5):
        subscriber.stop()
        cleanup_worker.stop()
        dispatcher.close_all()
        redis_conn.close()
        raise RuntimeError(
            "Could not establish Redis Pub/Sub subscription."
        )

    cleanup_worker.start()

    print(f"Starting Flask instance on port {port}...")

    try:
        app.run(
            host="127.0.0.1",
            port=port,
            debug=True,
            use_reloader=False,
            threaded=True,
        )

    finally:
        print("Shutting down Flask instance...")

        # Stop the worker before closing the shared Redis connection.
        cleanup_worker.stop()
        subscriber.stop()
        dispatcher.close_all()
        redis_conn.close()
