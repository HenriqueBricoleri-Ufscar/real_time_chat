import logging
import os
import signal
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


def _handle_sigterm(signum, frame):
    """Raise SystemExit so the finally block can stop background services."""
    raise SystemExit(0)


def _env_flag(name: str, default: str = "0") -> bool:
    value = os.getenv(name, default).strip().lower()
    return value in {"1", "true", "yes", "on"}


if __name__ == "__main__":

    if len(sys.argv) != 2:
        raise SystemExit(
            "Usage: python run.py <port>\n"
            "Example: python run.py 5001"
        )

    try:
        port = int(sys.argv[1])

        if not 1 <= port <= 65535:
            raise ValueError

    except ValueError:
        raise SystemExit("Invalid port number.")

    # Preserve local behavior by default while allowing Docker to bind to
    # all interfaces inside its isolated network namespace.
    app_host = os.getenv("APP_HOST", "127.0.0.1")
    debug_enabled = _env_flag("FLASK_DEBUG", default="1")
    app.config["DEBUG"] = debug_enabled

    # Let SIGTERM unwind through finally, so worker/subscriber connections
    # are stopped before the shared Redis connection is closed.
    signal.signal(signal.SIGTERM, _handle_sigterm)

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

    # Redis may start after the Flask Pods. Do not terminate this process
    # when the initial Pub/Sub connection is unavailable: RedisSubscriber
    # retries in the background, the liveness endpoint remains healthy, and
    # the readiness endpoint keeps this replica out of Service endpoints
    # until both Redis and Pub/Sub are available.
    if not subscriber.wait_until_ready(timeout=5):
        logging.warning(
            "Redis Pub/Sub is not ready yet. Flask will keep running while "
            "the subscriber retries; /health/ready will return HTTP 503."
        )

    cleanup_worker.start()

    print(
        f"Starting Flask instance on {app_host}:{port}...",
        flush=True,
    )

    try:
        app.run(
            host=app_host,
            port=port,
            debug=debug_enabled,
            use_reloader=False,
            threaded=True,
        )

    finally:
        print("Shutting down Flask instance...", flush=True)

        cleanup_worker.stop()
        subscriber.stop()
        dispatcher.close_all()
        redis_conn.close()
