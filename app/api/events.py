
from flask import (
    Response,
    current_app,
    request,
    stream_with_context,
)

from flask_restful import Resource

from app.services.event_service import EventService


def parse_event_cursor() -> int:
    """
    Resolves the SSE cursor.

    Priority:
        1. Last-Event-ID header
        2. after_seq query parameter
        3. 0
    """

    if "Last-Event-ID" in request.headers:
        raw_cursor = request.headers.get("Last-Event-ID")

    elif "after_seq" in request.args:
        raw_cursor = request.args.get("after_seq")

    else:
        return 0

    if raw_cursor is None or not raw_cursor.strip():
        raise ValueError("Event cursor must not be empty.")

    try:
        cursor = int(raw_cursor)

    except (TypeError, ValueError):
        raise ValueError("Event cursor must be an integer.")

    if cursor < 0:
        raise ValueError("Event cursor must be non-negative.")

    return cursor


class RoomEventsResource(Resource):

    def get(self, room_id):

        try:

            after_seq = parse_event_cursor()

            # The dispatcher and Redis connection are initialized
            # by run.py before the Flask server starts.
            dispatcher = current_app.extensions.get(
                "event_dispatcher"
            )

            if dispatcher is None:
                return {
                    "error": "Event dispatcher is not initialized."
                }, 503

            service = current_app.extensions.get("event_service")

            if service is None:

                service = EventService(
                    redis_conn=current_app.extensions["redis"],
                    dispatcher=dispatcher,
                )

                current_app.extensions["event_service"] = service

            event_stream = service.open_stream(
                room_id=room_id,
                after_seq=after_seq,
            )

            response = Response(
                stream_with_context(event_stream),
                mimetype="text/event-stream",
            )

            response.headers["Cache-Control"] = "no-cache"
            response.headers["X-Accel-Buffering"] = "no"

            # Keep the connection open.
            response.headers["Connection"] = "keep-alive"

            return response

        except ValueError as err:

            return {"error": str(err)}, 400

        except LookupError as err:

            return {"error": str(err)}, 404
