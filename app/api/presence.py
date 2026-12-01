from flask import current_app, request
from flask_restful import Resource

from app.services.presence_service import PresenceService


def _get_presence_service():
    """Return the app-scoped PresenceService, creating it when necessary."""
    service = current_app.extensions.get("presence_service")

    if service is not None:
        return service

    redis_conn = current_app.extensions.get("redis")

    if redis_conn is None:
        return None

    service = PresenceService(redis_conn=redis_conn)
    current_app.extensions["presence_service"] = service

    return service


class RoomHeartbeatResource(Resource):
    """Register or refresh one user's heartbeat in a room."""

    def post(self, room_id):
        data = request.get_json(silent=True)

        if not isinstance(data, dict):
            return {"error": "A valid JSON object is required."}, 400

        if "user_id" not in data:
            return {"error": "user_id is required."}, 400

        service = _get_presence_service()

        if service is None:
            return {"error": "Presence service is not initialized."}, 503

        try:
            result = service.heartbeat(
                room_id=room_id,
                user_id=data["user_id"],
            )
            
            return result, 200

        except (TypeError, ValueError) as err:
            return {"error": str(err)}, 400

        except LookupError as err:
            return {"error": str(err)}, 404


class RoomPresenceResource(Resource):
    """Return users considered online in a room."""

    def get(self, room_id):
        service = _get_presence_service()

        if service is None:
            return {"error": "Presence service is not initialized."}, 503

        try:
            result = service.list_presence(room_id=room_id)
            return result, 200

        except (TypeError, ValueError) as err:
            return {"error": str(err)}, 400

        except LookupError as err:
            return {"error": str(err)}, 404
