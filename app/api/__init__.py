
from flask_restful import Api

from .events import RoomEventsResource
from .health import LivenessResource, ReadinessResource
from .message import MessageListResource, MessageResource
from .presence import RoomHeartbeatResource, RoomPresenceResource
from .room import RoomsListResource


def register_routes(app):
    api = Api(app)

    api.add_resource(
        RoomsListResource,
        "/rooms",
        "/api/rooms",
    )

    api.add_resource(
        MessageListResource,
        "/rooms/<int:room_id>/messages",
        "/api/rooms/<int:room_id>/messages",
    )

    api.add_resource(
        MessageResource,
        "/rooms/<int:room_id>/messages/<int:message_seq>",
        "/api/rooms/<int:room_id>/messages/<int:message_seq>",
    )

    api.add_resource(
        RoomEventsResource,
        "/rooms/<int:room_id>/events",
        "/api/rooms/<int:room_id>/events",
    )

    api.add_resource(
        RoomHeartbeatResource,
        "/rooms/<int:room_id>/heartbeat",
        "/api/rooms/<int:room_id>/heartbeat",
    )

    api.add_resource(
        RoomPresenceResource,
        "/rooms/<int:room_id>/presence",
        "/api/rooms/<int:room_id>/presence",
    )

    api.add_resource(LivenessResource, "/health/live")
    api.add_resource(ReadinessResource, "/health/ready")
