from flask_restful import Api

from .room import RoomsListResource
from .message import MessageListResource, MessageResource
from .events import RoomEventsResource
from .presence import RoomHeartbeatResource, RoomPresenceResource

def register_routes(app):
    api = Api(app)
    
    api.add_resource(
        RoomsListResource,
        "/rooms"
    )
    
    api.add_resource(
        MessageListResource,
        "/rooms/<int:room_id>/messages"
    )
    
    api.add_resource(
        MessageResource,
        "/rooms/<int:room_id>/messages/<int:message_seq>"
    )
    
    api.add_resource(
        RoomEventsResource,
        "/rooms/<int:room_id>/events",
    )
    
    api.add_resource(
        RoomHeartbeatResource,
        "/rooms/<int:room_id>/heartbeat",
    )

    api.add_resource(
        RoomPresenceResource,
        "/rooms/<int:room_id>/presence",
    )