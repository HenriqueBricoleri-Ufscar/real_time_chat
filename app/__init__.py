from flask import Flask

from .infrastructure.redis_client import RedisConnectionHandle
from .api import register_routes
from .web import register_frontend


def create_app():
    app = Flask(__name__)

    app.config["DEBUG"] = True

    conn = RedisConnectionHandle()
    app.extensions["redis"] = conn.connect()

    register_routes(app)
    register_frontend(app)

    return app
