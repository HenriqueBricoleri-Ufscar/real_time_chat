from pathlib import Path

from flask import Blueprint, send_from_directory


FRONTEND_DIR = Path(__file__).resolve().parent.parent / "frontend"

frontend = Blueprint("frontend", __name__)


@frontend.get("/")
def index():
    return send_from_directory(FRONTEND_DIR, "index.html")


@frontend.get("/<path:filename>")
def static_files(filename: str):
    return send_from_directory(FRONTEND_DIR, filename)


def register_frontend(app):
    app.register_blueprint(frontend)
