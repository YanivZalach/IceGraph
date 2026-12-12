from flask import Blueprint, jsonify, request

desktop_unavailable_blueprint = Blueprint("desktop_unavailable", __name__)

DESKTOP_API_PREFIX = "/api/v1/desktop"


@desktop_unavailable_blueprint.before_app_request
def reject_desktop_requests():
    if request.path != DESKTOP_API_PREFIX and not request.path.startswith(f"{DESKTOP_API_PREFIX}/"):
        return None

    return jsonify({"error": "Backend settings exist only in the IceGraph desktop app."}), 404
