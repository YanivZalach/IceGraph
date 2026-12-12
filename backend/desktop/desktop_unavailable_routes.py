from flask import Blueprint, jsonify

desktop_unavailable_blueprint = Blueprint("desktop_unavailable", __name__)

ALL_METHODS = ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"]


@desktop_unavailable_blueprint.route("/api/v1/desktop/", defaults={"path": ""}, methods=ALL_METHODS, strict_slashes=False)
@desktop_unavailable_blueprint.route("/api/v1/desktop/<path:path>", methods=ALL_METHODS)
def desktop_unavailable(path: str):
    return jsonify({"error": "Backend settings exist only in the IceGraph desktop app."}), 404
