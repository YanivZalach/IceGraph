import os
import re
from typing import Any
from urllib.parse import urlsplit

from flask import Blueprint, jsonify, request

from backends.backend_provider import BACKEND_SETTING_NAMES, backend_settings_error, validate_backend_settings
from desktop.config_file import WINDOWS_OS_NAME, config_file, read_variables, write_variables
from desktop.desktop_session import desktop_session
from env import Env

desktop_blueprint = Blueprint("desktop", __name__)

VARIABLE_NAME_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
PAGE_ID_PATTERN = re.compile(r"^[A-Za-z0-9-]{1,64}$")
LAUNCHER_VARIABLES = {"ICEGRAPH_DESKTOP", "APPLICATION_HOST", "APPLICATION_PORT"}
CONFIG_LOCATION_VARIABLES = {"XDG_CONFIG_HOME", "APPDATA", "HOME", "USERPROFILE"}
LOCAL_HOST_NAMES = ["127.0.0.1", "localhost"]
SAFE_METHODS = {"GET", "HEAD", "OPTIONS"}
POSITIVE_SETTINGS = {
    "MAX_NUMBER_OF_GRAPHS_TO_COMPUTE",
    "AI_MAX_CONCURRENT_REQUESTS",
    "WSGI_THREADS",
    "DESKTOP_IDLE_SHUTDOWN_SECONDS",
    "DESKTOP_STARTUP_GRACE_SECONDS",
    "DESKTOP_PAGE_TIMEOUT_SECONDS",
}
THREAD_COUNT_SETTINGS = {"MAX_NUMBER_OF_GRAPHS_TO_COMPUTE", "AI_MAX_CONCURRENT_REQUESTS", "WSGI_THREADS"}
MAX_THREAD_COUNT = 256


class SettingsError(Exception):
    pass


@desktop_blueprint.before_request
def require_desktop_mode():
    if not Env.ICEGRAPH_DESKTOP:
        return jsonify({"error": "Backend settings exist only in the IceGraph desktop app."}), 404

    return None


def reject_foreign_requests():
    allowed_hosts = {f"{name}:{Env.APPLICATION_PORT}" for name in LOCAL_HOST_NAMES}
    if request.host not in allowed_hosts:
        return jsonify({"error": "The desktop app only answers requests sent to its own local address."}), 403

    origin = request.headers.get("Origin")
    if request.method not in SAFE_METHODS and origin is not None and urlsplit(origin).netloc not in allowed_hosts:
        return jsonify({"error": "The desktop app only accepts changes from its own pages."}), 403

    return None


@desktop_blueprint.route("/api/v1/desktop/settings", methods=["GET"])
def get_settings():
    try:
        validate_backend_settings()
        error = None

    except RuntimeError as validation_error:
        error = str(validation_error)

    return jsonify(
        {
            "configured": error is None,
            "error": error,
            "variables": [{"key": key, "value": value} for key, value in read_variables().items()],
            "config_file": str(config_file()),
            "started_at": desktop_session.started_at,
        }
    )


@desktop_blueprint.route("/api/v1/desktop/settings", methods=["POST"])
def save_settings():
    try:
        variables = _parse_variables(request.get_json(silent=True))

    except SettingsError as error:
        return jsonify({"error": str(error)}), 400

    write_variables(variables)
    desktop_session.schedule_restart()

    return jsonify({"restarting": True})


@desktop_blueprint.route("/api/v1/desktop/pages/<page_id>/heartbeat", methods=["POST"])
def page_heartbeat(page_id: str):
    if not PAGE_ID_PATTERN.match(page_id):
        return jsonify({"error": "Invalid page id."}), 400

    desktop_session.record_heartbeat(page_id)

    return "", 204


@desktop_blueprint.route("/api/v1/desktop/pages/<page_id>/close", methods=["POST"])
def page_close(page_id: str):
    desktop_session.record_close(page_id)

    return "", 204


def _parse_variables(body: Any) -> dict[str, str]:
    entries = body.get("variables") if isinstance(body, dict) else None
    if not isinstance(entries, list):
        raise SettingsError("The request must be a JSON object with a variables list.")

    variables: dict[str, str] = {}
    for entry in entries:
        key = entry.get("key") if isinstance(entry, dict) else None
        value = entry.get("value") if isinstance(entry, dict) else None
        if not isinstance(key, str) or not isinstance(value, str):
            raise SettingsError("Each variable needs a key and a value, both strings.")

        name = _environment_name(key)
        _check_variable(name, value, variables)
        variables[name] = value

    error = backend_settings_error({name: variables.get(name, "") for name in BACKEND_SETTING_NAMES})
    if error is not None:
        raise SettingsError(error)

    return variables


def _environment_name(key: str) -> str:
    name = key.strip()

    return name.upper() if os.name == WINDOWS_OS_NAME else name


def _check_variable(key: str, value: str, variables: dict[str, str]) -> None:
    if not VARIABLE_NAME_PATTERN.match(key):
        raise SettingsError(f"'{key}' is not a valid variable name. Use letters, digits and underscores, not starting with a digit.")

    if key in LAUNCHER_VARIABLES:
        raise SettingsError(f"{key} is set by the desktop app itself and can't be configured.")

    if key in CONFIG_LOCATION_VARIABLES:
        raise SettingsError(f"{key} decides where this settings file is stored, so it can't be set here.")

    if key in variables:
        raise SettingsError(f"{key} is set more than once.")

    if "\n" in value or "\r" in value or "\0" in value:
        raise SettingsError(f"The value of {key} must be a single line of text.")

    if Env.__annotations__.get(key) is int and not _is_integer(value):
        raise SettingsError(f"{key} must be a whole number, got '{value}'.")

    if key in POSITIVE_SETTINGS and int(value) < 1:
        raise SettingsError(f"{key} must be at least 1, got '{value}'.")

    if key in THREAD_COUNT_SETTINGS and int(value) > MAX_THREAD_COUNT:
        raise SettingsError(f"{key} must be at most {MAX_THREAD_COUNT}, got '{value}'.")


def _is_integer(value: str) -> bool:
    try:
        int(value)

    except ValueError:
        return False

    return True
