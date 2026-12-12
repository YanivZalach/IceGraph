import os
import re
from typing import Any, Optional
from urllib.parse import urlsplit

from flask import Blueprint, jsonify, request

from backends.backend_provider import BACKEND_SETTING_NAMES, backend_settings_error, validate_backend_settings
from desktop.config_file import (
    VARIABLE_NAME_PATTERN,
    WINDOWS_OS_NAME,
    config_file,
    is_config_location_variable,
    is_environment_variable,
    read_saved_variables,
    write_variables,
)
from desktop.desktop_session import desktop_session
from env import Env

desktop_blueprint = Blueprint("desktop", __name__)

PAGE_ID_PATTERN = re.compile(r"^[A-Za-z0-9-]{1,64}$")
LAUNCHER_VARIABLES = {"ICEGRAPH_DESKTOP", "APPLICATION_HOST", "APPLICATION_PORT", "PRODUCTION_MODE", "DESKTOP_SAFE_MODE"}
SAFE_MODE_ERROR = "IceGraph couldn't start with the saved settings, so it started without them. Fix them below. The details are in icegraph.log."
STARTUP_FAILED_ERROR = "IceGraph stopped while starting, so it started again. The details are in icegraph.log."
LOCAL_HOST_NAMES = ["127.0.0.1", "localhost"]
SAFE_METHODS = {"GET", "HEAD", "OPTIONS"}
MINIMUM_BY_SETTING = {
    "MAX_NUMBER_OF_GRAPHS_TO_COMPUTE": 1,
    "AI_MAX_CONCURRENT_REQUESTS": 1,
    "WSGI_THREADS": 1,
    "MAX_GRACEFUL_SHUTDOWN_TIME_SECONDS": 1,
    "DESKTOP_IDLE_SHUTDOWN_SECONDS": 1,
    "DESKTOP_STARTUP_GRACE_SECONDS": 30,
    "DESKTOP_PAGE_TIMEOUT_SECONDS": 60,
}
MAXIMUM_BY_SETTING = {
    "MAX_NUMBER_OF_GRAPHS_TO_COMPUTE": 256,
    "AI_MAX_CONCURRENT_REQUESTS": 256,
    "WSGI_THREADS": 256,
    "MAX_GRACEFUL_SHUTDOWN_TIME_SECONDS": 3600,
}


class SettingsError(Exception):
    pass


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
    saved = read_saved_variables()
    try:
        validate_backend_settings()
        backend_error = None

    except RuntimeError as validation_error:
        backend_error = str(validation_error)

    safe_mode_error = None
    if Env.DESKTOP_SAFE_MODE:
        safe_mode_error = SAFE_MODE_ERROR if saved.variables else STARTUP_FAILED_ERROR

    shown_backend_error = backend_error if saved.variables else None

    return jsonify(
        {
            "configured": saved.error is None and safe_mode_error is None and backend_error is None,
            "error": saved.error or safe_mode_error or shown_backend_error,
            "variables": [{"key": key, "value": value} for key, value in saved.variables.items()],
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
    if not VARIABLE_NAME_PATTERN.fullmatch(key):
        raise SettingsError(f"'{key}' is not a valid variable name. Use letters, digits and underscores, not starting with a digit.")

    if key in LAUNCHER_VARIABLES:
        raise SettingsError(f"{key} is set by the desktop app itself and can't be configured.")

    if is_config_location_variable(key):
        raise SettingsError(f"{key} decides where this settings file is stored, so it can't be set here.")

    if key in variables:
        raise SettingsError(f"{key} is set more than once.")

    if "\n" in value or "\r" in value or "\0" in value:
        raise SettingsError(f"The value of {key} must be a single line of text.")

    if not is_environment_variable(key, value):
        raise SettingsError(f"The value of {key} is too long or has characters that can't be stored in an environment variable.")

    if Env.__annotations__.get(key) is int and not _is_integer(value):
        raise SettingsError(f"{key} must be a whole number, got '{value}'.")

    _check_number_range(key, value)


def startup_settings_error() -> Optional[str]:
    for name in sorted(MINIMUM_BY_SETTING.keys() | MAXIMUM_BY_SETTING.keys()):
        try:
            _check_number_range(name, str(getattr(Env, name)))

        except SettingsError as error:
            return str(error)

    return None


def _check_number_range(key: str, value: str) -> None:
    if key in MINIMUM_BY_SETTING and int(value) < MINIMUM_BY_SETTING[key]:
        raise SettingsError(f"{key} must be at least {MINIMUM_BY_SETTING[key]}, got '{value}'.")

    if key in MAXIMUM_BY_SETTING and int(value) > MAXIMUM_BY_SETTING[key]:
        raise SettingsError(f"{key} must be at most {MAXIMUM_BY_SETTING[key]}, got '{value}'.")


def _is_integer(value: str) -> bool:
    try:
        int(value)

    except ValueError:
        return False

    return True
