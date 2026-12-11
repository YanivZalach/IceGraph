import os
import tempfile
from pathlib import Path

from dotenv import dotenv_values

WINDOWS_DIRECTORY_NAME = "IceGraph"
POSIX_DIRECTORY_NAME = "icegraph"
CONFIG_FILE_NAME = "icegraph.env"
LOG_FILE_NAME = "icegraph.log"
INSTANCE_FILE_NAME = "instance.json"
LOCK_FILE_NAME = "launcher.lock"
WINDOWS_OS_NAME = "nt"


def config_directory() -> Path:
    if os.name == WINDOWS_OS_NAME:
        app_data = os.environ.get("APPDATA") or str(Path.home() / "AppData" / "Roaming")

        return Path(app_data) / WINDOWS_DIRECTORY_NAME

    config_home = os.environ.get("XDG_CONFIG_HOME") or str(Path.home() / ".config")

    return Path(config_home) / POSIX_DIRECTORY_NAME


def config_file() -> Path:
    return config_directory() / CONFIG_FILE_NAME


def read_variables() -> dict[str, str]:
    path = config_file()
    if not path.is_file():
        return {}

    return {key: value or "" for key, value in dotenv_values(path, interpolate=False).items()}


def write_variables(variables: dict[str, str]) -> None:
    path = config_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(prefix=path.name, suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as temporary_file:
            temporary_file.write("".join(f'{key}="{_escape(value)}"\n' for key, value in variables.items()))

        os.replace(temporary_name, path)

    except BaseException:
        Path(temporary_name).unlink(missing_ok=True)
        raise


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')
