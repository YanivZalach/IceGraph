import json
import os
import re
import tempfile
from pathlib import Path
from typing import Optional

from pydantic import Field

from base_classes.model import IceGraphModel

WINDOWS_DIRECTORY_NAME = "IceGraph"
POSIX_DIRECTORY_NAME = "icegraph"
CONFIG_FILE_NAME = "icegraph.json"
LOG_FILE_NAME = "icegraph.log"
INSTANCE_FILE_NAME = "instance.json"
LOCK_FILE_NAME = "launcher.lock"
WINDOWS_OS_NAME = "nt"
VARIABLE_NAME_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
MAX_ENVIRONMENT_ENTRY_LENGTH = 32767
CONFIG_LOCATION_VARIABLES = {"XDG_CONFIG_HOME", "APPDATA", "HOME", "USERPROFILE"}


def config_directory() -> Path:
    if os.name == WINDOWS_OS_NAME:
        app_data = os.environ.get("APPDATA") or str(Path.home() / "AppData" / "Roaming")

        return Path(app_data) / WINDOWS_DIRECTORY_NAME

    config_home = os.environ.get("XDG_CONFIG_HOME") or str(Path.home() / ".config")

    return Path(config_home) / POSIX_DIRECTORY_NAME


def config_file() -> Path:
    return config_directory() / CONFIG_FILE_NAME


class SavedVariables(IceGraphModel):
    variables: dict[str, str] = Field(repr=False)
    error: Optional[str]


def read_saved_variables() -> SavedVariables:
    path = config_file()
    try:
        document = json.loads(path.read_text(encoding="utf-8-sig"))

    except FileNotFoundError:
        return SavedVariables(variables={}, error=None)

    except (OSError, ValueError, RecursionError) as error:
        return SavedVariables(variables={}, error=f"The settings file {path} could not be read: {error}")

    if not isinstance(document, dict) or not all(isinstance(value, str) for value in document.values()):
        return SavedVariables(variables={}, error=f"The settings file {path} must be a JSON object of names to text values.")

    for name, value in document.items():
        if not is_environment_variable(name, value):
            return SavedVariables(variables={}, error=f"The settings file {path} has an invalid variable: '{name}'.")

        if is_config_location_variable(name):
            return SavedVariables(variables={}, error=f"The settings file {path} sets {name}, which decides where the file is stored.")

    return SavedVariables(variables=document, error=None)


def is_config_location_variable(name: str) -> bool:
    return (name.upper() if os.name == WINDOWS_OS_NAME else name) in CONFIG_LOCATION_VARIABLES


def is_environment_variable(name: str, value: str) -> bool:
    if not VARIABLE_NAME_PATTERN.fullmatch(name) or "\0" in value:
        return False

    try:
        os.fsencode(value)
        entry_length = len(f"{name}={value}".encode("utf-16-le")) // 2

    except UnicodeError:
        return False

    return entry_length <= MAX_ENVIRONMENT_ENTRY_LENGTH


def write_variables(variables: dict[str, str]) -> None:
    path = config_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(prefix=path.name, suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as temporary_file:
            temporary_file.write(json.dumps(variables, indent=2) + "\n")

        os.replace(temporary_name, path)

    except BaseException:
        Path(temporary_name).unlink(missing_ok=True)
        raise
