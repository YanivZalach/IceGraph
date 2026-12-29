import json
import os
import socket
import subprocess
import sys
import time
import urllib.request
import webbrowser
from pathlib import Path
from typing import IO, Optional

from base_classes.model import FrozenIceGraphModel
from desktop.config_file import INSTANCE_FILE_NAME, LOCK_FILE_NAME, LOG_FILE_NAME, WINDOWS_OS_NAME, config_directory

SERVER_ARGUMENT = "--server"
LOCAL_HOST = "127.0.0.1"
PREFERRED_PORT = 47231
ANY_FREE_PORT = 0
RESTART_EXIT_CODE = 75
STARTUP_FAILED_EXIT_CODE = 1
STOP_TIMEOUT_SECONDS = 10
READY_TIMEOUT_SECONDS = 120
READY_POLL_SECONDS = 0.25
PROBE_TIMEOUT_SECONDS = 2
SETTINGS_PATH = "/api/v1/desktop/settings"
ENTRY_SCRIPT = Path(__file__).resolve().parent.parent / "icegraph_desktop.py"


class ServerProcess(FrozenIceGraphModel):
    process: subprocess.Popen
    url: str


def run_launcher() -> int:
    directory = config_directory()
    directory.mkdir(parents=True, exist_ok=True)
    instance_file = directory / INSTANCE_FILE_NAME
    lock = _acquire_lock(directory / LOCK_FILE_NAME)
    if lock is None:
        running_url = _wait_for_running_instance(instance_file)
        if running_url is not None:
            webbrowser.open(running_url)

        return 0

    try:
        port = _choose_port()
        with open(directory / LOG_FILE_NAME, "w", encoding="utf-8") as log:
            instance_file.write_text(json.dumps({"port": port}), encoding="utf-8")
            try:
                return _supervise(port, log)

            finally:
                instance_file.unlink(missing_ok=True)

    finally:
        lock.close()


def _acquire_lock(path: Path) -> Optional[IO[str]]:
    lock = open(path, "a+", encoding="utf-8")
    try:
        if os.name == WINDOWS_OS_NAME:
            import msvcrt

            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

    except OSError:
        lock.close()

        return None

    return lock


def _wait_for_running_instance(instance_file: Path) -> Optional[str]:
    deadline = time.monotonic() + READY_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        running_url = _running_instance_url(instance_file)
        if running_url is not None:
            return running_url

        time.sleep(READY_POLL_SECONDS)

    return None


def _supervise(port: int, log: IO[str]) -> int:
    has_opened_browser = False
    is_safe_mode = False
    while True:
        server = _start_server(port, log, is_safe_mode)
        is_ready = _wait_until_ready(server)
        if not is_ready and server.process.poll() is None:
            _log(log, f"IceGraph server did not answer within {READY_TIMEOUT_SECONDS} seconds, stopping it")
            _stop(server.process)

            return STARTUP_FAILED_EXIT_CODE

        if not is_ready and not is_safe_mode:
            _log(log, f"IceGraph server exited with code {server.process.returncode} while starting, starting it without the saved settings")
            is_safe_mode = True
            continue

        if is_ready and not has_opened_browser:
            webbrowser.open(server.url)
            has_opened_browser = True

        exit_code = server.process.wait()
        _log(log, f"IceGraph server exited with code {exit_code}")
        if exit_code != RESTART_EXIT_CODE:
            return exit_code

        is_safe_mode = False


def _start_server(port: int, log: IO[str], is_safe_mode: bool) -> ServerProcess:
    environment = {
        **os.environ,
        "ICEGRAPH_DESKTOP": "true",
        "APPLICATION_HOST": LOCAL_HOST,
        "APPLICATION_PORT": str(port),
        "PRODUCTION_MODE": "true",
        "DESKTOP_SAFE_MODE": "true" if is_safe_mode else "false",
    }
    command = [sys.executable, SERVER_ARGUMENT] if getattr(sys, "frozen", False) else [sys.executable, str(ENTRY_SCRIPT), SERVER_ARGUMENT]
    creation_flags = subprocess.CREATE_NO_WINDOW if os.name == WINDOWS_OS_NAME else 0
    _log(log, f"Starting the IceGraph server on http://{LOCAL_HOST}:{port}")
    process = subprocess.Popen(command, env=environment, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, creationflags=creation_flags)

    return ServerProcess(process=process, url=f"http://{LOCAL_HOST}:{port}/")


def _stop(process: subprocess.Popen) -> None:
    process.terminate()
    try:
        process.wait(timeout=STOP_TIMEOUT_SECONDS)

    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def _wait_until_ready(server: ServerProcess) -> bool:
    deadline = time.monotonic() + READY_TIMEOUT_SECONDS
    while time.monotonic() < deadline and server.process.poll() is None:
        if _answers(server.url.rstrip("/") + SETTINGS_PATH):
            return True

        time.sleep(READY_POLL_SECONDS)

    return False


def _running_instance_url(instance_file: Path) -> Optional[str]:
    try:
        port = int(json.loads(instance_file.read_text(encoding="utf-8"))["port"])

    except (OSError, ValueError, KeyError, TypeError):
        return None

    url = f"http://{LOCAL_HOST}:{port}/"

    return url if _answers(url.rstrip("/") + SETTINGS_PATH) else None


def _answers(url: str) -> bool:
    try:
        with urllib.request.urlopen(url, timeout=PROBE_TIMEOUT_SECONDS) as response:
            return response.status == 200

    except OSError:
        return False


def _choose_port() -> int:
    try:
        return _bind_port(PREFERRED_PORT)

    except OSError:
        return _bind_port(ANY_FREE_PORT)


def _bind_port(port: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        if os.name != WINDOWS_OS_NAME:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        probe.bind((LOCAL_HOST, port))

        return probe.getsockname()[1]


def _log(log: IO[str], message: str) -> None:
    log.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} {message}\n")
    log.flush()
