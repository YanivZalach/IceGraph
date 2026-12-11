import os
import threading
import time
from typing import Optional

import arrow

from backends.backend_provider import close_backend
from desktop.launcher import RESTART_EXIT_CODE
from env import Env
from icegraph_logger import logger

STOP_EXIT_CODE = 0
RESTART_DELAY_SECONDS = 0.5
WATCH_INTERVAL_SECONDS = 5


class DesktopSession:
    def __init__(self):
        self.started_at = arrow.utcnow().isoformat()
        self._lock = threading.Lock()
        self._page_seen_at: dict[str, float] = {}
        self._has_seen_page = False
        self._empty_since: Optional[float] = time.monotonic()

    def record_heartbeat(self, page_id: str) -> None:
        with self._lock:
            self._page_seen_at[page_id] = time.monotonic()
            self._has_seen_page = True

    def record_close(self, page_id: str) -> None:
        with self._lock:
            self._page_seen_at.pop(page_id, None)

    def start_watch(self) -> None:
        threading.Thread(target=self._watch, name="desktop-session-watch", daemon=True).start()

    def schedule_restart(self) -> None:
        timer = threading.Timer(RESTART_DELAY_SECONDS, stop_process, [RESTART_EXIT_CODE])
        timer.daemon = True
        timer.start()

    def _watch(self) -> None:
        while True:
            time.sleep(WATCH_INTERVAL_SECONDS)
            if self._should_stop(time.monotonic()):
                logger.info("No IceGraph page is open, stopping the desktop app")
                stop_process(STOP_EXIT_CODE)

    def _should_stop(self, now: float) -> bool:
        with self._lock:
            self._page_seen_at = {
                page_id: seen_at for page_id, seen_at in self._page_seen_at.items() if now - seen_at <= Env.DESKTOP_PAGE_TIMEOUT_SECONDS
            }
            if self._page_seen_at:
                self._empty_since = None

                return False

            if self._empty_since is None:
                self._empty_since = now

            limit = Env.DESKTOP_IDLE_SHUTDOWN_SECONDS if self._has_seen_page else Env.DESKTOP_STARTUP_GRACE_SECONDS

            return now - self._empty_since > limit


def stop_process(exit_code: int) -> None:
    watchdog = threading.Timer(Env.MAX_GRACEFUL_SHUTDOWN_TIME_SECONDS, os._exit, [exit_code])
    watchdog.daemon = True
    watchdog.start()
    try:
        close_backend()

    except Exception:
        logger.error("Failed to close the backend before stopping", exc_info=True)

    os._exit(exit_code)


desktop_session = DesktopSession()
