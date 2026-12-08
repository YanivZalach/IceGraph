import queue
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Iterator
from urllib.parse import parse_qs, urlsplit

import duckdb

from icegraph_logger import logger

QUACK_SCHEME = "quack"
REMOTE_ALIAS = "remote"
TRUE_VALUES = {"1", "true", "yes"}
MAX_IDLE_CONNECTIONS = 16
HEALTH_CHECK_SQL = "SELECT 1"


@dataclass(frozen=True)
class QuackTarget:
    uri: str
    token: str | None
    disable_ssl: bool


def parse_quack_url(backend_url: str) -> QuackTarget:
    parts = urlsplit(backend_url)
    if parts.scheme != QUACK_SCHEME:
        raise RuntimeError(f"Not a DuckDB Quack URL: '{backend_url}'")

    address = parts.netloc or parts.path
    options = parse_qs(parts.query)
    token = options.get("token", [None])[0]
    disable_ssl = options.get("disable_ssl", ["false"])[0].lower() in TRUE_VALUES

    return QuackTarget(uri=f"{QUACK_SCHEME}:{address.lstrip('/')}", token=token, disable_ssl=disable_ssl)


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class QuackConnectionPool:
    def __init__(self, backend_url: str):
        self._target = parse_quack_url(backend_url)
        self._idle: queue.Queue[duckdb.DuckDBPyConnection] = queue.Queue(maxsize=MAX_IDLE_CONNECTIONS)
        self._all: list[duckdb.DuckDBPyConnection] = []
        self._lock = threading.Lock()

    @contextmanager
    def connection(self) -> Iterator[duckdb.DuckDBPyConnection]:
        try:
            connection = self._idle.get_nowait()

        except queue.Empty:
            connection = self._open()

        healthy = True
        try:
            yield connection

        except duckdb.Error:
            healthy = self._is_alive(connection)
            raise

        finally:
            self._release(connection, healthy)

    def close(self) -> None:
        with self._lock:
            connections = list(self._all)
            self._all.clear()

        for connection in connections:
            try:
                connection.close()

            except Exception:
                logger.warning("Failed to close a DuckDB connection", exc_info=True)

        logger.info("DuckDB disconnected")

    def _open(self) -> duckdb.DuckDBPyConnection:
        connection = duckdb.connect()
        try:
            connection.execute("LOAD quack")

        except duckdb.Error:
            connection.execute("INSTALL quack")
            connection.execute("LOAD quack")

        options = []
        if self._target.token is not None:
            options.append(f"TOKEN {_sql_string(self._target.token)}")
        if self._target.disable_ssl:
            options.append("DISABLE_SSL true")

        attach_options = f" ({', '.join(options)})" if options else ""
        connection.execute(f"ATTACH {_sql_string(self._target.uri)} AS {REMOTE_ALIAS}{attach_options}")
        connection.execute(f"CONNECT {REMOTE_ALIAS}")
        with self._lock:
            self._all.append(connection)

        return connection

    def _release(self, connection: duckdb.DuckDBPyConnection, healthy: bool) -> None:
        if not healthy:
            self._discard(connection)

            return

        try:
            self._idle.put_nowait(connection)

        except queue.Full:
            self._discard(connection)

    @staticmethod
    def _is_alive(connection: duckdb.DuckDBPyConnection) -> bool:
        try:
            connection.execute(HEALTH_CHECK_SQL).fetchall()

            return True

        except duckdb.Error:
            return False

    def _discard(self, connection: duckdb.DuckDBPyConnection) -> None:
        with self._lock:
            if connection in self._all:
                self._all.remove(connection)

        try:
            connection.close()

        except Exception:
            logger.warning("Failed to close a broken DuckDB connection", exc_info=True)
