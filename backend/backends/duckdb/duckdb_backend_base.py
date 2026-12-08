from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable

from backends.duckdb.connection import QuackConnectionPool, QuackTarget
from icegraph_logger import logger

FILE_PROBE_WORKERS = 8


@dataclass(frozen=True)
class FileProbeResult:
    readable_paths: list[str] = field(default_factory=list)
    errors: dict[str, str] = field(default_factory=dict)


class DuckDbBackendBase:
    def __init__(self, remote: str, token: str = "", disable_ssl: bool = False):
        self._connections = QuackConnectionPool(QuackTarget(uri=remote, token=token, disable_ssl=disable_ssl))

    def _query(self, sql: str) -> list[dict[str, Any]]:
        with self._connections.connection() as connection:
            result = connection.execute(sql)
            columns = [description[0] for description in result.description]

            return [dict(zip(columns, row)) for row in result.fetchall()]

    def _query_one(self, sql: str) -> dict[str, Any] | None:
        rows = self._query(sql)

        return rows[0] if rows else None

    def _probe_files(self, table_name: str, paths: list[str], probe_sql: Callable[[str], str]) -> FileProbeResult:
        def probe(path: str) -> str | None:
            try:
                self._query(probe_sql(path))

                return None

            except Exception as error:
                logger.error(f"[{table_name}] Failed to read file {path}", exc_info=True)

                return str(error)

        with ThreadPoolExecutor(max_workers=FILE_PROBE_WORKERS) as executor:
            outcomes = list(executor.map(probe, paths))

        readable_paths = []
        errors = {}
        for path, error in zip(paths, outcomes):
            if error is None:
                readable_paths.append(path)
            else:
                errors[path] = error

        return FileProbeResult(readable_paths=readable_paths, errors=errors)
