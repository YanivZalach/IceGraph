from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Optional

import duckdb
from pydantic import Field

from backends.duckdb.connection import QuackConnectionPool, QuackTarget
from backends.duckdb.duckdb_utils import sql_string, without_query_position
from backends.errors import TableAnalysisError
from base_classes.model import FrozenIceGraphModel
from icegraph_logger import logger

FILE_PROBE_WORKERS = 8
CATALOG_SERVER_ERROR = "returned HTTP 500"
UNLOADABLE_TABLE_ERROR = "Table '{table_name}' is unreachable: the catalog can't load its current metadata file."


class FileProbeResult(FrozenIceGraphModel):
    readable_paths: list[str] = Field(default_factory=list)
    errors: dict[str, str] = Field(default_factory=dict)


class FileRead(FrozenIceGraphModel):
    rows: list[dict[str, Any]]
    error: Optional[str]


class FileReads(FrozenIceGraphModel):
    rows_by_path: dict[str, list[dict[str, Any]]]
    errors: dict[str, str]


class DuckDbBackendBase:
    def __init__(self, remote: str, token: str = "", disable_ssl: bool = False):
        self._connections = QuackConnectionPool(QuackTarget(uri=remote, token=token, disable_ssl=disable_ssl))

    def _query(self, sql: str) -> list[dict[str, Any]]:
        try:
            with self._connections.connection() as connection:
                result = connection.execute(sql)
                columns = [description[0] for description in result.description]

                return [dict(zip(columns, row)) for row in result.fetchall()]

        except duckdb.Error as error:
            raise type(error)(without_query_position(str(error))) from error

    def _query_one(self, sql: str) -> dict[str, Any] | None:
        rows = self._query(sql)

        return rows[0] if rows else None

    def _query_table_response(self, table_name: str, columns: str) -> dict[str, Any] | None:
        try:
            return self._query_one(f"SELECT {columns} FROM iceberg_load_table_response({sql_string(table_name)})")

        except duckdb.HTTPException as error:
            if CATALOG_SERVER_ERROR not in str(error):
                raise

            raise TableAnalysisError(UNLOADABLE_TABLE_ERROR.format(table_name=table_name)) from error

    def _probe_files(self, table_name: str, paths: list[str], probe_sql: Callable[[str], str]) -> FileProbeResult:
        reads = self._query_each_file(table_name, paths, probe_sql)

        return FileProbeResult(readable_paths=[path for path in paths if path in reads.rows_by_path], errors=reads.errors)

    def _query_each_file(self, table_name: str, paths: list[str], file_sql: Callable[[str], str]) -> FileReads:
        def query_file(path: str) -> FileRead:
            try:
                return FileRead(rows=self._query(file_sql(path)), error=None)

            except Exception as error:
                logger.error(f"[{table_name}] Failed to read file {path}", exc_info=True)

                return FileRead(rows=[], error=str(error))

        with ThreadPoolExecutor(max_workers=FILE_PROBE_WORKERS) as executor:
            reads = list(executor.map(query_file, paths))

        rows_by_path = {}
        errors = {}
        for path, read in zip(paths, reads):
            if read.error is None:
                rows_by_path[path] = read.rows
            else:
                errors[path] = read.error

        return FileReads(rows_by_path=rows_by_path, errors=errors)
