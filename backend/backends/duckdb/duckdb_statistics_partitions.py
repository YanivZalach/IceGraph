from functools import partial
from typing import Any, Optional

from backends.duckdb.duckdb_backend_base import DuckDbBackendBase
from backends.duckdb.duckdb_statistics_sql import (
    DISTRIBUTION_BOUNDS,
    DISTRIBUTION_METRICS,
    FILE_COLUMN,
    StatisticsQuery,
    build_statistics_sql,
)
from backends.duckdb.duckdb_utils import parquet_probe_sql, sql_string, sql_string_list
from backends.port_values import to_spark_value
from backends.ports.statistics_port import PartitionStatisticsReadResult, PartitionStatisticsRow, PartitionStatisticsSource
from base_classes.model import FrozenIceGraphModel
from icegraph_logger import logger

ORC_UNSUPPORTED_ERROR = "ORC partition statistics files can't be read by the DuckDB backend."
PARQUET_FORMAT = "parquet"
READERS = {PARQUET_FORMAT: "read_parquet", "avro": "read_avro"}


class FileColumns(FrozenIceGraphModel):
    columns: dict[str, list[str]]
    errors: dict[str, str]


class SampleOptions(FrozenIceGraphModel):
    include_samples: bool
    max_sample_rows: int


class DuckDbPartitionStatistics(DuckDbBackendBase):
    def read_partition_statistics(
        self,
        table_name: str,
        sources: list[PartitionStatisticsSource],
        include_samples: bool,
        max_sample_rows: int,
    ) -> PartitionStatisticsReadResult:
        file_errors: dict[str, str] = {}
        try:
            rows = self._read_statistics_rows(
                table_name, sources, SampleOptions(include_samples=include_samples, max_sample_rows=max_sample_rows), file_errors
            )

        except Exception as e:
            logger.error(f"[{table_name}] Partition statistics batch read error", exc_info=True)

            return PartitionStatisticsReadResult(rows=[], file_errors=file_errors, batch_error=str(e))

        return PartitionStatisticsReadResult(rows=rows, file_errors=file_errors)

    def _read_statistics_rows(
        self,
        table_name: str,
        sources: list[PartitionStatisticsSource],
        samples: SampleOptions,
        file_errors: dict[str, str],
    ) -> list[PartitionStatisticsRow]:
        columns_by_format = self._read_columns_by_format(table_name, sources, file_errors)
        union_columns = list(dict.fromkeys(_all_columns(columns_by_format)))
        rows_by_path: dict[str, PartitionStatisticsRow] = {}
        for file_format, columns in columns_by_format.items():
            if columns:
                rows_by_path.update(self._read_format(READERS[file_format], columns, union_columns, samples))

        return [rows_by_path[path] for path in _unique_paths(sources) if path in rows_by_path]

    def _read_columns_by_format(
        self, table_name: str, sources: list[PartitionStatisticsSource], file_errors: dict[str, str]
    ) -> dict[str, dict[str, list[str]]]:
        columns_by_format = {}
        for file_format in READERS:
            paths = _unique_paths(source for source in sources if source.file_format == file_format)
            if paths:
                file_columns = self._read_file_columns(table_name, file_format, paths)
                file_errors.update(file_columns.errors)
                columns_by_format[file_format] = file_columns.columns
        for source in sources:
            if source.file_format not in READERS:
                file_errors[source.file_path] = ORC_UNSUPPORTED_ERROR

        return columns_by_format

    def _read_format(
        self, reader: str, columns: dict[str, list[str]], union_columns: list[str], samples: SampleOptions
    ) -> dict[str, PartitionStatisticsRow]:
        paths = list(columns.keys())
        format_columns = {column for names in columns.values() for column in names}
        query = StatisticsQuery(
            reader=reader,
            paths=paths,
            format_columns=format_columns,
            union_columns=union_columns,
            include_samples=samples.include_samples,
            max_sample_rows=samples.max_sample_rows,
        )
        rows_by_path = {row[FILE_COLUMN]: row for row in self._query(build_statistics_sql(query))}

        return {path: _statistics_row(path, rows_by_path.get(path), union_columns, samples.include_samples) for path in paths}

    def _read_file_columns(self, table_name: str, file_format: str, paths: list[str]) -> FileColumns:
        if file_format == PARQUET_FORMAT:
            return self._read_parquet_columns(table_name, paths)

        reads = self._query_each_file(table_name, paths, partial(_describe_sql, READERS[file_format]))
        columns = {path: [row["column_name"] for row in rows] for path, rows in reads.rows_by_path.items()}

        return FileColumns(columns=columns, errors=reads.errors)

    def _read_parquet_columns(self, table_name: str, paths: list[str]) -> FileColumns:
        try:
            return FileColumns(columns=self._parquet_top_level_columns(paths), errors={})

        except Exception:
            probe = self._probe_files(table_name, paths, parquet_probe_sql)

        return FileColumns(columns=self._parquet_top_level_columns(probe.readable_paths), errors=probe.errors)

    def _parquet_top_level_columns(self, paths: list[str]) -> dict[str, list[str]]:
        if not paths:
            return {}

        schema_rows = self._query(f"SELECT * FROM parquet_schema({sql_string_list(paths)}) ORDER BY file_name, column_id")
        rows_by_path: dict[str, list[dict[str, Any]]] = {}
        for row in schema_rows:
            rows_by_path.setdefault(row["file_name"], []).append(row)

        return {path: _top_level_names(rows_by_path[path]) for path in paths}


def _describe_sql(reader: str, path: str) -> str:
    return f"DESCRIBE SELECT * FROM {reader}([{sql_string(path)}])"


def _unique_paths(sources: Any) -> list[str]:
    return list(dict.fromkeys(source.file_path for source in sources))


def _all_columns(columns_by_format: dict[str, dict[str, list[str]]]) -> list[str]:
    return [column for columns in columns_by_format.values() for names in columns.values() for column in names]


def _top_level_names(schema_rows: list[dict[str, Any]]) -> list[str]:
    def subtree_end(index: int) -> int:
        end = index + 1
        for _ in range(schema_rows[index]["num_children"] or 0):
            end = subtree_end(end)

        return end

    names = []
    index = 1
    for _ in range(schema_rows[0]["num_children"] or 0):
        names.append(schema_rows[index]["name"])
        index = subtree_end(index)

    return names


def _statistics_row(path: str, row: Optional[dict[str, Any]], file_columns: list[str], include_samples: bool) -> PartitionStatisticsRow:
    row = row or {}
    distribution = {metric: {bound: row.get(f"{bound}_{metric}") for bound in DISTRIBUTION_BOUNDS} for metric in DISTRIBUTION_METRICS}
    statistics_row: PartitionStatisticsRow = {
        "file_path": path,
        "summary": {
            "partitions_count": row.get("partitions_count", 0),
            "partitions_with_deletes": row.get("partitions_with_deletes", 0),
            "partition_distribution": distribution,
        },
    }
    if include_samples:
        statistics_row["sampled_partitions"] = [
            {name: to_spark_value(sample[name]) for name in file_columns} for sample in row.get("sampled_partitions") or []
        ]

    return statistics_row
