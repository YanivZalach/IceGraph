from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set

from backends.duckdb.duckdb_backend_base import FILE_PROBE_WORKERS, DuckDbBackendBase
from backends.duckdb.duckdb_utils import sql_int, sql_string, sql_string_list
from backends.ports.statistics_port import PartitionStatisticsReadResult, PartitionStatisticsRow, PartitionStatisticsSource
from icegraph_logger import logger

ORC_UNSUPPORTED_ERROR = "ORC partition statistics files can't be read by the DuckDB backend."
DELETE_COUNT_COLUMNS = ["position_delete_file_count", "equality_delete_file_count", "dv_count"]
DISTRIBUTION_COLUMNS = ["data_record_count", "total_data_file_size_in_bytes", "data_file_count"]
FILE_COLUMN = "filename"
ROW_COLUMN = "file_row_number"
RANK_COLUMN = "sample_rank"
READERS = {"parquet": "read_parquet", "avro": "read_avro"}


@dataclass
class FileColumns:
    columns: Dict[str, List[str]] = field(default_factory=dict)
    errors: Dict[str, str] = field(default_factory=dict)


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def to_spark_value(value: Any) -> Any:
    if isinstance(value, bytes):
        return bytearray(value)
    if isinstance(value, dict):
        return {key: to_spark_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return [to_spark_value(item) for item in value]

    return value


def top_level_names(schema_rows: List[Dict[str, Any]]) -> List[str]:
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


class DuckDbPartitionStatistics(DuckDbBackendBase):
    def read_partition_statistics(
        self,
        table_name: str,
        sources: List[PartitionStatisticsSource],
        include_samples: bool,
        max_sample_rows: int,
    ) -> PartitionStatisticsReadResult:
        file_errors: Dict[str, str] = {}
        try:
            rows = self._read_statistics_rows(table_name, sources, include_samples, max_sample_rows, file_errors)

        except Exception as e:
            logger.error(f"[{table_name}] Partition statistics batch read error", exc_info=True)

            return PartitionStatisticsReadResult(rows=[], file_errors=file_errors, batch_error=str(e))

        return PartitionStatisticsReadResult(rows=rows, file_errors=file_errors)

    def _read_statistics_rows(
        self,
        table_name: str,
        sources: List[PartitionStatisticsSource],
        include_samples: bool,
        max_sample_rows: int,
        file_errors: Dict[str, str],
    ) -> List[PartitionStatisticsRow]:
        columns_by_format = {}
        for file_format, reader in READERS.items():
            paths = list(dict.fromkeys(source.file_path for source in sources if source.file_format == file_format))
            if paths:
                file_columns = self._read_file_columns(table_name, file_format, reader, paths)
                file_errors.update(file_columns.errors)
                columns_by_format[file_format] = file_columns.columns
        for source in sources:
            if source.file_format not in READERS:
                file_errors[source.file_path] = ORC_UNSUPPORTED_ERROR

        union_columns = list(dict.fromkeys(column for columns in columns_by_format.values() for names in columns.values() for column in names))
        rows_by_path = {}
        for file_format, columns in columns_by_format.items():
            if columns:
                reader = READERS[file_format]
                format_columns = {column for names in columns.values() for column in names}
                rows_by_path.update(self._read_format(reader, list(columns.keys()), format_columns, union_columns, include_samples, max_sample_rows))

        return [rows_by_path[path] for path in dict.fromkeys(source.file_path for source in sources) if path in rows_by_path]

    def _read_format(
        self,
        reader: str,
        paths: List[str],
        format_columns: Set[str],
        union_columns: List[str],
        include_samples: bool,
        max_sample_rows: int,
    ) -> Dict[str, PartitionStatisticsRow]:
        rows = self._query(self._statistics_sql(reader, paths, format_columns, union_columns, include_samples, max_sample_rows))
        rows_by_path = {row[FILE_COLUMN]: row for row in rows}

        return {path: self._statistics_row(path, rows_by_path.get(path), union_columns, include_samples) for path in paths}

    def _read_file_columns(self, table_name: str, file_format: str, reader: str, paths: List[str]) -> FileColumns:
        if file_format == "parquet":
            return self._read_parquet_columns(table_name, paths)

        return self._describe_columns(table_name, reader, paths)

    def _read_parquet_columns(self, table_name: str, paths: List[str]) -> FileColumns:
        file_columns = FileColumns()
        remaining = paths
        try:
            schema_rows = self._query(f"SELECT * FROM parquet_schema({sql_string_list(remaining)}) ORDER BY file_name, column_id")

        except Exception:
            probe = self._probe_files(table_name, paths, lambda path: f"SELECT 1 FROM read_parquet([{sql_string(path)}]) LIMIT 0")
            file_columns.errors.update(probe.errors)
            remaining = probe.readable_paths
            schema_rows = (
                self._query(f"SELECT * FROM parquet_schema({sql_string_list(remaining)}) ORDER BY file_name, column_id") if remaining else []
            )

        rows_by_path: Dict[str, List[Dict[str, Any]]] = {}
        for row in schema_rows:
            rows_by_path.setdefault(row["file_name"], []).append(row)
        for path in remaining:
            file_columns.columns[path] = top_level_names(rows_by_path[path])

        return file_columns

    def _describe_columns(self, table_name: str, reader: str, paths: List[str]) -> FileColumns:
        def describe(path: str) -> Any:
            try:
                rows = self._query(f"DESCRIBE SELECT * FROM {reader}([{sql_string(path)}])")

                return [row["column_name"] for row in rows]

            except Exception as error:
                logger.error(f"[{table_name}] Failed to read file {path}", exc_info=True)

                return str(error)

        with ThreadPoolExecutor(max_workers=FILE_PROBE_WORKERS) as executor:
            outcomes = list(executor.map(describe, paths))

        file_columns = FileColumns()
        for path, outcome in zip(paths, outcomes):
            if isinstance(outcome, str):
                file_columns.errors[path] = outcome
            else:
                file_columns.columns[path] = outcome

        return file_columns

    @staticmethod
    def _statistics_sql(
        reader: str, paths: List[str], format_columns: Set[str], union_columns: List[str], include_samples: bool, max_sample_rows: int
    ) -> str:
        def column(name: str) -> str:
            return quote_identifier(name) if name in format_columns else "NULL"

        def count_or_zero(name: str) -> str:
            return f"coalesce({column(name)}, 0)"

        has_deletes = " OR ".join(f"{count_or_zero(name)} > 0" for name in DELETE_COUNT_COLUMNS)
        average_size = (
            f"CASE WHEN {column('data_file_count')} > 0 THEN {column('total_data_file_size_in_bytes')}::DOUBLE / {column('data_file_count')} END"
        )
        metrics = [(name, column(name)) for name in DISTRIBUTION_COLUMNS] + [("average_data_file_size_in_bytes", average_size)]
        metric_selects = ", ".join(
            f"min({expression}) AS {quote_identifier('min_' + name)}, avg({expression})::DOUBLE AS {quote_identifier('avg_' + name)}, "
            f"max({expression}) AS {quote_identifier('max_' + name)}"
            for name, expression in metrics
        )
        order_terms = [f"{quote_identifier('last_updated_at')} DESC NULLS LAST"] if "last_updated_at" in format_columns else []
        if reader == "read_parquet":
            order_terms.append(ROW_COLUMN)
        order_by = f"ORDER BY {', '.join(order_terms)}" if order_terms else ""
        sample_struct = "{" + ", ".join(f"{sql_string(name)}: {column(name)}" for name in union_columns) + "}"
        sample_select = (
            f", list(sample_row ORDER BY {RANK_COLUMN}) FILTER (WHERE {RANK_COLUMN} <= {sql_int(max_sample_rows)}) AS sampled_partitions"
            if include_samples
            else ""
        )

        return f"""
            WITH source AS (
                SELECT *, row_number() OVER (PARTITION BY {FILE_COLUMN} {order_by}) AS {RANK_COLUMN}
                FROM {reader}({sql_string_list(paths)}, filename = true, union_by_name = true{", file_row_number = true" if reader == "read_parquet" else ""})
            ),
            samples AS (
                SELECT *, {sample_struct} AS sample_row FROM source
            )
            SELECT
                {FILE_COLUMN},
                count(*) AS partitions_count,
                count(*) FILTER (WHERE {has_deletes}) AS partitions_with_deletes,
                {metric_selects}
                {sample_select}
            FROM samples
            GROUP BY {FILE_COLUMN}
        """

    @staticmethod
    def _statistics_row(path: str, row: Optional[Dict[str, Any]], file_columns: List[str], include_samples: bool) -> PartitionStatisticsRow:
        metrics = DISTRIBUTION_COLUMNS + ["average_data_file_size_in_bytes"]
        row = row or {}
        distribution = {metric: {bound: row.get(f"{bound}_{metric}") for bound in ["min", "avg", "max"]} for metric in metrics}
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
