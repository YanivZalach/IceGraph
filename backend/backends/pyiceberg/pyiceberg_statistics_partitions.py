import io
from dataclasses import dataclass
from typing import Any, Optional

import pyarrow.orc as orc
import pyarrow.parquet as pq

from backends.duckdb.duckdb_utils import to_spark_value
from backends.ports.statistics_port import PartitionStatisticsReadResult, PartitionStatisticsRow, PartitionStatisticsSource
from backends.pyiceberg.pyiceberg_backend_base import PyIcebergBackendBase
from backends.pyiceberg.pyiceberg_values import read_avro_records
from icegraph_logger import logger

DELETE_COUNT_COLUMNS = ["position_delete_file_count", "equality_delete_file_count", "dv_count"]
DISTRIBUTION_COLUMNS = ["data_record_count", "total_data_file_size_in_bytes", "data_file_count"]
AVERAGE_FILE_SIZE_METRIC = "average_data_file_size_in_bytes"
LAST_UPDATED_COLUMN = "last_updated_at"
PARQUET_FORMAT = "parquet"
AVRO_FORMAT = "avro"
ORC_FORMAT = "orc"
FORMAT_ORDER = [PARQUET_FORMAT, AVRO_FORMAT, ORC_FORMAT]
UNSUPPORTED_FORMAT_ERROR = "Partition statistics files in format '{file_format}' can't be read."


@dataclass(frozen=True)
class StatisticsFile:
    columns: list[str]
    rows: list[dict[str, Any]]


@dataclass(frozen=True)
class SampleOptions:
    include_samples: bool
    max_sample_rows: int


class PyIcebergPartitionStatistics(PyIcebergBackendBase):
    def read_partition_statistics(
        self,
        table_name: str,
        sources: list[PartitionStatisticsSource],
        include_samples: bool,
        max_sample_rows: int,
    ) -> PartitionStatisticsReadResult:
        try:
            return self._read_statistics(table_name, sources, SampleOptions(include_samples, max_sample_rows))

        except Exception as error:
            logger.error(f"[{table_name}] Partition statistics batch read error", exc_info=True)

            return PartitionStatisticsReadResult(rows=[], batch_error=str(error))

    def _read_statistics(self, table_name: str, sources: list[PartitionStatisticsSource], samples: SampleOptions) -> PartitionStatisticsReadResult:
        format_by_path = {source.file_path: source.file_format for source in sources}
        file_errors = {
            path: UNSUPPORTED_FORMAT_ERROR.format(file_format=file_format)
            for path, file_format in format_by_path.items()
            if file_format not in FORMAT_ORDER
        }
        paths = [path for path in format_by_path if path not in file_errors]
        reads = self._read_each_file(table_name, paths, lambda path: self._read_statistics_file(path, format_by_path[path]))
        file_errors.update(reads.errors)
        union_columns = _union_columns(reads.values_by_path, format_by_path)
        rows = [_statistics_row(path, reads.values_by_path[path], union_columns, samples) for path in format_by_path if path in reads.values_by_path]

        return PartitionStatisticsReadResult(rows=rows, file_errors=file_errors)

    def _read_statistics_file(self, path: str, file_format: str) -> StatisticsFile:
        if file_format == AVRO_FORMAT:
            records = read_avro_records(self._io(path).new_input(path))

            return StatisticsFile(columns=[field.name for field in records.schema.fields], rows=records.records)

        source = io.BytesIO(self._read_bytes(path))
        table = pq.read_table(source) if file_format == PARQUET_FORMAT else orc.ORCFile(source).read()

        return StatisticsFile(columns=table.column_names, rows=table.to_pylist())


def _union_columns(files_by_path: dict[str, StatisticsFile], format_by_path: dict[str, str]) -> list[str]:
    columns: dict[str, None] = {}
    for file_format in FORMAT_ORDER:
        for path, statistics_file in files_by_path.items():
            if format_by_path[path] == file_format:
                columns.update(dict.fromkeys(statistics_file.columns))

    return list(columns)


def _has_deletes(row: dict[str, Any]) -> bool:
    return any((row.get(column) or 0) > 0 for column in DELETE_COUNT_COLUMNS)


def _average_file_size(row: dict[str, Any]) -> Optional[float]:
    file_count = row.get("data_file_count")
    total_size = row.get("total_data_file_size_in_bytes")
    if file_count is None or file_count <= 0 or total_size is None:
        return None

    return total_size / file_count


def _distribution(values: list[Any]) -> dict[str, Any]:
    present = [value for value in values if value is not None]
    if not present:
        return {"min": None, "avg": None, "max": None}

    return {"min": min(present), "avg": float(sum(present)) / len(present), "max": max(present)}


def _last_updated(row: dict[str, Any]) -> Any:
    return row[LAST_UPDATED_COLUMN]


def _ordered_samples(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    updated = [row for row in rows if row.get(LAST_UPDATED_COLUMN) is not None]
    never_updated = [row for row in rows if row.get(LAST_UPDATED_COLUMN) is None]

    return sorted(updated, key=_last_updated, reverse=True) + never_updated


def _statistics_row(path: str, statistics_file: StatisticsFile, union_columns: list[str], samples: SampleOptions) -> PartitionStatisticsRow:
    rows = statistics_file.rows
    distribution = {name: _distribution([row.get(name) for row in rows]) for name in DISTRIBUTION_COLUMNS}
    distribution[AVERAGE_FILE_SIZE_METRIC] = _distribution([_average_file_size(row) for row in rows])
    statistics_row: PartitionStatisticsRow = {
        "file_path": path,
        "summary": {
            "partitions_count": len(rows),
            "partitions_with_deletes": sum(1 for row in rows if _has_deletes(row)),
            "partition_distribution": distribution,
        },
    }
    if samples.include_samples:
        ordered = _ordered_samples(rows)
        statistics_row["sampled_partitions"] = [
            {name: to_spark_value(row.get(name)) for name in union_columns} for row in ordered[: samples.max_sample_rows]
        ]

    return statistics_row
