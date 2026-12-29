from typing import Any, Optional

from pydantic import SkipValidation

from backends.port_values import to_spark_value
from backends.ports.statistics_port import PartitionStatisticsRow
from backends.pyiceberg.pyiceberg_values import INT_FIELD, STRING_FIELD, json_field_text, optional_int, project_entry
from base_classes.model import FrozenIceGraphModel

TABLE_STATISTICS_COLUMN = "statistics"
STATISTICS_ENTRY_FIELDS = {
    "statistics-path": STRING_FIELD,
    "snapshot-id": INT_FIELD,
    "file-size-in-bytes": INT_FIELD,
    "file-footer-size-in-bytes": INT_FIELD,
    "key-metadata": STRING_FIELD,
}
BLOB_METADATA_FIELDS = {"type": STRING_FIELD, "snapshot-id": INT_FIELD, "sequence-number": INT_FIELD}
DELETE_COUNT_COLUMNS = ["position_delete_file_count", "equality_delete_file_count", "dv_count"]
DISTRIBUTION_COLUMNS = ["data_record_count", "total_data_file_size_in_bytes", "data_file_count"]
AVERAGE_FILE_SIZE_METRIC = "average_data_file_size_in_bytes"
LAST_UPDATED_COLUMN = "last_updated_at"
PARQUET_FORMAT = "parquet"
AVRO_FORMAT = "avro"
ORC_FORMAT = "orc"
FORMAT_ORDER = [PARQUET_FORMAT, AVRO_FORMAT, ORC_FORMAT]
UNSUPPORTED_FORMAT_ERROR = "Partition statistics files in format '{file_format}' can't be read."


class StatisticsFile(FrozenIceGraphModel):
    columns: list[str]
    rows: SkipValidation[list[dict[str, Any]]]


class SampleOptions(FrozenIceGraphModel):
    include_samples: bool
    max_sample_rows: int


def partition_statistics_rows(
    format_by_path: dict[str, str], files_by_path: dict[str, StatisticsFile], samples: SampleOptions
) -> list[PartitionStatisticsRow]:
    union_columns = _union_columns(files_by_path, format_by_path)

    return [_statistics_row(path, files_by_path[path], union_columns, samples) for path in format_by_path if path in files_by_path]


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


def statistics_entry(entry: dict[str, Any]) -> dict[str, Any]:
    statistics_entry = project_entry(entry, STATISTICS_ENTRY_FIELDS)
    blobs = entry.get("blob-metadata")
    statistics_entry["blob-metadata"] = None if not isinstance(blobs, list) else [_blob_metadata(blob) for blob in blobs]

    return statistics_entry


def _blob_metadata(blob: Any) -> dict[str, Any]:
    blob = blob if isinstance(blob, dict) else {}
    fields = blob.get("fields")
    properties = blob.get("properties")
    metadata = project_entry(blob, BLOB_METADATA_FIELDS)
    metadata["fields"] = [optional_int(field) for field in fields] if isinstance(fields, list) else None
    metadata["properties"] = {key: json_field_text(value) for key, value in properties.items()} if isinstance(properties, dict) else None

    return metadata
