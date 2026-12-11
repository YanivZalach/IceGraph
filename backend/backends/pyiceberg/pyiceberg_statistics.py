from typing import Any, Optional

from backends.ports.statistics_port import StatisticsPort
from backends.pyiceberg.pyiceberg_metadata_log import PyIcebergMetadataLog
from backends.pyiceberg.pyiceberg_statistics_partitions import PyIcebergPartitionStatistics
from backends.pyiceberg.pyiceberg_values import INT_FIELD, STRING_FIELD, json_field_text, optional_int, project_entry

TABLE_STATISTICS_COLUMN = "statistics"
STATISTICS_ENTRY_FIELDS = {
    "statistics-path": STRING_FIELD,
    "snapshot-id": INT_FIELD,
    "file-size-in-bytes": INT_FIELD,
    "file-footer-size-in-bytes": INT_FIELD,
    "key-metadata": STRING_FIELD,
}
BLOB_METADATA_FIELDS = {"type": STRING_FIELD, "snapshot-id": INT_FIELD, "sequence-number": INT_FIELD}


class PyIcebergStatistics(PyIcebergMetadataLog, PyIcebergPartitionStatistics, StatisticsPort):
    def find_metadata_file_before_range(self, table_name: str, oldest_collected_file: str) -> Optional[str]:
        entries = self._metadata_log_entries(table_name)
        oldest_collected_timestamp = None
        for entry in entries:
            if entry.file == oldest_collected_file:
                oldest_collected_timestamp = entry.timestamp_ms
                break

        if oldest_collected_timestamp is None:
            return None

        before_file = None
        before_timestamp = None
        for entry in entries:
            if entry.timestamp_ms < oldest_collected_timestamp and (before_timestamp is None or entry.timestamp_ms > before_timestamp):
                before_file = entry.file
                before_timestamp = entry.timestamp_ms

        return before_file

    def read_statistics_paths(self, metadata_file: str, statistics_column: str) -> list[dict[str, Any]]:
        entries = self._json_object(metadata_file).get(statistics_column)
        if not isinstance(entries, list):
            return [{"file": metadata_file, statistics_column: None}]

        paths = [json_field_text(entry.get("statistics-path")) if isinstance(entry, dict) else None for entry in entries]

        return [{"file": metadata_file, statistics_column: [{"statistics-path": path} for path in paths]}]

    def read_table_statistics_entries(self, metadata_file_to_added_paths: dict[str, set[str]]) -> dict[str, list[dict[str, Any]]]:
        entries_by_file: dict[str, list[dict[str, Any]]] = {}
        for metadata_file, wanted_paths in metadata_file_to_added_paths.items():
            entries = self._json_object(metadata_file).get(TABLE_STATISTICS_COLUMN)
            entries = entries if isinstance(entries, list) else []
            entries_by_file[metadata_file] = [
                _statistics_entry(entry)
                for entry in entries
                if isinstance(entry, dict) and json_field_text(entry.get("statistics-path")) in wanted_paths
            ]

        return entries_by_file

    def _json_object(self, path: str) -> dict[str, Any]:
        document = self._read_json_document(path)

        return document if isinstance(document, dict) else {}


def _statistics_entry(entry: dict[str, Any]) -> dict[str, Any]:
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
