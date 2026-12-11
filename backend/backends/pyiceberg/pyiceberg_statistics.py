from typing import Any, Optional

from backends.ports.statistics_port import StatisticsPort
from backends.pyiceberg.pyiceberg_metadata_log import PyIcebergMetadataLog
from backends.pyiceberg.pyiceberg_statistics_partitions import PyIcebergPartitionStatistics
from backends.pyiceberg.pyiceberg_statistics_utils import TABLE_STATISTICS_COLUMN, statistics_entry
from backends.pyiceberg.pyiceberg_values import json_field_text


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
                statistics_entry(entry)
                for entry in entries
                if isinstance(entry, dict) and json_field_text(entry.get("statistics-path")) in wanted_paths
            ]

        return entries_by_file

    def _json_object(self, path: str) -> dict[str, Any]:
        document = self._read_json_document(path)

        return document if isinstance(document, dict) else {}
