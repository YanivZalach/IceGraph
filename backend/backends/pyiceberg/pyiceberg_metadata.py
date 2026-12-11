from typing import Any, Optional

from arrow import Arrow

from backends.errors import TableAnalysisError
from backends.port_values import cutoff_micros, format_epoch_millis
from backends.ports.metadata_port import (
    CurrentMetadataFields,
    CurrentMetadataLogEntry,
    MetadataFilesRead,
    MetadataLogListing,
    MetadataPort,
    TableMetadataRead,
)
from backends.pyiceberg.pyiceberg_backend_base import UNREADABLE_METADATA_ERROR
from backends.pyiceberg.pyiceberg_metadata_log import PyIcebergMetadataLog
from backends.pyiceberg.pyiceberg_metadata_utils import current_metadata_fields, metadata_file_row, newest_first_key, table_metadata


class PyIcebergMetadata(PyIcebergMetadataLog, MetadataPort):
    def verify_iceberg_table(self, table_name: str) -> None:
        metadata_file = self._current_metadata_file(table_name)

        try:
            self._read_json_document(metadata_file)

        except Exception as error:
            raise TableAnalysisError(UNREADABLE_METADATA_ERROR.format(table_name=table_name, metadata_file=metadata_file)) from error

    def find_current_metadata_log_entry(self, table_name: str) -> Optional[CurrentMetadataLogEntry]:
        entries = self._metadata_log_entries(table_name)
        if not entries:
            return None

        newest = max(entries, key=newest_first_key)

        return CurrentMetadataLogEntry(file=newest.file, timestamp_ms=newest.timestamp_ms, snapshot_id=newest.latest_snapshot_id)

    def read_current_metadata_fields(self, table_name: str, metadata_file: str) -> CurrentMetadataFields:
        document = self._optional_json_document(metadata_file)
        if document is None:
            raise ValueError(f"The current metadata file could not be parsed: {metadata_file}")

        return current_metadata_fields(metadata_file, document)

    def list_metadata_log_files(self, table_name: str, start_cutoff: Arrow, end_cutoff: Arrow, limit: int) -> list[MetadataLogListing]:
        start_us = cutoff_micros(start_cutoff)
        end_us = cutoff_micros(end_cutoff)
        entries = [entry for entry in self._metadata_log_entries(table_name) if start_us <= entry.timestamp_ms * 1000 <= end_us]
        entries.sort(key=newest_first_key, reverse=True)

        return [MetadataLogListing(file=entry.file, timestamp=format_epoch_millis(entry.timestamp_ms)) for entry in entries[:limit]]

    def read_metadata_files(self, table_name: str, timestamp_by_file: dict[str, str]) -> MetadataFilesRead:
        reads = self._read_each_file(table_name, list(timestamp_by_file), self._metadata_file_row)
        rows = []
        for file, timestamp in timestamp_by_file.items():
            if file in reads.values_by_path:
                rows.append({**reads.values_by_path[file], "metadata_timestamp": timestamp})

        return MetadataFilesRead(rows=rows, errors=reads.errors)

    def read_table_metadata(self, table_name: str, metadata_path: str) -> TableMetadataRead:
        document = self._optional_json_document(metadata_path)
        if document is None:
            raise ValueError(f"The metadata file could not be parsed: {metadata_path}")

        return table_metadata(document)

    def _metadata_file_row(self, file: str) -> dict[str, Any]:
        return metadata_file_row(file, self._optional_json_document(file) or {})
