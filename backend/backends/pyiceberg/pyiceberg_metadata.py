from typing import Any, Optional

from arrow import Arrow

from backends.duckdb.duckdb_utils import cutoff_micros, format_epoch_millis
from backends.errors import TableAnalysisError
from backends.ports.metadata_port import (
    CurrentMetadataFields,
    CurrentMetadataLogEntry,
    MetadataFilesRead,
    MetadataLogListing,
    MetadataPort,
    SnapshotRowLineageEntry,
    TableMetadataRead,
)
from backends.pyiceberg.pyiceberg_backend_base import UNREADABLE_METADATA_ERROR
from backends.pyiceberg.pyiceberg_metadata_log import MetadataLogEntry, PyIcebergMetadataLog
from backends.pyiceberg.pyiceberg_values import (
    INT_FIELD,
    STRING_FIELD,
    json_field_text,
    json_text,
    optional_int,
    project_entries,
    project_entry,
)

METADATA_LOG_FIELDS = ["snapshots", "metadata-log", "snapshot-log"]
INTEGER_COLUMNS = [
    "current-snapshot-id",
    "default-sort-order-id",
    "format-version",
    "last-column-id",
    "last-partition-id",
    "last-sequence-number",
    "last-updated-ms",
]
TEXT_COLUMNS = ["location", "table-uuid", "properties", "refs"]
METADATA_LOG_ENTRY_FIELDS = {"timestamp-ms": INT_FIELD, "metadata-file": STRING_FIELD}
SNAPSHOT_LINEAGE_FIELDS = {"snapshot-id": INT_FIELD, "parent-snapshot-id": INT_FIELD, "timestamp-ms": INT_FIELD}
SNAPSHOT_LOG_FIELDS = {"timestamp-ms": INT_FIELD, "snapshot-id": INT_FIELD}
REF_FIELDS = {"snapshot-id": INT_FIELD, "type": STRING_FIELD}
STATISTICS_FIELDS = {
    "snapshot-id": INT_FIELD,
    "statistics-path": STRING_FIELD,
    "file-size-in-bytes": INT_FIELD,
    "file-footer-size-in-bytes": INT_FIELD,
    "key-metadata": STRING_FIELD,
}
PARTITION_STATISTICS_FIELDS = {"snapshot-id": INT_FIELD, "statistics-path": STRING_FIELD, "file-size-in-bytes": INT_FIELD}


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

        newest = max(entries, key=_newest_first_key)

        return CurrentMetadataLogEntry(file=newest.file, timestamp_ms=newest.timestamp_ms, snapshot_id=newest.latest_snapshot_id)

    def read_current_metadata_fields(self, table_name: str, metadata_file: str) -> CurrentMetadataFields:
        document = self._optional_json_document(metadata_file)
        if document is None:
            raise ValueError(f"The current metadata file could not be parsed: {metadata_file}")

        return CurrentMetadataFields(
            file=metadata_file,
            last_updated_ms=optional_int(document.get("last-updated-ms")),
            metadata_log=project_entries(document.get("metadata-log"), METADATA_LOG_ENTRY_FIELDS),
            snapshots=project_entries(document.get("snapshots"), SNAPSHOT_LINEAGE_FIELDS),
            snapshot_log=project_entries(document.get("snapshot-log"), SNAPSHOT_LOG_FIELDS),
            refs=_project_refs(document.get("refs")),
        )

    def list_metadata_log_files(self, table_name: str, start_cutoff: Arrow, end_cutoff: Arrow, limit: int) -> list[MetadataLogListing]:
        start_us = cutoff_micros(start_cutoff)
        end_us = cutoff_micros(end_cutoff)
        entries = [entry for entry in self._metadata_log_entries(table_name) if start_us <= entry.timestamp_ms * 1000 <= end_us]
        entries.sort(key=_newest_first_key, reverse=True)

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

        snapshots = document.get("snapshots") if isinstance(document.get("snapshots"), list) else []

        return TableMetadataRead(
            metadata={key: json_field_text(value) for key, value in document.items() if key not in METADATA_LOG_FIELDS},
            current_snapshot=_snapshot_text(snapshots, json_field_text(document.get("current-snapshot-id"))),
            snapshot_row_lineage=[_row_lineage_entry(snapshot) for snapshot in snapshots],
        )

    def _metadata_file_row(self, file: str) -> dict[str, Any]:
        document = self._optional_json_document(file) or {}
        row: dict[str, Any] = {
            "file": file,
            "current-schema-id": _current_schema_id(document),
            "default-spec-id": _default_spec_id(document),
        }
        row.update({column: optional_int(document.get(column)) for column in INTEGER_COLUMNS})
        row.update({column: json_field_text(document.get(column)) for column in TEXT_COLUMNS})
        row["statistics"] = project_entries(document.get("statistics"), STATISTICS_FIELDS)
        row["partition-statistics"] = project_entries(document.get("partition-statistics"), PARTITION_STATISTICS_FIELDS)
        row["pointed_metadata_log_count"] = _pointed_metadata_log_count(document)
        row["pointed_snapshots_files"] = _pointed_snapshots_files(document.get("snapshots"))

        return row


def _newest_first_key(entry: MetadataLogEntry) -> tuple[int, int, str]:
    return entry.timestamp_ms, len(entry.file), entry.file


def _project_refs(refs: Any) -> Optional[dict[str, dict[str, Any]]]:
    if not isinstance(refs, dict):
        return None

    return {name: project_entry(ref, REF_FIELDS) for name, ref in refs.items()}


def _current_schema_id(document: dict[str, Any]) -> Optional[int]:
    if "current-schema-id" not in document and "schema" in document and "schemas" not in document:
        schema = document["schema"] if isinstance(document["schema"], dict) else {}
        schema_id = schema.get("schema-id")

        return optional_int("0" if schema_id is None else schema_id)

    return optional_int(document.get("current-schema-id"))


def _default_spec_id(document: dict[str, Any]) -> Optional[int]:
    if "default-spec-id" not in document and "partition-spec" in document and "partition-specs" not in document:
        return 0

    return optional_int(document.get("default-spec-id"))


def _pointed_metadata_log_count(document: dict[str, Any]) -> int:
    if "metadata-log" not in document:
        return 0

    metadata_log = document["metadata-log"]

    return len(metadata_log) if isinstance(metadata_log, list) else -1


def _pointed_snapshots_files(snapshots: Any) -> Optional[str]:
    if not isinstance(snapshots, list) or not snapshots:
        return None

    pointed = []
    for snapshot in snapshots:
        snapshot = snapshot if isinstance(snapshot, dict) else {}
        snapshot_id = optional_int(snapshot.get("snapshot-id"))
        pointed.append(
            {
                "snapshot-id": None if snapshot_id is None else str(snapshot_id),
                "manifest-list": json_field_text(snapshot.get("manifest-list")),
            }
        )

    return json_text(pointed)


def _snapshot_text(snapshots: list[Any], snapshot_id: Optional[str]) -> Optional[str]:
    if snapshot_id is None:
        return None

    found = None
    for snapshot in snapshots:
        if isinstance(snapshot, dict) and json_field_text(snapshot.get("snapshot-id")) == snapshot_id:
            found = json_text(snapshot)
            break

    return found


def _row_lineage_entry(snapshot: Any) -> SnapshotRowLineageEntry:
    snapshot = snapshot if isinstance(snapshot, dict) else {}

    return SnapshotRowLineageEntry(
        optional_int(snapshot.get("snapshot-id")),
        optional_int(snapshot.get("first-row-id")),
        optional_int(snapshot.get("added-rows")),
    )
