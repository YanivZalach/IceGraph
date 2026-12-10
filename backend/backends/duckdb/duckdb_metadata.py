from datetime import UTC, datetime, timedelta

import duckdb
from arrow import Arrow

from backends.duckdb.duckdb_metadata_log import DuckDbMetadataLog
from backends.duckdb.duckdb_metadata_sql import current_fields_sql, metadata_files_sql, table_metadata_sql
from backends.duckdb.duckdb_utils import sql_string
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

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MICROSECOND = timedelta(microseconds=1)
TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S.%f"


class DuckDbMetadata(DuckDbMetadataLog, MetadataPort):
    def verify_iceberg_table(self, table_name: str) -> None:
        metadata_file = self._current_metadata_location(table_name)

        try:
            self._query(f"SELECT length(content) FROM read_text({sql_string(metadata_file)})")

        except (duckdb.IOException, duckdb.HTTPException) as error:
            raise TableAnalysisError(f"Table '{table_name}' is unreachable: its current metadata file can't be read: {metadata_file}") from error

    def find_current_metadata_log_entry(self, table_name: str) -> CurrentMetadataLogEntry | None:
        entries = self._metadata_log_entries(table_name)
        if not entries:
            return None

        newest = max(entries, key=lambda entry: (entry.timestamp_ms, len(entry.file), entry.file))

        return CurrentMetadataLogEntry(file=newest.file, timestamp_ms=newest.timestamp_ms, snapshot_id=newest.latest_snapshot_id)

    def read_current_metadata_fields(self, table_name: str, metadata_file: str) -> CurrentMetadataFields:
        row = self._query_one(current_fields_sql(metadata_file))
        if row is None or not row["is_parsed"]:
            raise ValueError(f"The current metadata file could not be parsed: {metadata_file}")

        return CurrentMetadataFields(
            file=metadata_file,
            last_updated_ms=row["last_updated_ms"],
            metadata_log=row["metadata_log"],
            snapshots=row["snapshots"],
            snapshot_log=row["snapshot_log"],
            refs=row["refs"],
        )

    def list_metadata_log_files(self, table_name: str, start_cutoff: Arrow, end_cutoff: Arrow, limit: int) -> list[MetadataLogListing]:
        start_us = self._cutoff_micros(start_cutoff)
        end_us = self._cutoff_micros(end_cutoff)
        entries = [entry for entry in self._metadata_log_entries(table_name) if start_us <= entry.timestamp_ms * 1000 <= end_us]
        entries.sort(key=lambda entry: (entry.timestamp_ms, len(entry.file), entry.file), reverse=True)

        return [MetadataLogListing(file=entry.file, timestamp=self._format_millis(entry.timestamp_ms)) for entry in entries[:limit]]

    def read_metadata_files(self, table_name: str, timestamp_by_file: dict[str, str]) -> MetadataFilesRead:
        files = list(timestamp_by_file.keys())
        if not files:
            return MetadataFilesRead(rows=[], errors={})

        errors: dict[str, str] = {}
        try:
            rows = self._query(metadata_files_sql(files))

        except duckdb.Error:
            probe = self._probe_files(table_name, files, lambda path: f"SELECT length(content) FROM read_text({sql_string(path)})")
            errors = probe.errors
            rows = self._query(metadata_files_sql(probe.readable_paths)) if probe.readable_paths else []

        row_by_file = {row["file"]: row for row in rows}
        ordered_rows = []
        for file in files:
            row = row_by_file.get(file)
            if row is not None:
                ordered_rows.append({**row, "metadata_timestamp": timestamp_by_file[file]})

        return MetadataFilesRead(rows=ordered_rows, errors=errors)

    def read_table_metadata(self, table_name: str, metadata_path: str) -> TableMetadataRead:
        row = self._query_one(table_metadata_sql(metadata_path))
        if row is None or not row["is_parsed"]:
            raise ValueError(f"The metadata file could not be parsed: {metadata_path}")

        return TableMetadataRead(
            metadata={entry["key"]: entry["value"] for entry in row["entries"] or []},
            current_snapshot=row["current_snapshot"],
            snapshot_row_lineage=[
                SnapshotRowLineageEntry(entry["snapshot-id"], entry["first-row-id"], entry["added-rows"])
                for entry in row["snapshot_row_lineage"] or []
            ],
        )

    @staticmethod
    def _cutoff_micros(cutoff: Arrow) -> int:
        return (cutoff.datetime - EPOCH) // MICROSECOND

    @staticmethod
    def _format_millis(timestamp_ms: int) -> str:
        return (EPOCH + timedelta(milliseconds=timestamp_ms)).strftime(TIMESTAMP_FORMAT)
