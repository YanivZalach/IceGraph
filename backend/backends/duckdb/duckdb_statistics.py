from typing import Any, Optional

from backends.duckdb.duckdb_metadata_log import DuckDbMetadataLog
from backends.duckdb.duckdb_statistics_partitions import DuckDbPartitionStatistics
from backends.duckdb.duckdb_utils import sql_string, sql_string_list
from backends.ports.statistics_port import StatisticsPort

TABLE_STATISTICS_COLUMN = "statistics"

BLOB_METADATA_SQL = """list_transform(
    from_json(entry -> 'blob-metadata', '["JSON"]'),
    lambda blob: {
        'type': blob ->> 'type',
        'snapshot-id': (blob ->> 'snapshot-id')::BIGINT,
        'sequence-number': (blob ->> 'sequence-number')::BIGINT,
        'fields': (blob -> 'fields')::INTEGER[],
        'properties': (blob -> 'properties')::MAP(VARCHAR, VARCHAR)
    }
)"""


class DuckDbStatistics(DuckDbMetadataLog, DuckDbPartitionStatistics, StatisticsPort):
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
        rows = self._query(f"""
            SELECT list_transform(
                from_json(content::JSON -> {sql_string(statistics_column)}, '["JSON"]'),
                lambda entry: entry ->> 'statistics-path'
            ) AS paths
            FROM read_text({sql_string(metadata_file)})
        """)

        return [_statistics_paths_row(metadata_file, statistics_column, row["paths"]) for row in rows]

    def read_table_statistics_entries(self, metadata_file_to_added_paths: dict[str, set[str]]) -> dict[str, list[dict[str, Any]]]:
        metadata_files = list(metadata_file_to_added_paths.keys())
        rows = self._query(f"""
            WITH wanted(file, path) AS (VALUES {_wanted_values_sql(metadata_file_to_added_paths)}),
            documents AS (
                SELECT filename AS file, content::JSON AS document FROM read_text({sql_string_list(metadata_files)})
            ),
            entries AS (
                SELECT documents.file, entry, position
                FROM documents,
                    unnest(coalesce(from_json(document -> '{TABLE_STATISTICS_COLUMN}', '["JSON"]'), [])) WITH ORDINALITY AS statistics(entry, position)
            )
            SELECT
                entries.file,
                entry ->> 'statistics-path' AS "statistics-path",
                (entry ->> 'snapshot-id')::BIGINT AS "snapshot-id",
                (entry ->> 'file-size-in-bytes')::BIGINT AS "file-size-in-bytes",
                (entry ->> 'file-footer-size-in-bytes')::BIGINT AS "file-footer-size-in-bytes",
                entry ->> 'key-metadata' AS "key-metadata",
                {BLOB_METADATA_SQL} AS "blob-metadata"
            FROM entries
            JOIN wanted ON wanted.file = entries.file AND wanted.path = entry ->> 'statistics-path'
            ORDER BY entries.file, entries.position
        """)

        entries_by_file: dict[str, list[dict[str, Any]]] = {metadata_file: [] for metadata_file in metadata_files}
        for row in rows:
            file = row.pop("file")
            entries_by_file[file].append(row)

        return entries_by_file


def _statistics_paths_row(metadata_file: str, statistics_column: str, paths: Optional[list[str]]) -> dict[str, Any]:
    return {"file": metadata_file, statistics_column: None if paths is None else [{"statistics-path": path} for path in paths]}


def _wanted_values_sql(metadata_file_to_added_paths: dict[str, set[str]]) -> str:
    wanted = [(metadata_file, path) for metadata_file, paths in metadata_file_to_added_paths.items() for path in sorted(paths)]

    return ", ".join(f"({sql_string(metadata_file)}, {sql_string(path)})" for metadata_file, path in wanted) or "(NULL, NULL)"
