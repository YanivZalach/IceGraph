from dataclasses import dataclass
from typing import Optional

from backends.duckdb.duckdb_backend_base import DuckDbBackendBase
from backends.duckdb.duckdb_utils import sql_string, sql_table_name
from backends.errors import TableAnalysisError


@dataclass(frozen=True)
class MetadataLogEntry:
    file: str
    timestamp_ms: int
    latest_snapshot_id: Optional[int]


class DuckDbMetadataLog(DuckDbBackendBase):
    def _current_metadata_location(self, table_name: str) -> str:
        row = self._query_one(f"SELECT metadata_location FROM iceberg_load_table_response({sql_table_name(table_name)})")
        if row is None or row["metadata_location"] is None:
            raise TableAnalysisError(f"Table '{table_name}' has no current metadata file.")

        return row["metadata_location"]

    def _metadata_log_entries(self, table_name: str) -> list[MetadataLogEntry]:
        current_file = self._current_metadata_location(table_name)
        rows = self._query(f"""
            WITH metadata AS (
                SELECT content::JSON AS document FROM read_text({sql_string(current_file)})
            ),
            entries AS (
                SELECT entry ->> 'metadata-file' AS file, (entry ->> 'timestamp-ms')::BIGINT AS timestamp_ms
                FROM metadata, unnest(coalesce(from_json(document -> 'metadata-log', '["JSON"]'), [])) AS log(entry)
                UNION ALL
                SELECT {sql_string(current_file)} AS file, (document ->> 'last-updated-ms')::BIGINT AS timestamp_ms
                FROM metadata
            ),
            snapshot_log AS (
                SELECT
                    (entry ->> 'snapshot-id')::BIGINT AS snapshot_id,
                    (entry ->> 'timestamp-ms')::BIGINT AS timestamp_ms,
                    position
                FROM metadata, unnest(coalesce(from_json(document -> 'snapshot-log', '["JSON"]'), [])) WITH ORDINALITY AS log(entry, position)
            )
            SELECT
                entries.file,
                entries.timestamp_ms,
                (
                    SELECT snapshot_log.snapshot_id
                    FROM snapshot_log
                    WHERE snapshot_log.timestamp_ms <= entries.timestamp_ms
                    ORDER BY snapshot_log.timestamp_ms DESC, snapshot_log.position DESC
                    LIMIT 1
                ) AS latest_snapshot_id
            FROM entries
        """)

        return [MetadataLogEntry(row["file"], row["timestamp_ms"], row["latest_snapshot_id"]) for row in rows]
