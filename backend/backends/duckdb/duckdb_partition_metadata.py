from typing import Optional

from backends.duckdb.sql import sql_string
from backends.ports.partition_files_port import PartitionMetadataFile, SnapshotTimestamp

METADATA_SPEC_KEYS = ["format-version", "partition-specs", "partition-spec", "default-spec-id", "schemas", "schema", "current-schema-id"]


def partition_metadata_sql(metadata_path: str, snapshot_id: Optional[int]) -> str:
    selected_snapshot_id = "document ->> '$.\"current-snapshot-id\"'" if snapshot_id is None else sql_string(str(snapshot_id))
    key_columns = ",\n".join(f'document ->> \'$."{key}"\' AS "{key}"' for key in METADATA_SPEC_KEYS)

    return f"""
        WITH metadata AS (
            SELECT content::JSON AS document FROM read_text({sql_string(metadata_path)})
        )
        SELECT
            {key_columns},
            (
                SELECT snapshot::VARCHAR
                FROM unnest(from_json(document -> 'snapshots', '["JSON"]')) AS snapshots(snapshot)
                WHERE snapshot ->> 'snapshot-id' = {selected_snapshot_id}
                LIMIT 1
            ) AS snapshot,
            [
                {{'snapshot_id': (entry ->> 'snapshot-id')::BIGINT, 'timestamp_ms': (entry ->> 'timestamp-ms')::BIGINT}}
                FOR entry IN coalesce(from_json(document -> 'snapshots', '["JSON"]'), [])
            ] AS snapshot_timestamps
        FROM metadata
    """


def partition_metadata_from_row(row: Optional[dict]) -> PartitionMetadataFile:
    if row is None:
        return PartitionMetadataFile(metadata={}, snapshot=None, snapshot_timestamps=[])

    metadata = {key: row[key] for key in METADATA_SPEC_KEYS if row[key] is not None}
    snapshot_timestamps = [
        SnapshotTimestamp(snapshot_id=entry["snapshot_id"], timestamp_ms=entry["timestamp_ms"]) for entry in row["snapshot_timestamps"] or []
    ]

    return PartitionMetadataFile(metadata=metadata, snapshot=row["snapshot"], snapshot_timestamps=snapshot_timestamps)
