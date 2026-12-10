from typing import Optional

from backends.duckdb.duckdb_utils import sql_int, sql_optional_string, sql_string, sql_string_list
from backends.ports.manifests_port import SnapshotManifestList

PLAIN_FIRST_ROW_ID = "first_row_id"
JSON_FIRST_ROW_ID = "(to_json(manifest_list_row) ->> 'first_row_id')::BIGINT"


def build_manifests_sql(
    snapshots: list[SnapshotManifestList],
    readable_snapshots: list[SnapshotManifestList],
    readable_paths: list[str],
    ignore_manifests_from: Optional[str],
    limit: int,
    first_row_id_expression: str,
) -> str:
    list_rows = ",\n".join(
        f"({sql_string(snapshot.manifest_list_path)}, {sql_int(snapshot.snapshot_id)}::BIGINT, {position})"
        for position, snapshot in enumerate(snapshots)
    )
    timestamp_rows = ",\n".join(
        f"({sql_int(snapshot.snapshot_id)}::BIGINT, {sql_optional_string(snapshot.timestamp)}::VARCHAR)" for snapshot in snapshots
    )
    ignore_filter = ""
    if ignore_manifests_from is not None:
        ignore_filter = f"""
            AND NOT EXISTS (
                SELECT 1 FROM read_avro({sql_string_list([ignore_manifests_from])}) AS ignored WHERE ignored.manifest_path = joined.path
            )
        """

    return f"""
        WITH manifest_lists(list_path, snapshot_id, snapshot_position) AS (
            VALUES {list_rows}
        ),
        snapshot_timestamps(lookup_snap_id, added_snapshot_timestamp) AS (
            VALUES {timestamp_rows}
        ),
        entries AS (
            SELECT
                manifest_list_row.manifest_path AS path,
                manifest_list_row.added_snapshot_id AS added_snapshot_id,
                {first_row_id_expression} AS first_row_id,
                manifest_list_row.filename AS list_path
            FROM read_avro({sql_string_list(readable_paths)}, filename=true, union_by_name=true) AS manifest_list_row
        ),
        joined AS (
            SELECT
                entries.path,
                entries.added_snapshot_id,
                manifest_lists.snapshot_id,
                manifest_lists.snapshot_position,
                entries.first_row_id,
                snapshot_timestamps.added_snapshot_timestamp
            FROM entries
            JOIN manifest_lists ON entries.list_path = manifest_lists.list_path
            LEFT JOIN snapshot_timestamps ON entries.added_snapshot_id = snapshot_timestamps.lookup_snap_id
        )
        SELECT
            path,
            added_snapshot_id,
            added_snapshot_timestamp,
            list(snapshot_id ORDER BY snapshot_position) AS snapshot_ids,
            list(struct_pack(snapshot_id := snapshot_id, first_row_id := first_row_id) ORDER BY snapshot_position)
                FILTER (WHERE first_row_id IS NOT NULL) AS snapshot_first_row_ids
        FROM joined
        WHERE TRUE {ignore_filter}
        GROUP BY path, added_snapshot_id, added_snapshot_timestamp
        ORDER BY added_snapshot_timestamp DESC NULLS LAST, path
        LIMIT {sql_int(limit)}
    """
