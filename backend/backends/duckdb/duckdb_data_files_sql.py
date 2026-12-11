from backends.duckdb.duckdb_utils import sql_int, sql_optional_string, sql_string, sql_string_list
from backends.port_values import DATA_FILE_CONTENT_DATA, MANIFEST_ENTRY_STATUS_DELETED
from backends.ports.data_files_port import ManifestToRead

DATA_FILE_STRUCT_TYPE = """STRUCT(
    content INTEGER,
    file_path VARCHAR,
    file_format VARCHAR,
    file_size_in_bytes BIGINT,
    record_count BIGINT,
    sort_order_id INTEGER,
    split_offsets BIGINT[],
    key_metadata BLOB,
    equality_ids INTEGER[],
    column_sizes MAP(INTEGER, BIGINT),
    value_counts MAP(INTEGER, BIGINT),
    null_value_counts MAP(INTEGER, BIGINT),
    nan_value_counts MAP(INTEGER, BIGINT),
    lower_bounds MAP(INTEGER, BLOB),
    upper_bounds MAP(INTEGER, BLOB),
    first_row_id BIGINT,
    referenced_data_file VARCHAR,
    content_offset BIGINT,
    content_size_in_bytes BIGINT
)"""


def build_partition_types_sql(paths: list[str]) -> str:
    return "\nUNION ALL\n".join(
        f"""(
            SELECT {sql_string(path)} AS manifest_path, typeof(data_file."partition") AS partition_type
            FROM read_avro({sql_string_list([path])})
            LIMIT 1
        )"""
        for path in paths
    )


def build_data_files_sql(group: list[tuple[int, ManifestToRead]], limit: int) -> str:
    manifest_rows = ",\n".join(_manifest_row(position, manifest) for position, manifest in group)
    paths = sql_string_list(manifest.path for _, manifest in group)

    return f"""
        WITH manifests(manifest_path, manifest_position, added_snapshot_id, added_snapshot_timestamp, has_row_id_assignments) AS (
            VALUES {manifest_rows}
        ),
        raw AS (
            SELECT
                filename AS manifest_path,
                status,
                data_file,
                row_number() OVER (PARTITION BY filename) AS entry_position
            FROM read_avro({paths}, filename=true, union_by_name=true)
        ),
        typed AS (
            SELECT
                raw.manifest_path,
                raw.status,
                raw.entry_position,
                manifests.manifest_position,
                manifests.added_snapshot_id,
                manifests.added_snapshot_timestamp,
                manifests.has_row_id_assignments,
                raw.data_file."partition" AS partition,
                raw.data_file::{DATA_FILE_STRUCT_TYPE} AS data_file
            FROM raw
            JOIN manifests ON raw.manifest_path = manifests.manifest_path
        ),
        entries AS (
            SELECT
                *,
                coalesce(data_file.content, {DATA_FILE_CONTENT_DATA}) AS content,
                CASE
                    WHEN data_file.content_offset IS NULL THEN data_file.file_path
                    ELSE data_file.file_path || '#' || data_file.content_offset::VARCHAR
                END AS node_id
            FROM typed
        ),
        row_ids AS (
            SELECT
                *,
                has_row_id_assignments AND content = {DATA_FILE_CONTENT_DATA} AS is_data_file,
                has_row_id_assignments AND content = {DATA_FILE_CONTENT_DATA} AND status != {MANIFEST_ENTRY_STATUS_DELETED}
                    AND data_file.first_row_id IS NULL AS inherits_row_id
            FROM entries
        ),
        offsets AS (
            SELECT
                *,
                CASE WHEN is_data_file THEN data_file.first_row_id END AS stored_first_row_id,
                CASE WHEN inherits_row_id THEN coalesce(
                    sum(CASE WHEN inherits_row_id THEN data_file.record_count ELSE 0 END)
                        OVER (PARTITION BY manifest_path ORDER BY entry_position ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),
                    0
                ) END AS row_id_offset
            FROM row_ids
        ),
        grouped AS (
            SELECT
                node_id,
                arg_max(
                    struct_pack(
                        data_file := data_file,
                        partition := partition,
                        snapshot_id := added_snapshot_id,
                        snapshot_timestamp := added_snapshot_timestamp
                    ),
                    struct_pack(has_timestamp := added_snapshot_timestamp IS NOT NULL, timestamp := added_snapshot_timestamp)
                ) AS latest_entry,
                arg_min(
                    struct_pack(snapshot_id := added_snapshot_id, snapshot_timestamp := added_snapshot_timestamp),
                    struct_pack(has_timestamp := added_snapshot_timestamp IS NOT NULL, timestamp := added_snapshot_timestamp)
                ) AS earliest_entry,
                list(struct_pack(path := manifest_path, status := status) ORDER BY manifest_position, entry_position) AS pointing_manifests,
                list(
                    struct_pack(path := manifest_path, stored_first_row_id := stored_first_row_id, row_id_offset := row_id_offset)
                    ORDER BY manifest_position, entry_position
                ) AS row_id_entries
            FROM offsets
            GROUP BY node_id
        )
        SELECT
            node_id,
            latest_entry.data_file AS data_file,
            latest_entry.partition AS partition,
            pointing_manifests,
            row_id_entries,
            latest_entry.snapshot_id AS latest_snapshot_id,
            latest_entry.snapshot_timestamp AS latest_snapshot_timestamp,
            earliest_entry.snapshot_id AS earliest_snapshot_id,
            earliest_entry.snapshot_timestamp AS earliest_snapshot_timestamp
        FROM grouped
        ORDER BY latest_snapshot_timestamp DESC NULLS LAST, node_id
        LIMIT {sql_int(limit)}
    """


def _manifest_row(position: int, manifest: ManifestToRead) -> str:
    return (
        f"({sql_string(manifest.path)}, {position}, {sql_int(manifest.added_snapshot_id)}::BIGINT, "
        f"{sql_optional_string(manifest.added_snapshot_timestamp)}::VARCHAR, {'TRUE' if manifest.has_row_id_assignments else 'FALSE'})"
    )
