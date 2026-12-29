from datetime import date
from decimal import Decimal
from typing import Any, Optional

from backends.duckdb.duckdb_utils import quote_identifier, sql_int, sql_optional_int, sql_string
from backends.port_values import DATA_FILE_CONTENT_DATA, MANIFEST_ENTRY_STATUS_DELETED
from backends.ports.partition_files_port import PartitionManifestRead
from base_classes.model import FrozenIceGraphModel

MAX_DECIMAL_PRECISION = 38

METADATA_SPEC_KEYS = ["format-version", "partition-specs", "partition-spec", "default-spec-id", "schemas", "schema", "current-schema-id"]
ENTRY_METRIC_COLUMNS = ["column_sizes", "value_counts", "null_value_counts", "nan_value_counts", "lower_bounds", "upper_bounds"]
ENTRY_COLUMNS = ["status", "snapshot_id"]
DATA_FILE_COLUMNS = [
    "content",
    "file_path",
    "file_format",
    "record_count",
    "file_size_in_bytes",
    "sort_order_id",
    "split_offsets",
    "equality_ids",
    "referenced_data_file",
    "content_offset",
    "content_size_in_bytes",
    *ENTRY_METRIC_COLUMNS,
]


class EntryFields(FrozenIceGraphModel):
    entry: set[str]
    data_file: set[str]


def build_fields_sql(paths: str) -> str:
    source = f"read_avro({paths}, union_by_name=true)"

    return f"""
        SELECT 'entry' AS scope, column_name AS name FROM (DESCRIBE SELECT * FROM {source})
        UNION ALL
        SELECT 'data_file' AS scope, column_name AS name FROM (DESCRIBE SELECT data_file.* FROM {source})
    """


def build_entries_sql(group: list[tuple[int, PartitionManifestRead]], paths: str, fields: EntryFields, limit: int) -> str:
    manifest_rows = ",\n".join(_manifest_row(position, manifest) for position, manifest in group)
    entry_columns = ",\n".join(_entry_column(name, fields) for name in ENTRY_COLUMNS)
    data_file_columns = ",\n".join(_data_file_column(name, fields) for name in DATA_FILE_COLUMNS)
    key_metadata = "to_base64(data_file.key_metadata)" if "key_metadata" in fields.data_file else "NULL::VARCHAR"
    stored_first_row_id = "data_file.first_row_id" if "first_row_id" in fields.data_file else "NULL::BIGINT"
    data_file_content = "data_file.content" if "content" in fields.data_file else "NULL::INTEGER"
    record_count = "data_file.record_count" if "record_count" in fields.data_file else "NULL::BIGINT"

    return f"""
        WITH manifests(manifest_path, manifest_position, spec_id, content, added_snapshot_id, first_row_id, partition_match) AS (
            VALUES {manifest_rows}
        ),
        raw AS (
            SELECT *, row_number() OVER () AS entry_position
            FROM read_avro({paths}, union_by_name=true, filename=true)
        ),
        inherited AS (
            SELECT
                raw.*,
                manifests.manifest_path AS info_manifest_path,
                manifests.manifest_position,
                manifests.spec_id,
                manifests.content AS info_content,
                manifests.added_snapshot_id AS info_added_snapshot_id,
                manifests.first_row_id AS info_first_row_id,
                manifests.partition_match,
                manifests.first_row_id IS NOT NULL AS has_row_ids,
                coalesce({data_file_content} = {DATA_FILE_CONTENT_DATA}, FALSE) AS is_data_file,
                coalesce({data_file_content} = {DATA_FILE_CONTENT_DATA} AND status != {MANIFEST_ENTRY_STATUS_DELETED}, FALSE)
                    AND {stored_first_row_id} IS NULL AS inherits_row_id,
                {record_count} AS record_count_for_rows
            FROM raw
            JOIN manifests ON raw.filename = manifests.manifest_path
        ),
        entries AS (
            SELECT
                *,
                coalesce(
                    sum(CASE WHEN inherits_row_id THEN record_count_for_rows ELSE 0 END)
                        OVER (PARTITION BY filename ORDER BY entry_position ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),
                    0
                ) AS preceding_unassigned_rows
            FROM inherited
        )
        SELECT
            {entry_columns},
            {data_file_columns},
            {key_metadata} AS key_metadata,
            to_json(data_file."partition") AS partition_json,
            info_manifest_path AS manifest_path,
            spec_id AS partition_spec_id,
            info_content AS manifest_content,
            info_added_snapshot_id AS manifest_added_snapshot_id,
            CASE WHEN has_row_ids AND is_data_file THEN {stored_first_row_id} END AS stored_first_row_id,
            CASE WHEN has_row_ids AND inherits_row_id THEN preceding_unassigned_rows END AS row_id_offset,
            info_first_row_id AS manifest_first_row_id,
            partition_match,
            manifest_position,
            entry_position
        FROM entries
        WHERE status != {MANIFEST_ENTRY_STATUS_DELETED} AND ({_predicates(group)})
        ORDER BY manifest_position, entry_position
        LIMIT {sql_int(limit + 1)}
    """


def _manifest_row(position: int, manifest: PartitionManifestRead) -> str:
    return (
        f"({sql_string(manifest.manifest_path)}, {position}, {sql_int(manifest.spec_id)}::INTEGER, {sql_int(manifest.content)}::INTEGER, "
        f"{sql_optional_int(manifest.added_snapshot_id)}::BIGINT, {sql_optional_int(manifest.first_row_id)}::BIGINT, {sql_string(manifest.partition_match)})"
    )


def _predicates(group: list[tuple[int, PartitionManifestRead]]) -> str:
    return " OR ".join(_manifest_predicate(manifest) for _, manifest in group)


def _manifest_predicate(manifest: PartitionManifestRead) -> str:
    conditions = [f"filename = {sql_string(manifest.manifest_path)}"]
    for predicate in manifest.predicates:
        conditions.append(f'data_file."partition".{quote_identifier(predicate.spec_field_name)} = {_partition_literal(predicate.value)}')

    return "(" + " AND ".join(conditions) + ")"


def _entry_column(name: str, fields: EntryFields) -> str:
    return f"{name}" if name in fields.entry else f"NULL AS {name}"


def _data_file_column(name: str, fields: EntryFields) -> str:
    return f"data_file.{name} AS {name}" if name in fields.data_file else f"NULL AS {name}"


def _decimal_literal(value: Decimal) -> str:
    sign, digits, exponent = value.as_tuple()
    digit_list = list(digits)
    while len(digit_list) > 1 and digit_list[-1] == 0 and exponent < 0:
        digit_list.pop()
        exponent += 1

    if digit_list == [0]:
        exponent = 0

    exact = Decimal((sign, tuple(digit_list), exponent))
    scale = max(-exponent, 0)
    integer_digits = max(len(digit_list) + exponent, 0)
    if scale > MAX_DECIMAL_PRECISION or integer_digits + scale > MAX_DECIMAL_PRECISION:
        return "NULL"

    return f"CAST({sql_string(format(exact, 'f'))} AS DECIMAL({MAX_DECIMAL_PRECISION}, {scale}))"


def _partition_literal(value: Any) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"

    if isinstance(value, date):
        return f"DATE '{value.isoformat()}'"

    if isinstance(value, Decimal):
        return _decimal_literal(value)

    if isinstance(value, str):
        return sql_string(value)

    return sql_int(value)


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
