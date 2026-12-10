from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Optional

from backends.duckdb.duckdb_partition_files_sql import (
    ENTRY_METRIC_COLUMNS,
    EntryFields,
    build_entries_sql,
    build_fields_sql,
)
from backends.duckdb.duckdb_utils import sql_string, sql_string_list, to_spark_binary
from backends.ports.partition_files_port import (
    PartitionEntriesRead,
    PartitionEntryRow,
    PartitionManifestRead,
    PartitionMetadataFile,
    SnapshotTimestamp,
)
from icegraph_logger import logger

if TYPE_CHECKING:
    from backends.duckdb.duckdb_partition_files import DuckDbPartitionFiles

METADATA_SPEC_KEYS = ["format-version", "partition-specs", "partition-spec", "default-spec-id", "schemas", "schema", "current-schema-id"]
BOUND_COLUMNS = {"lower_bounds", "upper_bounds"}


@dataclass(frozen=True)
class SpecGroupRead:
    rows: list[dict[str, Any]]
    manifest_errors: dict[str, list[str]]


def read_partition_entries(
    backend: "DuckDbPartitionFiles", table_name: str, manifests: list[PartitionManifestRead], limit: int
) -> PartitionEntriesRead:
    groups: dict[int, list[tuple[int, PartitionManifestRead]]] = {}
    for position, manifest in enumerate(manifests):
        groups.setdefault(manifest.spec_id, []).append((position, manifest))

    rows: list[dict[str, Any]] = []
    manifest_errors: dict[str, list[str]] = {}
    for group in groups.values():
        group_read = _read_group(backend, table_name, group, limit)
        rows.extend(group_read.rows)
        manifest_errors.update(group_read.manifest_errors)

    rows.sort(key=lambda row: (row["manifest_position"], row["entry_position"]))
    entry_rows = [_entry_row(row) for row in rows[: limit + 1]]

    return PartitionEntriesRead(rows=entry_rows, manifest_errors=manifest_errors)


def _read_group(backend: "DuckDbPartitionFiles", table_name: str, group: list[tuple[int, PartitionManifestRead]], limit: int) -> SpecGroupRead:
    manifest_errors: dict[str, list[str]] = {}
    try:
        return SpecGroupRead(rows=_query_group(backend, group, limit), manifest_errors=manifest_errors)

    except Exception:
        logger.error(f"[{table_name}] Failed to read manifests as one batch, probing each manifest", exc_info=True)

    paths = [manifest.manifest_path for _, manifest in group]
    probe = backend._probe_files(table_name, paths, lambda path: f"SELECT 1 FROM read_avro([{sql_string(path)}]) LIMIT 0")
    for path, error in probe.errors.items():
        manifest_errors[path] = [error]
    readable_group = [(position, manifest) for position, manifest in group if manifest.manifest_path in probe.readable_paths]
    if not readable_group:
        return SpecGroupRead(rows=[], manifest_errors=manifest_errors)

    return SpecGroupRead(rows=_query_group(backend, readable_group, limit), manifest_errors=manifest_errors)


def _query_group(backend: "DuckDbPartitionFiles", group: list[tuple[int, PartitionManifestRead]], limit: int) -> list[dict[str, Any]]:
    paths = sql_string_list(manifest.manifest_path for _, manifest in group)
    field_rows = backend._query(build_fields_sql(paths))
    fields = EntryFields(
        entry={row["name"] for row in field_rows if row["scope"] == "entry"},
        data_file={row["name"] for row in field_rows if row["scope"] == "data_file"},
    )

    return backend._query(build_entries_sql(group, paths, fields, limit))


def _entry_row(row: dict[str, Any]) -> PartitionEntryRow:
    entry = {name: value for name, value in row.items() if name not in {"manifest_position", "entry_position"}}
    for column in ENTRY_METRIC_COLUMNS:
        entry[column] = _metric_entries(entry[column], column in BOUND_COLUMNS)
    entry["partition_json"] = "{}" if entry["partition_json"] is None else entry["partition_json"]

    return entry


def _metric_entries(value: Optional[list[dict[str, Any]]], is_binary: bool) -> Optional[list[dict[str, Any]]]:
    if value is None:
        return None

    items = [{"key": key, "value": item} for key, item in value.items()] if isinstance(value, dict) else value

    return [{"key": item["key"], "value": to_spark_binary(item["value"]) if is_binary else item["value"]} for item in items]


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
