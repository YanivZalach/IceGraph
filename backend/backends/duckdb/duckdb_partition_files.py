from typing import TYPE_CHECKING, Any, Optional

from pydantic import SkipValidation

from backends.duckdb.duckdb_backend_base import DuckDbBackendBase
from backends.duckdb.duckdb_partition_files_sql import (
    ENTRY_METRIC_COLUMNS,
    METADATA_SPEC_KEYS,
    EntryFields,
    build_entries_sql,
    build_fields_sql,
    partition_metadata_sql,
)
from backends.duckdb.duckdb_utils import avro_probe_sql, sql_string, sql_string_list
from backends.port_values import map_to_key_value_list, to_spark_binary
from backends.ports.partition_files_port import (
    ManifestListEntry,
    PartitionEntriesRead,
    PartitionEntryRow,
    PartitionFilesPort,
    PartitionManifestRead,
    PartitionMetadataFile,
    SnapshotTimestamp,
)
from base_classes.model import FrozenIceGraphModel
from icegraph_logger import logger

if TYPE_CHECKING:
    from partition_files.partition_filter import PartitionFilter

MANIFEST_LIST_FIELDS = [
    "manifest_path",
    "partition_spec_id",
    "content",
    "sequence_number",
    "added_snapshot_id",
    "first_row_id",
    "added_files_count",
    "existing_files_count",
    "added_data_files_count",
    "existing_data_files_count",
]
FIELD_SUMMARY_FIELDS = ["contains_null", "contains_nan", "lower_bound", "upper_bound"]
POSITION_COLUMNS = {"manifest_position", "entry_position"}


class SpecGroupRead(FrozenIceGraphModel):
    rows: SkipValidation[list[dict[str, Any]]]
    manifest_errors: dict[str, list[str]]


class DuckDbPartitionFiles(DuckDbBackendBase, PartitionFilesPort):
    def read_partition_table_metadata(self, metadata_path: str, snapshot_id: Optional[int]) -> PartitionMetadataFile:
        return _partition_metadata_file(self._query_one(partition_metadata_sql(metadata_path, snapshot_id)))

    def read_manifest_list(self, manifest_list_path: str) -> list[ManifestListEntry]:
        rows = self._query(f"SELECT * FROM read_avro({sql_string(manifest_list_path)})")

        return [_manifest_list_entry(row) for row in rows]

    def read_partition_entries(self, table_name: str, manifests: list[PartitionManifestRead], limit: int) -> PartitionEntriesRead:
        rows: list[dict[str, Any]] = []
        manifest_errors: dict[str, list[str]] = {}
        for group in _group_by_spec(manifests):
            group_read = self._read_spec_group(table_name, group, limit)
            rows.extend(group_read.rows)
            manifest_errors.update(group_read.manifest_errors)

        rows.sort(key=_position_key)

        return PartitionEntriesRead(rows=[_entry_row(row) for row in rows[: limit + 1]], manifest_errors=manifest_errors)

    def build_partition_files_query(self, table_name: str, snapshot_id: int, partition_filter: "PartitionFilter") -> Optional[str]:
        return None

    def _read_spec_group(self, table_name: str, group: list[tuple[int, PartitionManifestRead]], limit: int) -> SpecGroupRead:
        try:
            return SpecGroupRead(rows=self._query_spec_group(group, limit), manifest_errors={})

        except Exception:
            logger.error(f"[{table_name}] Failed to read manifests as one batch, probing each manifest", exc_info=True)

        return self._read_probed_spec_group(table_name, group, limit)

    def _read_probed_spec_group(self, table_name: str, group: list[tuple[int, PartitionManifestRead]], limit: int) -> SpecGroupRead:
        probe = self._probe_files(table_name, [manifest.manifest_path for _, manifest in group], avro_probe_sql)
        manifest_errors = {path: [error] for path, error in probe.errors.items()}
        readable_group = [(position, manifest) for position, manifest in group if manifest.manifest_path in probe.readable_paths]
        if not readable_group:
            return SpecGroupRead(rows=[], manifest_errors=manifest_errors)

        return SpecGroupRead(rows=self._query_spec_group(readable_group, limit), manifest_errors=manifest_errors)

    def _query_spec_group(self, group: list[tuple[int, PartitionManifestRead]], limit: int) -> list[dict[str, Any]]:
        paths = sql_string_list(manifest.manifest_path for _, manifest in group)
        field_rows = self._query(build_fields_sql(paths))
        fields = EntryFields(
            entry={row["name"] for row in field_rows if row["scope"] == "entry"},
            data_file={row["name"] for row in field_rows if row["scope"] == "data_file"},
        )

        return self._query(build_entries_sql(group, paths, fields, limit))


def _group_by_spec(manifests: list[PartitionManifestRead]) -> list[list[tuple[int, PartitionManifestRead]]]:
    groups: dict[int, list[tuple[int, PartitionManifestRead]]] = {}
    for position, manifest in enumerate(manifests):
        groups.setdefault(manifest.spec_id, []).append((position, manifest))

    return list(groups.values())


def _position_key(row: dict[str, Any]) -> tuple[int, int]:
    return row["manifest_position"], row["entry_position"]


def _entry_row(row: dict[str, Any]) -> PartitionEntryRow:
    entry = {name: value for name, value in row.items() if name not in POSITION_COLUMNS}
    for column in ENTRY_METRIC_COLUMNS:
        entry[column] = _metric_entries(entry[column])
    entry["partition_json"] = "{}" if entry["partition_json"] is None else entry["partition_json"]

    return entry


def _metric_entries(value: Any) -> Optional[list[dict[str, Any]]]:
    if value is None or isinstance(value, dict):
        return map_to_key_value_list(value)

    return [{"key": item["key"], "value": to_spark_binary(item["value"])} for item in value]


def _manifest_list_entry(row: dict) -> ManifestListEntry:
    entry = {field: row.get(field) for field in MANIFEST_LIST_FIELDS}
    summaries = row.get("partitions")
    entry["partitions"] = (
        None if summaries is None else [{field: to_spark_binary(summary.get(field)) for field in FIELD_SUMMARY_FIELDS} for summary in summaries]
    )

    return entry


def _partition_metadata_file(row: Optional[dict]) -> PartitionMetadataFile:
    if row is None:
        return PartitionMetadataFile(metadata={}, snapshot=None, snapshot_timestamps=[])

    metadata = {key: row[key] for key in METADATA_SPEC_KEYS if row[key] is not None}
    snapshot_timestamps = [
        SnapshotTimestamp(snapshot_id=entry["snapshot_id"], timestamp_ms=entry["timestamp_ms"]) for entry in row["snapshot_timestamps"] or []
    ]

    return PartitionMetadataFile(metadata=metadata, snapshot=row["snapshot"], snapshot_timestamps=snapshot_timestamps)
