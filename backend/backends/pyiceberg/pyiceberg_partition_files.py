import base64
from typing import TYPE_CHECKING, Any, Optional

from backends.duckdb.duckdb_utils import DATA_FILE_CONTENT_DATA, MANIFEST_ENTRY_STATUS_DELETED, map_to_key_value_list
from backends.ports.partition_files_port import (
    ManifestListEntry,
    PartitionEntriesRead,
    PartitionEntryRow,
    PartitionFilesPort,
    PartitionManifestRead,
    PartitionMetadataFile,
    SnapshotTimestamp,
)
from backends.pyiceberg.pyiceberg_backend_base import PyIcebergBackendBase
from backends.pyiceberg.pyiceberg_values import json_field_text, json_text, optional_int, partition_json, read_avro_records

if TYPE_CHECKING:
    from partition_files.partition_filter import PartitionFilter

METADATA_SPEC_KEYS = ["format-version", "partition-specs", "partition-spec", "default-spec-id", "schemas", "schema", "current-schema-id"]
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
METRIC_COLUMNS = ["column_sizes", "value_counts", "null_value_counts", "nan_value_counts", "lower_bounds", "upper_bounds"]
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
]


class PyIcebergPartitionFiles(PyIcebergBackendBase, PartitionFilesPort):
    def read_partition_table_metadata(self, metadata_path: str, snapshot_id: Optional[int]) -> PartitionMetadataFile:
        document = self._read_json_document(metadata_path)
        if not isinstance(document, dict):
            return PartitionMetadataFile(metadata={}, snapshot=None, snapshot_timestamps=[])

        snapshots = document.get("snapshots") if isinstance(document.get("snapshots"), list) else []
        selected_snapshot_id = json_field_text(document.get("current-snapshot-id")) if snapshot_id is None else str(snapshot_id)

        return PartitionMetadataFile(
            metadata={key: json_field_text(document[key]) for key in METADATA_SPEC_KEYS if document.get(key) is not None},
            snapshot=_snapshot_text(snapshots, selected_snapshot_id),
            snapshot_timestamps=[_snapshot_timestamp(snapshot) for snapshot in snapshots],
        )

    def read_manifest_list(self, manifest_list_path: str) -> list[ManifestListEntry]:
        records = read_avro_records(self._io(manifest_list_path).new_input(manifest_list_path)).records

        return [_manifest_list_entry(record) for record in records]

    def read_partition_entries(self, table_name: str, manifests: list[PartitionManifestRead], limit: int) -> PartitionEntriesRead:
        paths = list(dict.fromkeys(manifest.manifest_path for manifest in manifests))
        reads = self._read_each_file(table_name, paths, self._read_manifest_records)
        rows: list[PartitionEntryRow] = []
        for manifest in manifests:
            if manifest.manifest_path in reads.values_by_path:
                rows.extend(_manifest_entry_rows(manifest, reads.values_by_path[manifest.manifest_path]))

            if len(rows) > limit:
                break

        return PartitionEntriesRead(rows=rows[: limit + 1], manifest_errors={path: [error] for path, error in reads.errors.items()})

    def build_partition_files_query(self, table_name: str, snapshot_id: int, partition_filter: "PartitionFilter") -> Optional[str]:
        return None

    def _read_manifest_records(self, path: str) -> list[dict[str, Any]]:
        return read_avro_records(self._io(path).new_input(path)).records


def _snapshot_text(snapshots: list[Any], snapshot_id: Optional[str]) -> Optional[str]:
    if snapshot_id is None:
        return None

    found = None
    for snapshot in snapshots:
        if isinstance(snapshot, dict) and json_field_text(snapshot.get("snapshot-id")) == snapshot_id:
            found = json_text(snapshot)
            break

    return found


def _snapshot_timestamp(snapshot: Any) -> SnapshotTimestamp:
    snapshot = snapshot if isinstance(snapshot, dict) else {}

    return SnapshotTimestamp(snapshot_id=optional_int(snapshot.get("snapshot-id")), timestamp_ms=optional_int(snapshot.get("timestamp-ms")))


def _manifest_list_entry(record: dict[str, Any]) -> ManifestListEntry:
    entry = {name: record.get(name) for name in MANIFEST_LIST_FIELDS}
    summaries = record.get("partitions")
    entry["partitions"] = None if summaries is None else [{name: summary.get(name) for name in FIELD_SUMMARY_FIELDS} for summary in summaries]

    return entry


def _matches(manifest: PartitionManifestRead, partition: dict[str, Any]) -> bool:
    for predicate in manifest.predicates:
        if partition.get(predicate.spec_field_name) != predicate.value:
            return False

    return True


def _manifest_entry_rows(manifest: PartitionManifestRead, records: list[dict[str, Any]]) -> list[PartitionEntryRow]:
    has_row_ids = manifest.first_row_id is not None
    rows = []
    preceding_unassigned_rows = 0
    for record in records:
        data_file = record["data_file"]
        is_data_file = data_file.get("content") == DATA_FILE_CONTENT_DATA
        stored_first_row_id = data_file.get("first_row_id")
        is_live = record["status"] != MANIFEST_ENTRY_STATUS_DELETED
        inherits_row_id = is_data_file and is_live and stored_first_row_id is None
        partition = data_file.get("partition") or {}
        if is_live and _matches(manifest, partition):
            rows.append(_entry_row(manifest, record, has_row_ids, is_data_file, inherits_row_id, preceding_unassigned_rows))

        if inherits_row_id:
            preceding_unassigned_rows += data_file.get("record_count") or 0

    return rows


def _entry_row(
    manifest: PartitionManifestRead,
    record: dict[str, Any],
    has_row_ids: bool,
    is_data_file: bool,
    inherits_row_id: bool,
    preceding_unassigned_rows: int,
) -> PartitionEntryRow:
    data_file = record["data_file"]
    key_metadata = data_file.get("key_metadata")
    row = {"status": record.get("status"), "snapshot_id": record.get("snapshot_id")}
    row.update({name: data_file.get(name) for name in DATA_FILE_COLUMNS})
    row.update({name: map_to_key_value_list(data_file.get(name)) for name in METRIC_COLUMNS})
    row.update(
        {
            "key_metadata": None if key_metadata is None else base64.b64encode(bytes(key_metadata)).decode("ascii"),
            "partition_json": partition_json(data_file.get("partition")),
            "manifest_path": manifest.manifest_path,
            "partition_spec_id": manifest.spec_id,
            "manifest_content": manifest.content,
            "manifest_added_snapshot_id": manifest.added_snapshot_id,
            "stored_first_row_id": data_file.get("first_row_id") if has_row_ids and is_data_file else None,
            "row_id_offset": preceding_unassigned_rows if has_row_ids and inherits_row_id else None,
            "manifest_first_row_id": manifest.first_row_id,
            "partition_match": manifest.partition_match,
        }
    )

    return row
