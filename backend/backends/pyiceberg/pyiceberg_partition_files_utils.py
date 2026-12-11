import base64
from typing import Any, Optional

from backends.port_values import DATA_FILE_CONTENT_DATA, MANIFEST_ENTRY_STATUS_DELETED, map_to_key_value_list
from backends.ports.partition_files_port import (
    ManifestListEntry,
    PartitionEntryRow,
    PartitionManifestRead,
    PartitionMetadataFile,
    SnapshotTimestamp,
)
from backends.pyiceberg.pyiceberg_metadata_utils import snapshot_text
from backends.pyiceberg.pyiceberg_values import json_field_text, optional_int, partition_json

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


def partition_metadata_file(document: dict[str, Any], snapshot_id: Optional[int]) -> PartitionMetadataFile:
    snapshots = document.get("snapshots") if isinstance(document.get("snapshots"), list) else []
    selected_snapshot_id = json_field_text(document.get("current-snapshot-id")) if snapshot_id is None else str(snapshot_id)

    return PartitionMetadataFile(
        metadata={key: json_field_text(document[key]) for key in METADATA_SPEC_KEYS if document.get(key) is not None},
        snapshot=snapshot_text(snapshots, selected_snapshot_id),
        snapshot_timestamps=[_snapshot_timestamp(snapshot) for snapshot in snapshots],
    )


def _snapshot_timestamp(snapshot: Any) -> SnapshotTimestamp:
    snapshot = snapshot if isinstance(snapshot, dict) else {}

    return SnapshotTimestamp(snapshot_id=optional_int(snapshot.get("snapshot-id")), timestamp_ms=optional_int(snapshot.get("timestamp-ms")))


def manifest_list_entry(record: dict[str, Any]) -> ManifestListEntry:
    entry = {name: record.get(name) for name in MANIFEST_LIST_FIELDS}
    summaries = record.get("partitions")
    entry["partitions"] = None if summaries is None else [{name: summary.get(name) for name in FIELD_SUMMARY_FIELDS} for summary in summaries]

    return entry


def _matches(manifest: PartitionManifestRead, partition: dict[str, Any]) -> bool:
    for predicate in manifest.predicates:
        if partition.get(predicate.spec_field_name) != predicate.value:
            return False

    return True


def manifest_entry_rows(manifest: PartitionManifestRead, records: list[dict[str, Any]]) -> list[PartitionEntryRow]:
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
