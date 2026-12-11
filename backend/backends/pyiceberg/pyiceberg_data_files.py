from dataclasses import dataclass, field
from typing import Any, Optional

from backends.duckdb.duckdb_utils import DATA_FILE_CONTENT_DATA, MANIFEST_ENTRY_STATUS_DELETED, map_to_key_value_list
from backends.ports.data_files_port import DataFileRow, DataFilesPort, DataFilesResult, ManifestToRead
from backends.pyiceberg.pyiceberg_backend_base import PyIcebergBackendBase
from backends.pyiceberg.pyiceberg_values import AvroRecords, read_avro_records

METRIC_COLUMNS = ["column_sizes", "value_counts", "null_value_counts", "nan_value_counts", "lower_bounds", "upper_bounds"]


@dataclass(frozen=True)
class ManifestEntry:
    manifest: ManifestToRead
    status: int
    data_file: dict[str, Any]
    node_id: str
    stored_first_row_id: Optional[int]
    row_id_offset: Optional[int]


@dataclass
class DataFileGroup:
    latest: ManifestEntry
    earliest: ManifestEntry
    entries: list[ManifestEntry] = field(default_factory=list)


class PyIcebergDataFiles(PyIcebergBackendBase, DataFilesPort):
    def read_data_files(self, table_name: str, manifests: list[ManifestToRead], limit: int) -> DataFilesResult:
        unique_manifests = list({manifest.path: manifest for manifest in manifests}.values())
        reads = self._read_each_file(table_name, [manifest.path for manifest in unique_manifests], self._read_manifest)
        manifest_errors = {path: [error] for path, error in reads.errors.items()}
        try:
            rows = _data_file_rows(unique_manifests, reads.values_by_path)

        except Exception as error:
            return DataFilesResult(rows=[], manifest_errors=manifest_errors, batch_error=error)

        return DataFilesResult(rows=rows[:limit], manifest_errors=manifest_errors)

    def _read_manifest(self, path: str) -> AvroRecords:
        return read_avro_records(self._io(path).new_input(path))


def _data_file_rows(manifests: list[ManifestToRead], records_by_path: dict[str, AvroRecords]) -> list[DataFileRow]:
    groups: dict[str, DataFileGroup] = {}
    partition_fields: dict[str, None] = {}
    for manifest in manifests:
        if manifest.path not in records_by_path:
            continue

        records = records_by_path[manifest.path]
        partition_fields.update(dict.fromkeys(_partition_field_names(records)))
        for entry in _manifest_entries(manifest, records.records):
            _add_entry(groups, entry)

    rows = [_data_file_row(node_id, group, partition_fields) for node_id, group in groups.items()]
    rows.sort(key=_node_id_key)
    rows.sort(key=_latest_timestamp_key, reverse=True)

    return rows


def _partition_field_names(records: AvroRecords) -> list[str]:
    partition_type = records.schema.find_type("data_file.partition")

    return [partition_field.name for partition_field in partition_type.fields]


def _manifest_entries(manifest: ManifestToRead, records: list[dict[str, Any]]) -> list[ManifestEntry]:
    entries = []
    preceding_unassigned_rows = 0
    for record in records:
        data_file = record["data_file"]
        content = data_file.get("content")
        content = DATA_FILE_CONTENT_DATA if content is None else content
        stored_first_row_id = data_file.get("first_row_id")
        is_data_file = manifest.has_row_id_assignments and content == DATA_FILE_CONTENT_DATA
        inherits_row_id = is_data_file and record["status"] != MANIFEST_ENTRY_STATUS_DELETED and stored_first_row_id is None
        entries.append(
            ManifestEntry(
                manifest=manifest,
                status=record["status"],
                data_file={**data_file, "content": content},
                node_id=_node_id(data_file),
                stored_first_row_id=stored_first_row_id if is_data_file else None,
                row_id_offset=preceding_unassigned_rows if inherits_row_id else None,
            )
        )
        if inherits_row_id:
            preceding_unassigned_rows += data_file.get("record_count") or 0

    return entries


def _node_id(data_file: dict[str, Any]) -> str:
    content_offset = data_file.get("content_offset")
    if content_offset is None:
        return data_file["file_path"]

    return f"{data_file['file_path']}#{content_offset}"


def _timestamp_order(entry: ManifestEntry) -> tuple[bool, str]:
    timestamp = entry.manifest.added_snapshot_timestamp

    return timestamp is not None, timestamp or ""


def _add_entry(groups: dict[str, DataFileGroup], entry: ManifestEntry) -> None:
    group = groups.get(entry.node_id)
    if group is None:
        group = DataFileGroup(latest=entry, earliest=entry)
        groups[entry.node_id] = group
    else:
        if _timestamp_order(entry) > _timestamp_order(group.latest):
            group.latest = entry
        if _timestamp_order(entry) < _timestamp_order(group.earliest):
            group.earliest = entry

    group.entries.append(entry)


def _data_file_row(node_id: str, group: DataFileGroup, partition_fields: dict[str, None]) -> DataFileRow:
    data_file = group.latest.data_file
    partition = data_file.get("partition") or {}

    return DataFileRow(
        node_id=node_id,
        referenced_data_file=data_file.get("referenced_data_file"),
        content_offset=data_file.get("content_offset"),
        content_size_in_bytes=data_file.get("content_size_in_bytes"),
        pointing_manifests=[{"path": entry.manifest.path, "status": entry.status} for entry in group.entries],
        row_id_entries=[
            {"path": entry.manifest.path, "stored_first_row_id": entry.stored_first_row_id, "row_id_offset": entry.row_id_offset}
            for entry in group.entries
        ],
        latest_snapshot_id=group.latest.manifest.added_snapshot_id,
        latest_snapshot_timestamp=group.latest.manifest.added_snapshot_timestamp,
        earliest_snapshot_id=group.earliest.manifest.added_snapshot_id,
        earliest_snapshot_timestamp=group.earliest.manifest.added_snapshot_timestamp,
        file_path=data_file.get("file_path"),
        content=data_file["content"],
        file_format=data_file.get("file_format"),
        file_size_in_bytes=data_file.get("file_size_in_bytes"),
        record_count=data_file.get("record_count"),
        partition={name: partition.get(name) for name in partition_fields},
        sort_order_id=data_file.get("sort_order_id"),
        split_offsets=data_file.get("split_offsets"),
        key_metadata=data_file.get("key_metadata"),
        equality_ids=data_file.get("equality_ids"),
        **{column: map_to_key_value_list(data_file.get(column)) for column in METRIC_COLUMNS},
    )


def _node_id_key(row: DataFileRow) -> str:
    return row["node_id"]


def _latest_timestamp_key(row: DataFileRow) -> tuple[bool, str]:
    return row["latest_snapshot_timestamp"] is not None, row["latest_snapshot_timestamp"] or ""
