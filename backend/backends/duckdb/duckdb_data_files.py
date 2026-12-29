from typing import Any, Optional

from backends.duckdb.duckdb_backend_base import DuckDbBackendBase
from backends.duckdb.duckdb_data_files_sql import build_data_files_sql, build_partition_types_sql
from backends.duckdb.duckdb_utils import avro_probe_sql
from backends.port_values import map_to_key_value_list, to_spark_binary
from backends.ports.data_files_port import DataFileRow, DataFilesPort, DataFilesResult, ManifestToRead
from base_classes.model import FrozenIceGraphModel


class ManifestGroups(FrozenIceGraphModel):
    groups: list[list[tuple[int, ManifestToRead]]]
    manifest_errors: dict[str, list[str]]
    batch_error: Optional[Exception] = None


class DuckDbDataFiles(DuckDbBackendBase, DataFilesPort):
    def read_data_files(self, table_name: str, manifests: list[ManifestToRead], limit: int) -> DataFilesResult:
        unique_manifests = list({manifest.path: manifest for manifest in manifests}.values())
        grouped = self._group_readable_manifests(table_name, unique_manifests)
        if grouped.batch_error is not None:
            return DataFilesResult(rows=[], manifest_errors=grouped.manifest_errors, batch_error=grouped.batch_error)

        try:
            rows = self._read_groups(grouped.groups, limit)

        except Exception as error:
            return DataFilesResult(rows=[], manifest_errors=grouped.manifest_errors, batch_error=error)

        return DataFilesResult(rows=rows[:limit], manifest_errors=grouped.manifest_errors)

    def _group_readable_manifests(self, table_name: str, manifests: list[ManifestToRead]) -> ManifestGroups:
        try:
            return ManifestGroups(groups=self._group_by_partition_type(manifests), manifest_errors={})

        except Exception:
            return self._group_probed_manifests(table_name, manifests)

    def _group_probed_manifests(self, table_name: str, manifests: list[ManifestToRead]) -> ManifestGroups:
        probe = self._probe_files(table_name, [manifest.path for manifest in manifests], avro_probe_sql)
        manifest_errors = {path: [error] for path, error in probe.errors.items()}
        readable = [manifest for manifest in manifests if manifest.path in probe.readable_paths]
        try:
            return ManifestGroups(groups=self._group_by_partition_type(readable), manifest_errors=manifest_errors)

        except Exception as error:
            return ManifestGroups(groups=[], manifest_errors=manifest_errors, batch_error=error)

    def _group_by_partition_type(self, manifests: list[ManifestToRead]) -> list[list[tuple[int, ManifestToRead]]]:
        if not manifests:
            return []

        by_path = {manifest.path: (position, manifest) for position, manifest in enumerate(manifests)}
        rows = self._query(build_partition_types_sql(list(by_path)))
        groups: dict[str, list[tuple[int, ManifestToRead]]] = {}
        for row in rows:
            groups.setdefault(row["partition_type"], []).append(by_path[row["manifest_path"]])

        return sorted(groups.values(), key=_first_position)

    def _read_groups(self, groups: list[list[tuple[int, ManifestToRead]]], limit: int) -> list[DataFileRow]:
        rows: list[DataFileRow] = []
        for group in groups:
            rows.extend(_data_file_row(row) for row in self._query(build_data_files_sql(group, limit)))

        if len(groups) > 1:
            _merge_partition_fields(rows)
            _order_newest_first(rows)

        return rows


def _first_position(group: list[tuple[int, ManifestToRead]]) -> int:
    return min(position for position, _ in group)


def _node_id_key(row: DataFileRow) -> str:
    return row["node_id"]


def _latest_timestamp_key(row: DataFileRow) -> tuple[bool, str]:
    return row["latest_snapshot_timestamp"] is not None, row["latest_snapshot_timestamp"] or ""


def _order_newest_first(rows: list[DataFileRow]) -> None:
    rows.sort(key=_node_id_key)
    rows.sort(key=_latest_timestamp_key, reverse=True)


def _merge_partition_fields(rows: list[DataFileRow]) -> None:
    field_names: dict[str, None] = {}
    for row in rows:
        field_names.update(dict.fromkeys(row["partition"]))

    for row in rows:
        row["partition"] = {name: row["partition"].get(name) for name in field_names}


def _data_file_row(row: dict[str, Any]) -> DataFileRow:
    data_file = row["data_file"]
    latest_timestamp = row["latest_snapshot_timestamp"]

    return DataFileRow(
        node_id=row["node_id"],
        referenced_data_file=data_file["referenced_data_file"],
        content_offset=data_file["content_offset"],
        content_size_in_bytes=data_file["content_size_in_bytes"],
        pointing_manifests=list(row["pointing_manifests"]),
        row_id_entries=list(row["row_id_entries"]),
        latest_snapshot_id=row["latest_snapshot_id"],
        latest_snapshot_timestamp=latest_timestamp,
        earliest_snapshot_id=row["earliest_snapshot_id"],
        earliest_snapshot_timestamp=row["earliest_snapshot_timestamp"],
        file_path=data_file["file_path"],
        content=data_file["content"] if data_file["content"] is not None else 0,
        file_format=data_file["file_format"],
        file_size_in_bytes=data_file["file_size_in_bytes"],
        record_count=data_file["record_count"],
        partition=row["partition"] if row["partition"] is not None else {},
        sort_order_id=data_file["sort_order_id"],
        split_offsets=_optional_list(data_file["split_offsets"]),
        key_metadata=to_spark_binary(data_file["key_metadata"]),
        equality_ids=_optional_list(data_file["equality_ids"]),
        column_sizes=map_to_key_value_list(data_file["column_sizes"]),
        value_counts=map_to_key_value_list(data_file["value_counts"]),
        null_value_counts=map_to_key_value_list(data_file["null_value_counts"]),
        nan_value_counts=map_to_key_value_list(data_file["nan_value_counts"]),
        lower_bounds=map_to_key_value_list(data_file["lower_bounds"]),
        upper_bounds=map_to_key_value_list(data_file["upper_bounds"]),
    )


def _optional_list(value: Any) -> Any:
    return None if value is None else list(value)
