from dataclasses import dataclass, field
from typing import Any, Optional

from backends.ports.manifests_port import ManifestRow, ManifestsPort, ManifestsResult, SnapshotManifestList
from backends.pyiceberg.pyiceberg_backend_base import PyIcebergBackendBase
from backends.pyiceberg.pyiceberg_values import read_avro_records


@dataclass
class ManifestGroup:
    path: str
    added_snapshot_id: int
    added_snapshot_timestamp: Optional[str]
    snapshot_ids: list[int] = field(default_factory=list)
    snapshot_first_row_ids: list[dict[str, int]] = field(default_factory=list)


class PyIcebergManifests(PyIcebergBackendBase, ManifestsPort):
    def read_manifests(
        self,
        table_name: str,
        snapshots: list[SnapshotManifestList],
        ignore_manifests_from: Optional[str],
        limit: int,
    ) -> ManifestsResult:
        list_paths = list(dict.fromkeys(snapshot.manifest_list_path for snapshot in snapshots))
        reads = self._read_each_file(table_name, list_paths, self._read_manifest_list_records)
        snapshot_errors = _snapshot_errors(snapshots, reads.errors)
        try:
            ignored_paths = self._ignored_manifest_paths(ignore_manifests_from)

        except Exception as error:
            return ManifestsResult(rows=[], snapshot_errors=snapshot_errors, batch_error=error)

        groups = _group_manifests(snapshots, reads.values_by_path, ignored_paths)
        groups.sort(key=_path_key)
        groups.sort(key=_timestamp_key, reverse=True)

        return ManifestsResult(rows=[_manifest_row(group) for group in groups[:limit]], snapshot_errors=snapshot_errors)

    def _read_manifest_list_records(self, path: str) -> list[dict[str, Any]]:
        return read_avro_records(self._io(path).new_input(path)).records

    def _ignored_manifest_paths(self, ignore_manifests_from: Optional[str]) -> set[str]:
        if ignore_manifests_from is None:
            return set()

        return {record["manifest_path"] for record in self._read_manifest_list_records(ignore_manifests_from)}


def _snapshot_errors(snapshots: list[SnapshotManifestList], file_errors: dict[str, str]) -> dict[int, list[str]]:
    snapshot_errors: dict[int, list[str]] = {}
    for snapshot in snapshots:
        if snapshot.manifest_list_path in file_errors:
            snapshot_errors.setdefault(snapshot.snapshot_id, []).append(file_errors[snapshot.manifest_list_path])

    return snapshot_errors


def _group_manifests(
    snapshots: list[SnapshotManifestList],
    records_by_list_path: dict[str, list[dict[str, Any]]],
    ignored_paths: set[str],
) -> list[ManifestGroup]:
    timestamps = {snapshot.snapshot_id: snapshot.timestamp for snapshot in snapshots}
    groups: dict[tuple[str, int], ManifestGroup] = {}
    for snapshot in snapshots:
        for record in records_by_list_path.get(snapshot.manifest_list_path, []):
            path = record["manifest_path"]
            if path in ignored_paths:
                continue

            added_snapshot_id = record["added_snapshot_id"]
            key = (path, added_snapshot_id)
            if key not in groups:
                groups[key] = ManifestGroup(
                    path=path, added_snapshot_id=added_snapshot_id, added_snapshot_timestamp=timestamps.get(added_snapshot_id)
                )

            group = groups[key]
            group.snapshot_ids.append(snapshot.snapshot_id)
            first_row_id = record.get("first_row_id")
            if first_row_id is not None:
                group.snapshot_first_row_ids.append({"snapshot_id": snapshot.snapshot_id, "first_row_id": first_row_id})

    return list(groups.values())


def _path_key(group: ManifestGroup) -> str:
    return group.path


def _timestamp_key(group: ManifestGroup) -> tuple[bool, str]:
    return group.added_snapshot_timestamp is not None, group.added_snapshot_timestamp or ""


def _manifest_row(group: ManifestGroup) -> ManifestRow:
    return ManifestRow(
        path=group.path,
        added_snapshot_id=group.added_snapshot_id,
        added_snapshot_timestamp=group.added_snapshot_timestamp,
        snapshot_ids=group.snapshot_ids,
        snapshot_first_row_ids=group.snapshot_first_row_ids,
    )
