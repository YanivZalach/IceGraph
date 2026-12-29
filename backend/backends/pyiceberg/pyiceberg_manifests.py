from typing import Any, Optional

from backends.ports.manifests_port import ManifestsPort, ManifestsResult, SnapshotManifestList
from backends.pyiceberg.pyiceberg_backend_base import PyIcebergBackendBase
from backends.pyiceberg.pyiceberg_manifests_utils import errors_by_snapshot, newest_manifest_rows
from backends.pyiceberg.pyiceberg_values import read_avro_records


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
        snapshot_errors = errors_by_snapshot(snapshots, reads.errors)
        try:
            ignored_paths = self._ignored_manifest_paths(ignore_manifests_from)

        except Exception as error:
            return ManifestsResult(rows=[], snapshot_errors=snapshot_errors, batch_error=error)

        rows = newest_manifest_rows(snapshots, reads.values_by_path, ignored_paths, limit, snapshot_errors)

        return ManifestsResult(rows=rows, snapshot_errors=snapshot_errors)

    def _read_manifest_list_records(self, path: str) -> list[dict[str, Any]]:
        return read_avro_records(self._io(path).new_input(path)).records

    def _ignored_manifest_paths(self, ignore_manifests_from: Optional[str]) -> set[str]:
        if ignore_manifests_from is None:
            return set()

        return {record["manifest_path"] for record in self._read_manifest_list_records(ignore_manifests_from)}
