from typing import Optional

import duckdb

from backends.duckdb.duckdb_backend_base import DuckDbBackendBase
from backends.duckdb.duckdb_manifests_sql import JSON_FIRST_ROW_ID, PLAIN_FIRST_ROW_ID, build_manifests_sql
from backends.duckdb.duckdb_utils import avro_probe_sql
from backends.ports.manifests_port import ManifestRow, ManifestsPort, ManifestsResult, SnapshotManifestList


class DuckDbManifests(DuckDbBackendBase, ManifestsPort):
    def read_manifests(
        self,
        table_name: str,
        snapshots: list[SnapshotManifestList],
        ignore_manifests_from: Optional[str],
        limit: int,
    ) -> ManifestsResult:
        list_paths = list(dict.fromkeys(snapshot.manifest_list_path for snapshot in snapshots))
        try:
            rows = self._query_manifests(snapshots, list_paths, ignore_manifests_from, limit)

        except Exception:
            return self._read_readable_manifests(table_name, snapshots, list_paths, ignore_manifests_from, limit)

        return ManifestsResult(rows=[_manifest_row(row) for row in rows])

    def _read_readable_manifests(
        self,
        table_name: str,
        snapshots: list[SnapshotManifestList],
        list_paths: list[str],
        ignore_manifests_from: Optional[str],
        limit: int,
    ) -> ManifestsResult:
        probe = self._probe_files(table_name, list_paths, avro_probe_sql)
        snapshot_errors = _snapshot_errors(snapshots, probe.errors)
        try:
            rows = self._query_manifests(snapshots, probe.readable_paths, ignore_manifests_from, limit)

        except Exception as error:
            return ManifestsResult(rows=[], snapshot_errors=snapshot_errors, batch_error=error)

        return ManifestsResult(rows=[_manifest_row(row) for row in rows], snapshot_errors=snapshot_errors)

    def _query_manifests(
        self,
        snapshots: list[SnapshotManifestList],
        readable_paths: list[str],
        ignore_manifests_from: Optional[str],
        limit: int,
    ) -> list[dict]:
        if not readable_paths:
            if ignore_manifests_from is not None:
                self._query(avro_probe_sql(ignore_manifests_from))

            return []

        try:
            return self._query(build_manifests_sql(snapshots, readable_paths, ignore_manifests_from, limit, PLAIN_FIRST_ROW_ID))

        except duckdb.BinderException:
            return self._query(build_manifests_sql(snapshots, readable_paths, ignore_manifests_from, limit, JSON_FIRST_ROW_ID))


def _snapshot_errors(snapshots: list[SnapshotManifestList], file_errors: dict[str, str]) -> dict[int, list[str]]:
    snapshot_errors: dict[int, list[str]] = {}
    for snapshot in snapshots:
        if snapshot.manifest_list_path in file_errors:
            snapshot_errors.setdefault(snapshot.snapshot_id, []).append(file_errors[snapshot.manifest_list_path])

    return snapshot_errors


def _manifest_row(row: dict) -> ManifestRow:
    return ManifestRow(
        path=row["path"],
        added_snapshot_id=row["added_snapshot_id"],
        added_snapshot_timestamp=row["added_snapshot_timestamp"],
        snapshot_ids=list(row["snapshot_ids"]),
        snapshot_first_row_ids=list(row["snapshot_first_row_ids"] or []),
    )
