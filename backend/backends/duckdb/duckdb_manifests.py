from typing import Optional

import duckdb

from backends.duckdb.duckdb_backend_base import DuckDbBackendBase
from backends.duckdb.duckdb_manifests_sql import JSON_FIRST_ROW_ID, PLAIN_FIRST_ROW_ID, build_manifests_sql
from backends.duckdb.duckdb_utils import sql_string_list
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
        snapshot_errors: dict[int, list[str]] = {}
        readable_paths = list_paths

        try:
            rows = self._query_manifests(snapshots, readable_paths, ignore_manifests_from, limit)

        except Exception:
            probe = self._probe_files(table_name, list_paths, lambda path: f"SELECT 1 FROM read_avro({sql_string_list([path])}) LIMIT 0")
            readable_paths = probe.readable_paths
            for snapshot in snapshots:
                if snapshot.manifest_list_path in probe.errors:
                    snapshot_errors.setdefault(snapshot.snapshot_id, []).append(probe.errors[snapshot.manifest_list_path])

            try:
                rows = self._query_manifests(snapshots, readable_paths, ignore_manifests_from, limit)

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
                self._query(f"SELECT 1 FROM read_avro({sql_string_list([ignore_manifests_from])}) LIMIT 0")

            return []

        readable_set = set(readable_paths)
        readable = [snapshot for snapshot in snapshots if snapshot.manifest_list_path in readable_set]
        try:
            return self._query(build_manifests_sql(snapshots, readable, readable_paths, ignore_manifests_from, limit, PLAIN_FIRST_ROW_ID))

        except duckdb.BinderException:
            return self._query(build_manifests_sql(snapshots, readable, readable_paths, ignore_manifests_from, limit, JSON_FIRST_ROW_ID))


def _manifest_row(row: dict) -> ManifestRow:
    return ManifestRow(
        path=row["path"],
        added_snapshot_id=row["added_snapshot_id"],
        added_snapshot_timestamp=row["added_snapshot_timestamp"],
        snapshot_ids=list(row["snapshot_ids"]),
        snapshot_first_row_ids=list(row["snapshot_first_row_ids"] or []),
    )
