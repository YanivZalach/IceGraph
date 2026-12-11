from typing import Optional

import arrow

from backends.port_values import cutoff_micros
from backends.ports.snapshots_port import SnapshotLookup, SnapshotMapRow, SnapshotRow, SnapshotsPort
from backends.pyiceberg.pyiceberg_metadata_log import PyIcebergMetadataLog
from backends.pyiceberg.pyiceberg_snapshots_utils import SnapshotEntry, committed_at, snapshot_entries, snapshot_map_rows, snapshot_rows_in_range


class PyIcebergSnapshots(PyIcebergMetadataLog, SnapshotsPort):
    def list_snapshots(self, table_name: str, start_cutoff: arrow.Arrow, end_cutoff: arrow.Arrow, max_rows: int) -> list[SnapshotRow]:
        return snapshot_rows_in_range(self._snapshot_entries(table_name), cutoff_micros(start_cutoff), cutoff_micros(end_cutoff), max_rows)

    def find_snapshot(self, table_name: str, snapshot_id: int) -> Optional[SnapshotLookup]:
        snapshot = self._find_snapshot_entry(table_name, snapshot_id)
        if snapshot is None:
            return None

        return SnapshotLookup(committed_at=committed_at(snapshot), parent_id=snapshot.parent_id)

    def find_manifest_list(self, table_name: str, snapshot_id: int) -> Optional[str]:
        snapshot = self._find_snapshot_entry(table_name, snapshot_id)

        return None if snapshot is None else snapshot.manifest_list

    def snapshot_exists(self, table_name: str, snapshot_id: int) -> bool:
        return self._find_snapshot_entry(table_name, snapshot_id) is not None

    def list_snapshot_map(self, table_name: str, before_snapshot_id: Optional[int], max_rows: int) -> list[SnapshotMapRow]:
        return snapshot_map_rows(self._snapshot_entries(table_name), before_snapshot_id, max_rows)

    def _find_snapshot_entry(self, table_name: str, snapshot_id: int) -> Optional[SnapshotEntry]:
        found = None
        for snapshot in self._snapshot_entries(table_name):
            if snapshot.snapshot_id == snapshot_id:
                found = snapshot
                break

        return found

    def _snapshot_entries(self, table_name: str) -> list[SnapshotEntry]:
        return snapshot_entries(self._current_document(table_name).document.get("snapshots"))
