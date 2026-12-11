from dataclasses import dataclass
from typing import Any, Optional

import arrow

from backends.duckdb.duckdb_utils import cutoff_micros, format_epoch_millis
from backends.ports.snapshots_port import SnapshotLookup, SnapshotMapRow, SnapshotRow, SnapshotsPort
from backends.pyiceberg.pyiceberg_metadata_log import PyIcebergMetadataLog
from backends.pyiceberg.pyiceberg_values import json_field_text, optional_int

OPERATION_KEY = "operation"


@dataclass(frozen=True)
class SnapshotEntry:
    snapshot_id: Optional[int]
    parent_id: Optional[int]
    timestamp_ms: Optional[int]
    manifest_list: Optional[str]
    operation: Optional[str]
    summary: Optional[dict[str, str]]


class PyIcebergSnapshots(PyIcebergMetadataLog, SnapshotsPort):
    def list_snapshots(self, table_name: str, start_cutoff: arrow.Arrow, end_cutoff: arrow.Arrow, max_rows: int) -> list[SnapshotRow]:
        start_us = cutoff_micros(start_cutoff)
        end_us = cutoff_micros(end_cutoff)
        snapshots = [
            snapshot
            for snapshot in self._snapshot_entries(table_name)
            if snapshot.timestamp_ms is not None and start_us <= snapshot.timestamp_ms * 1000 <= end_us
        ]
        snapshots.sort(key=_timestamp_key, reverse=True)

        return [
            SnapshotRow(
                manifest_list=snapshot.manifest_list,
                snapshot_id=snapshot.snapshot_id,
                committed_at=format_epoch_millis(snapshot.timestamp_ms),
                parent_id=snapshot.parent_id,
                operation=snapshot.operation,
                summary=snapshot.summary,
            )
            for snapshot in snapshots[:max_rows]
        ]

    def find_snapshot(self, table_name: str, snapshot_id: int) -> Optional[SnapshotLookup]:
        snapshot = self._find_snapshot_entry(table_name, snapshot_id)
        if snapshot is None:
            return None

        return SnapshotLookup(committed_at=_committed_at(snapshot), parent_id=snapshot.parent_id)

    def find_manifest_list(self, table_name: str, snapshot_id: int) -> Optional[str]:
        snapshot = self._find_snapshot_entry(table_name, snapshot_id)

        return None if snapshot is None else snapshot.manifest_list

    def snapshot_exists(self, table_name: str, snapshot_id: int) -> bool:
        return self._find_snapshot_entry(table_name, snapshot_id) is not None

    def list_snapshot_map(self, table_name: str, before_snapshot_id: Optional[int], max_rows: int) -> list[SnapshotMapRow]:
        snapshots = self._snapshot_entries(table_name)
        if before_snapshot_id is not None:
            snapshots = _before(snapshots, before_snapshot_id)

        snapshots = [snapshot for snapshot in snapshots if snapshot.timestamp_ms is not None]
        snapshots.sort(key=_map_order_key, reverse=True)

        return [
            SnapshotMapRow(snapshot_timestamp=_committed_at(snapshot), snapshot_id=snapshot.snapshot_id, operation=snapshot.operation)
            for snapshot in snapshots[:max_rows]
        ]

    def _find_snapshot_entry(self, table_name: str, snapshot_id: int) -> Optional[SnapshotEntry]:
        found = None
        for snapshot in self._snapshot_entries(table_name):
            if snapshot.snapshot_id == snapshot_id:
                found = snapshot
                break

        return found

    def _snapshot_entries(self, table_name: str) -> list[SnapshotEntry]:
        snapshots = self._current_document(table_name).document.get("snapshots")
        if not isinstance(snapshots, list):
            return []

        return [_snapshot_entry(snapshot if isinstance(snapshot, dict) else {}) for snapshot in snapshots]


def _snapshot_entry(snapshot: dict[str, Any]) -> SnapshotEntry:
    summary = snapshot.get("summary")

    return SnapshotEntry(
        snapshot_id=optional_int(snapshot.get("snapshot-id")),
        parent_id=optional_int(snapshot.get("parent-snapshot-id")),
        timestamp_ms=optional_int(snapshot.get("timestamp-ms")),
        manifest_list=json_field_text(snapshot.get("manifest-list")),
        operation=json_field_text(summary.get(OPERATION_KEY)) if isinstance(summary, dict) else None,
        summary=_summary_map(summary),
    )


def _summary_map(summary: Any) -> Optional[dict[str, str]]:
    if not isinstance(summary, dict):
        return None

    return {key: value for key, value in summary.items() if key != OPERATION_KEY}


def _committed_at(snapshot: SnapshotEntry) -> Optional[str]:
    return None if snapshot.timestamp_ms is None else format_epoch_millis(snapshot.timestamp_ms)


def _timestamp_key(snapshot: SnapshotEntry) -> int:
    return snapshot.timestamp_ms


def _map_order_key(snapshot: SnapshotEntry) -> tuple[int, int]:
    return snapshot.timestamp_ms, snapshot.snapshot_id if snapshot.snapshot_id is not None else 0


def _before(snapshots: list[SnapshotEntry], before_snapshot_id: int) -> list[SnapshotEntry]:
    before_timestamps = [snapshot.timestamp_ms for snapshot in snapshots if snapshot.snapshot_id == before_snapshot_id]
    before_timestamps = [timestamp for timestamp in before_timestamps if timestamp is not None]
    selected = []
    for snapshot in snapshots:
        if snapshot.timestamp_ms is None or snapshot.snapshot_id is None:
            continue

        for before_timestamp in before_timestamps:
            if snapshot.timestamp_ms < before_timestamp or (snapshot.timestamp_ms == before_timestamp and snapshot.snapshot_id < before_snapshot_id):
                selected.append(snapshot)
                break

    return selected
