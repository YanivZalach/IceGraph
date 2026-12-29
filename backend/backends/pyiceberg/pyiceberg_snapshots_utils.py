from typing import Any, Optional

from backends.port_values import format_epoch_millis
from backends.ports.snapshots_port import SnapshotMapRow, SnapshotRow
from backends.pyiceberg.pyiceberg_values import json_field_text, optional_int
from base_classes.model import FrozenIceGraphModel

OPERATION_KEY = "operation"


class SnapshotEntry(FrozenIceGraphModel):
    snapshot_id: Optional[int]
    parent_id: Optional[int]
    timestamp_ms: Optional[int]
    manifest_list: Optional[str]
    operation: Optional[str]
    summary: Optional[dict[str, Any]]


def snapshot_entries(snapshots: Any) -> list[SnapshotEntry]:
    if not isinstance(snapshots, list):
        return []

    return [_snapshot_entry(snapshot if isinstance(snapshot, dict) else {}) for snapshot in snapshots]


def snapshot_rows_in_range(snapshots: list[SnapshotEntry], start_us: int, end_us: int, max_rows: int) -> list[SnapshotRow]:
    in_range = [snapshot for snapshot in snapshots if snapshot.timestamp_ms is not None and start_us <= snapshot.timestamp_ms * 1000 <= end_us]
    in_range.sort(key=_timestamp_key, reverse=True)

    return [
        SnapshotRow(
            manifest_list=snapshot.manifest_list,
            snapshot_id=snapshot.snapshot_id,
            committed_at=format_epoch_millis(snapshot.timestamp_ms),
            parent_id=snapshot.parent_id,
            operation=snapshot.operation,
            summary=snapshot.summary,
        )
        for snapshot in in_range[:max_rows]
    ]


def snapshot_map_rows(snapshots: list[SnapshotEntry], before_snapshot_id: Optional[int], max_rows: int) -> list[SnapshotMapRow]:
    if before_snapshot_id is not None:
        snapshots = _snapshots_before(snapshots, before_snapshot_id)

    snapshots = [snapshot for snapshot in snapshots if snapshot.timestamp_ms is not None]
    snapshots.sort(key=_map_order_key, reverse=True)

    return [
        SnapshotMapRow(snapshot_timestamp=committed_at(snapshot), snapshot_id=snapshot.snapshot_id, operation=snapshot.operation)
        for snapshot in snapshots[:max_rows]
    ]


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


def committed_at(snapshot: SnapshotEntry) -> Optional[str]:
    return None if snapshot.timestamp_ms is None else format_epoch_millis(snapshot.timestamp_ms)


def _timestamp_key(snapshot: SnapshotEntry) -> int:
    return snapshot.timestamp_ms


def _map_order_key(snapshot: SnapshotEntry) -> tuple[int, int]:
    return snapshot.timestamp_ms, snapshot.snapshot_id if snapshot.snapshot_id is not None else 0


def _snapshots_before(snapshots: list[SnapshotEntry], before_snapshot_id: int) -> list[SnapshotEntry]:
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
