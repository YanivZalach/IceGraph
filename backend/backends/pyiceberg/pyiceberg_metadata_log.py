from typing import Any, Optional

from backends.pyiceberg.pyiceberg_backend_base import PyIcebergBackendBase
from backends.pyiceberg.pyiceberg_values import optional_int
from base_classes.model import FrozenIceGraphModel


class MetadataLogEntry(FrozenIceGraphModel):
    file: str
    timestamp_ms: int
    latest_snapshot_id: Optional[int]


class SnapshotLogPoint(FrozenIceGraphModel):
    snapshot_id: Optional[int]
    timestamp_ms: int
    position: int


class PyIcebergMetadataLog(PyIcebergBackendBase):
    def _metadata_log_entries(self, table_name: str) -> list[MetadataLogEntry]:
        current = self._current_document(table_name)
        document = current.document
        logged = [(entry.get("metadata-file"), optional_int(entry.get("timestamp-ms"))) for entry in _dict_entries(document.get("metadata-log"))]
        logged.append((current.file, optional_int(document.get("last-updated-ms"))))
        snapshot_log = _snapshot_log_points(document.get("snapshot-log"))

        return [
            MetadataLogEntry(file=file, timestamp_ms=timestamp_ms, latest_snapshot_id=_latest_snapshot_id(snapshot_log, timestamp_ms))
            for file, timestamp_ms in logged
            if file is not None and timestamp_ms is not None
        ]


def _dict_entries(entries: Any) -> list[dict[str, Any]]:
    if not isinstance(entries, list):
        return []

    return [entry for entry in entries if isinstance(entry, dict)]


def _snapshot_log_points(entries: Any) -> list[SnapshotLogPoint]:
    points = []
    for position, entry in enumerate(_dict_entries(entries)):
        timestamp_ms = optional_int(entry.get("timestamp-ms"))
        if timestamp_ms is not None:
            points.append(SnapshotLogPoint(snapshot_id=optional_int(entry.get("snapshot-id")), timestamp_ms=timestamp_ms, position=position))

    return points


def _point_order_key(point: SnapshotLogPoint) -> tuple[int, int]:
    return point.timestamp_ms, point.position


def _latest_snapshot_id(snapshot_log: list[SnapshotLogPoint], timestamp_ms: int) -> Optional[int]:
    candidates = [point for point in snapshot_log if point.timestamp_ms <= timestamp_ms]
    if not candidates:
        return None

    return max(candidates, key=_point_order_key).snapshot_id
