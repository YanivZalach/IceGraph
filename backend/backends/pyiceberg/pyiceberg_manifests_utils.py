from typing import Any, Optional

from pydantic import Field

from backends.ports.manifests_port import ManifestRow, SnapshotManifestList
from base_classes.model import IceGraphModel, ModelDataError
from icegraph_logger import logger


class ManifestGroup(IceGraphModel):
    path: str
    added_snapshot_id: Optional[int]
    added_snapshot_timestamp: Optional[str]
    snapshot_ids: list[int] = Field(default_factory=list)
    snapshot_first_row_ids: list[dict[str, int]] = Field(default_factory=list)


def errors_by_snapshot(snapshots: list[SnapshotManifestList], file_errors: dict[str, str]) -> dict[int, list[str]]:
    snapshot_errors: dict[int, list[str]] = {}
    for snapshot in snapshots:
        if snapshot.manifest_list_path in file_errors:
            snapshot_errors.setdefault(snapshot.snapshot_id, []).append(file_errors[snapshot.manifest_list_path])

    return snapshot_errors


def newest_manifest_rows(
    snapshots: list[SnapshotManifestList],
    records_by_list_path: dict[str, list[dict[str, Any]]],
    ignored_paths: set[str],
    limit: int,
    snapshot_errors: dict[int, list[str]],
) -> list[ManifestRow]:
    groups = _group_manifests(snapshots, records_by_list_path, ignored_paths, snapshot_errors)
    groups.sort(key=_path_key)
    groups.sort(key=_timestamp_key, reverse=True)

    return [_manifest_row(group) for group in groups[:limit]]


def _group_manifests(
    snapshots: list[SnapshotManifestList],
    records_by_list_path: dict[str, list[dict[str, Any]]],
    ignored_paths: set[str],
    snapshot_errors: dict[int, list[str]],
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
                try:
                    groups[key] = ManifestGroup(
                        path=path, added_snapshot_id=added_snapshot_id, added_snapshot_timestamp=timestamps.get(added_snapshot_id)
                    )

                except ModelDataError as error:
                    message = f"Skipped manifest {path}: {error}"
                    logger.error(message)
                    snapshot_errors.setdefault(snapshot.snapshot_id, []).append(message)
                    continue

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
