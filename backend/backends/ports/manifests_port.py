from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Optional, TypedDict


@dataclass(frozen=True)
class SnapshotManifestList:
    snapshot_id: int
    timestamp: Optional[str]
    manifest_list_path: str


class SnapshotFirstRowId(TypedDict):
    snapshot_id: int
    first_row_id: int


class ManifestRow(TypedDict):
    path: str
    added_snapshot_id: int
    added_snapshot_timestamp: Optional[str]
    snapshot_ids: list[int]
    snapshot_first_row_ids: list[SnapshotFirstRowId]


@dataclass(frozen=True)
class ManifestsResult:
    rows: list[ManifestRow]
    snapshot_errors: dict[int, list[str]] = field(default_factory=dict)
    batch_error: Optional[Exception] = None


class ManifestsPort(ABC):
    @abstractmethod
    def read_manifests(
        self,
        table_name: str,
        snapshots: list[SnapshotManifestList],
        ignore_manifests_from: Optional[str],
        limit: int,
    ) -> ManifestsResult:
        pass
