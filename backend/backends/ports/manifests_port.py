from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Optional
from typing import Any, Optional, TypedDict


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


@dataclass(frozen=True)
class ManifestToRead:
    path: str
    added_snapshot_id: int
    added_snapshot_timestamp: Optional[str]
    has_row_id_assignments: bool


class PointingManifest(TypedDict):
    path: str
    status: int


class RowIdEntry(TypedDict):
    path: str
    stored_first_row_id: Optional[int]
    row_id_offset: Optional[int]


class DataFileRow(TypedDict):
    node_id: str
    referenced_data_file: Optional[str]
    content_offset: Optional[int]
    content_size_in_bytes: Optional[int]
    pointing_manifests: list[PointingManifest]
    row_id_entries: list[RowIdEntry]
    latest_snapshot_id: Optional[int]
    latest_snapshot_timestamp: Optional[str]
    earliest_snapshot_id: Optional[int]
    earliest_snapshot_timestamp: Optional[str]
    file_path: Optional[str]
    content: Optional[int]
    file_format: Optional[str]
    file_size_in_bytes: Optional[int]
    record_count: Optional[int]
    partition: Optional[dict[str, Any]]
    sort_order_id: Optional[int]
    split_offsets: Optional[list[int]]
    key_metadata: Optional[Any]
    equality_ids: Optional[Any]
    column_sizes: Optional[Any]
    value_counts: Optional[Any]
    null_value_counts: Optional[Any]
    nan_value_counts: Optional[Any]
    lower_bounds: Optional[Any]
    upper_bounds: Optional[Any]


@dataclass(frozen=True)
class DataFilesResult:
    rows: list[DataFileRow]
    manifest_errors: dict[str, list[str]] = field(default_factory=dict)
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

    @abstractmethod
    def read_data_files(
        self,
        table_name: str,
        manifests: list[ManifestToRead],
        limit: int,
    ) -> DataFilesResult:
        pass
