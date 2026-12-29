from abc import ABC, abstractmethod
from typing import Optional, TypedDict

import arrow

from base_classes.model import FrozenIceGraphModel


class SnapshotRow(TypedDict):
    manifest_list: Optional[str]
    snapshot_id: int
    committed_at: str
    parent_id: Optional[int]
    operation: Optional[str]
    summary: Optional[dict[str, str]]


class SnapshotMapRow(TypedDict):
    snapshot_timestamp: str
    snapshot_id: int
    operation: Optional[str]


class SnapshotLookup(FrozenIceGraphModel):
    committed_at: str
    parent_id: Optional[int]


class SnapshotsPort(ABC):
    @abstractmethod
    def list_snapshots(self, table_name: str, start_cutoff: arrow.Arrow, end_cutoff: arrow.Arrow, max_rows: int) -> list[SnapshotRow]:
        pass

    @abstractmethod
    def find_snapshot(self, table_name: str, snapshot_id: int) -> Optional[SnapshotLookup]:
        pass

    @abstractmethod
    def find_manifest_list(self, table_name: str, snapshot_id: int) -> Optional[str]:
        pass

    @abstractmethod
    def snapshot_exists(self, table_name: str, snapshot_id: int) -> bool:
        pass

    @abstractmethod
    def list_snapshot_map(self, table_name: str, before_snapshot_id: Optional[int], max_rows: int) -> list[SnapshotMapRow]:
        pass
