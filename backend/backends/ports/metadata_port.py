from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Optional

from arrow import Arrow


@dataclass(frozen=True)
class CurrentMetadataLogEntry:
    file: str
    timestamp_ms: int
    snapshot_id: Optional[int]


@dataclass(frozen=True)
class CurrentMetadataFields:
    file: str
    last_updated_ms: Optional[int]
    metadata_log: Optional[list[dict[str, Any]]]
    snapshots: Optional[list[dict[str, Any]]]
    snapshot_log: Optional[list[dict[str, Any]]]
    refs: Optional[dict[str, dict[str, Any]]]


@dataclass(frozen=True)
class MetadataLogListing:
    file: str
    timestamp: str


@dataclass(frozen=True)
class MetadataFilesRead:
    rows: list[dict[str, Any]]
    errors: dict[str, str]


@dataclass(frozen=True)
class SnapshotRowLineageEntry:
    snapshot_id: Optional[int]
    first_row_id: Optional[int]
    added_rows: Optional[int]


@dataclass(frozen=True)
class TableMetadataRead:
    metadata: dict[str, Optional[str]]
    current_snapshot: Optional[str]
    snapshot_row_lineage: list[SnapshotRowLineageEntry]


class MetadataPort(ABC):
    @abstractmethod
    def verify_iceberg_table(self, table_name: str) -> None:
        pass

    @abstractmethod
    def find_current_metadata_log_entry(self, table_name: str) -> Optional[CurrentMetadataLogEntry]:
        pass

    @abstractmethod
    def read_current_metadata_fields(self, table_name: str, metadata_file: str) -> CurrentMetadataFields:
        pass

    @abstractmethod
    def list_metadata_log_files(self, table_name: str, start_cutoff: Arrow, end_cutoff: Arrow, limit: int) -> list[MetadataLogListing]:
        pass

    @abstractmethod
    def read_metadata_files(self, table_name: str, timestamp_by_file: dict[str, str]) -> MetadataFilesRead:
        pass

    @abstractmethod
    def read_table_metadata(self, table_name: str, metadata_path: str) -> TableMetadataRead:
        pass
