from abc import ABC, abstractmethod
from datetime import date
from decimal import Decimal
from typing import TYPE_CHECKING, Optional, TypedDict, Union

from pydantic import SkipValidation

from base_classes.model import FrozenIceGraphModel

if TYPE_CHECKING:
    from partition_files.partition_filter import PartitionFilter

PartitionValue = Union[int, str, bool, date, Decimal]


class FieldSummary(TypedDict):
    contains_null: Optional[bool]
    contains_nan: Optional[bool]
    lower_bound: Optional[bytearray]
    upper_bound: Optional[bytearray]


class ManifestListEntry(TypedDict):
    manifest_path: Optional[str]
    partition_spec_id: Optional[int]
    content: Optional[int]
    sequence_number: Optional[int]
    added_snapshot_id: Optional[int]
    first_row_id: Optional[int]
    added_files_count: Optional[int]
    existing_files_count: Optional[int]
    added_data_files_count: Optional[int]
    existing_data_files_count: Optional[int]
    partitions: Optional[list[FieldSummary]]


class SnapshotTimestamp(TypedDict):
    snapshot_id: Optional[int]
    timestamp_ms: Optional[int]


class MetricEntry(TypedDict):
    key: Optional[int]
    value: Union[int, bytearray, None]


class PartitionEntryRow(TypedDict):
    status: Optional[int]
    snapshot_id: Optional[int]
    content: Optional[int]
    file_path: Optional[str]
    file_format: Optional[str]
    record_count: Optional[int]
    file_size_in_bytes: Optional[int]
    sort_order_id: Optional[int]
    split_offsets: Optional[list[int]]
    equality_ids: Optional[list[int]]
    referenced_data_file: Optional[str]
    content_offset: Optional[int]
    content_size_in_bytes: Optional[int]
    column_sizes: Optional[list[MetricEntry]]
    value_counts: Optional[list[MetricEntry]]
    null_value_counts: Optional[list[MetricEntry]]
    nan_value_counts: Optional[list[MetricEntry]]
    lower_bounds: Optional[list[MetricEntry]]
    upper_bounds: Optional[list[MetricEntry]]
    key_metadata: Optional[str]
    partition_json: Optional[str]
    manifest_path: str
    partition_spec_id: int
    manifest_content: int
    manifest_added_snapshot_id: Optional[int]
    stored_first_row_id: Optional[int]
    row_id_offset: Optional[int]
    manifest_first_row_id: Optional[int]
    partition_match: str


class PartitionMetadataFile(FrozenIceGraphModel):
    metadata: dict[str, Optional[str]]
    snapshot: Optional[str]
    snapshot_timestamps: list[SnapshotTimestamp]


class PartitionFieldValue(FrozenIceGraphModel):
    spec_field_name: str
    value: PartitionValue


class PartitionManifestRead(FrozenIceGraphModel):
    manifest_path: str
    spec_id: int
    content: int
    added_snapshot_id: Optional[int]
    first_row_id: Optional[int]
    partition_match: str
    predicates: list[PartitionFieldValue]


class PartitionEntriesRead(FrozenIceGraphModel):
    rows: SkipValidation[list[PartitionEntryRow]]
    manifest_errors: dict[str, list[str]]


class PartitionFilesPort(ABC):
    @abstractmethod
    def read_partition_table_metadata(self, metadata_path: str, snapshot_id: Optional[int]) -> PartitionMetadataFile:
        pass

    @abstractmethod
    def read_manifest_list(self, manifest_list_path: str) -> list[ManifestListEntry]:
        pass

    @abstractmethod
    def read_partition_entries(self, table_name: str, manifests: list[PartitionManifestRead], limit: int) -> PartitionEntriesRead:
        pass

    @abstractmethod
    def build_partition_files_query(self, table_name: str, snapshot_id: int, partition_filter: "PartitionFilter") -> Optional[str]:
        pass
