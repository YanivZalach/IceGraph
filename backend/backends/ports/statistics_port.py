from abc import ABC, abstractmethod
from typing import Any, Optional, TypedDict

from pydantic import Field, SkipValidation

from base_classes.model import FrozenIceGraphModel


class PartitionStatisticsSource(FrozenIceGraphModel):
    file_path: str
    file_format: str


class PartitionStatisticsRow(TypedDict, total=False):
    file_path: str
    summary: dict[str, Any]
    sampled_partitions: Optional[list[dict[str, Any]]]


class PartitionStatisticsReadResult(FrozenIceGraphModel):
    rows: SkipValidation[list[PartitionStatisticsRow]]
    file_errors: dict[str, str] = Field(default_factory=dict)
    batch_error: Optional[str] = None


class StatisticsPort(ABC):
    @abstractmethod
    def find_metadata_file_before_range(self, table_name: str, oldest_collected_file: str) -> Optional[str]:
        pass

    @abstractmethod
    def read_statistics_paths(self, metadata_file: str, statistics_column: str) -> list[dict[str, Any]]:
        pass

    @abstractmethod
    def read_table_statistics_entries(self, metadata_file_to_added_paths: dict[str, set[str]]) -> dict[str, list[dict[str, Any]]]:
        pass

    @abstractmethod
    def read_partition_statistics(
        self,
        table_name: str,
        sources: list[PartitionStatisticsSource],
        include_samples: bool,
        max_sample_rows: int,
    ) -> PartitionStatisticsReadResult:
        pass
