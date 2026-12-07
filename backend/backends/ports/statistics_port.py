from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, TypedDict


@dataclass(frozen=True)
class PartitionStatisticsSource:
    file_path: str
    file_format: str


class PartitionStatisticsRow(TypedDict, total=False):
    file_path: str
    summary: Dict[str, Any]
    sampled_partitions: Optional[List[Dict[str, Any]]]


@dataclass
class PartitionStatisticsReadResult:
    rows: List[PartitionStatisticsRow] = field(default_factory=list)
    file_errors: Dict[str, str] = field(default_factory=dict)
    batch_error: Optional[str] = None


class StatisticsPort(ABC):
    @abstractmethod
    def find_metadata_file_before_range(self, table_name: str, oldest_collected_file: str) -> Optional[str]:
        pass

    @abstractmethod
    def read_statistics_paths(self, metadata_file: str, statistics_column: str) -> List[Dict[str, Any]]:
        pass

    @abstractmethod
    def read_table_statistics_entries(self, metadata_file_to_added_paths: Dict[str, Set[str]]) -> Dict[str, List[Dict[str, Any]]]:
        pass

    @abstractmethod
    def read_partition_statistics(
        self,
        table_name: str,
        sources: List[PartitionStatisticsSource],
        include_samples: bool,
        max_sample_rows: int,
    ) -> PartitionStatisticsReadResult:
        pass
