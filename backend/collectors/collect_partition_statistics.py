from pathlib import PurePosixPath
from typing import Any, Dict, List, Optional

from backends.ports.statistics_port import PartitionStatisticsRow, PartitionStatisticsSource
from base_classes.base_file import BaseFile
from base_classes.model import ModelDataError
from base_classes.utils import format_byte_count
from collectors.collect_metadata import MetadataFileRecord
from collectors.statistics_collector import HiddenStatisticsMetadata, StatisticsCollector
from collectors.utils import format_partition
from constants import PARTITION_STATISTICS_FILE_NOT_READ_WARNING, PARTITION_STATISTICS_READ_LIMIT_WARNING, FileType
from env import Env
from icegraph_logger import logger

JSON_SAFE_VALUE_TYPES = (bool, int, float, str)
PARTITION_STATISTICS_FILE_FORMATS = {"parquet", "orc", "avro"}
DEFAULT_PARTITION_STATISTICS_FILE_FORMAT = "parquet"
BYTE_COUNT_SUFFIX = "_in_bytes"


class PartitionStatisticsFileRecord(BaseFile):
    snapshot_id: Optional[int]
    file_size_in_bytes: str
    partitions_count: Optional[int]
    partitions_with_deletes: Optional[int]
    partition_distribution: Dict[str, Any]
    sampled_partitions: List[Dict[str, Any]]
    hidden_statistics_data: HiddenStatisticsMetadata


class CollectPartitionStatistics(StatisticsCollector):
    STATISTICS_COLUMN = "partition-statistics"
    STATISTICS_KEY = "partition_statistics"
    STATISTICS_NAME = "Partition statistics"

    def _get_pointed_statistics(self, metadata_file: MetadataFileRecord) -> Optional[List[dict]]:
        return metadata_file.pointed_partition_statistics_files

    def _collect_statistics_files(self, metadata_file_to_added_entries: Dict[str, List[dict]]) -> None:
        statistics_files = self._build_statistics_files(metadata_file_to_added_entries)
        files_to_read = dict(list(statistics_files.items())[: Env.MAX_PARTITION_STATISTICS_FILES_TO_READ])
        if files_to_read:
            self._collect_partition_summaries(files_to_read)
        self._warn_unread_files([statistics_file for path, statistics_file in statistics_files.items() if path not in files_to_read])

    def _warn_unread_files(self, unread_files: List[PartitionStatisticsFileRecord]) -> None:
        if not unread_files:
            return

        for statistics_file in unread_files:
            statistics_file.warnings.append(
                PARTITION_STATISTICS_FILE_NOT_READ_WARNING.format(max_partition_statistics_files_to_read=Env.MAX_PARTITION_STATISTICS_FILES_TO_READ)
            )

        self._warnings[f"{self.STATISTICS_KEY}_read_limit"] = [
            PARTITION_STATISTICS_READ_LIMIT_WARNING.format(
                skipped_files_count=len(unread_files),
                total_files_count=len(self._statistics_files),
                max_partition_statistics_files_to_read=Env.MAX_PARTITION_STATISTICS_FILES_TO_READ,
            )
        ]

    def collect_file(self, metadata_path: str, entry: dict, include_samples: bool = True) -> PartitionStatisticsFileRecord:
        statistics_file = self._parse_statistics_entry(metadata_path, entry)
        self._collect_partition_summaries({statistics_file.file_path: statistics_file}, include_samples)

        return statistics_file

    def _build_statistics_files(self, metadata_file_to_added_entries: Dict[str, List[dict]]) -> Dict[str, PartitionStatisticsFileRecord]:
        statistics_files = {}
        for metadata_file in self._metadata_files:
            for entry in metadata_file_to_added_entries.get(metadata_file.file_path, []):
                try:
                    statistics_file = self._parse_statistics_entry(metadata_file.file_path, entry)

                except ModelDataError as error:
                    message = f"Failed to read partition statistics entry {entry['statistics-path']}: {error}"
                    logger.error(f"[{self._table_name}] {message} in {metadata_file.file_path}")
                    metadata_file.errors.append(message)
                    continue

                statistics_files[statistics_file.file_path] = statistics_file
                self._statistics_files.append(statistics_file)

        return statistics_files

    @staticmethod
    def _parse_statistics_entry(metadata_path: str, entry: dict) -> PartitionStatisticsFileRecord:
        return PartitionStatisticsFileRecord(
            type=FileType.PARTITION_STATISTICS,
            file_path=entry["statistics-path"],
            child_files=[],
            snapshot_id=entry["snapshot-id"],
            file_size_in_bytes=str(entry["file-size-in-bytes"]),
            partitions_count=None,
            partitions_with_deletes=None,
            partition_distribution={},
            sampled_partitions=[],
            hidden_statistics_data=HiddenStatisticsMetadata(added_by_metadata_file=metadata_path),
        )

    def _collect_partition_summaries(self, statistics_files: Dict[str, PartitionStatisticsFileRecord], include_samples: bool = True) -> None:
        sources = [
            PartitionStatisticsSource(file_path=statistics_file.file_path, file_format=self._file_format(statistics_file.file_path))
            for statistics_file in statistics_files.values()
        ]
        result = self._backend.read_partition_statistics(self._table_name, sources, include_samples, Env.MAX_PARTITION_STATISTICS_ROWS)
        for file_path, error in result.file_errors.items():
            statistics_files[file_path].errors.append(error)

        if result.batch_error is not None:
            for statistics_file in statistics_files.values():
                if not statistics_file.errors:
                    statistics_file.errors.append(result.batch_error)

            return

        for statistics_row in result.rows:
            self._fill_statistics_file(statistics_files[statistics_row["file_path"]], statistics_row)

    def _fill_statistics_file(self, statistics_file: PartitionStatisticsFileRecord, statistics_row: PartitionStatisticsRow) -> None:
        try:
            statistics_file.partitions_count = int(statistics_row["summary"]["partitions_count"])
            statistics_file.partitions_with_deletes = statistics_row["summary"]["partitions_with_deletes"]
            statistics_file.partition_distribution = {
                metric: self._parse_distribution_metric(metric, value)
                for metric, value in (statistics_row["summary"]["partition_distribution"] or {}).items()
                if value is not None
            }
            sampled_partitions = sorted(
                statistics_row.get("sampled_partitions", []),
                key=lambda partition: partition["last_updated_at"] if partition.get("last_updated_at") is not None else float("-inf"),
                reverse=True,
            )
            statistics_file.sampled_partitions = [self._parse_partition_row(partition) for partition in sampled_partitions]

        except Exception as e:
            logger.error(f"[{self._table_name}] Partition statistics file parse error for {statistics_file.file_path}", exc_info=True)
            statistics_file.errors.append(str(e))

    @staticmethod
    def _parse_distribution_metric(metric: str, distribution: Dict[str, Any]) -> Dict[str, Any]:
        if not metric.endswith(BYTE_COUNT_SUFFIX):
            return distribution

        return {statistic: format_byte_count(value) for statistic, value in distribution.items()}

    @staticmethod
    def _file_format(file_path: str) -> str:
        file_format = PurePosixPath(file_path).suffix.lstrip(".").lower()
        if file_format not in PARTITION_STATISTICS_FILE_FORMATS:
            return DEFAULT_PARTITION_STATISTICS_FILE_FORMAT

        return file_format

    @staticmethod
    def _parse_partition_row(row: dict) -> Dict[str, Any]:
        return {column: CollectPartitionStatistics._parse_partition_value(column, value) for column, value in row.items()}

    @staticmethod
    def _parse_partition_value(column: str, value: Any) -> Any:
        if column == "partition":
            return format_partition(value)

        if column.endswith(BYTE_COUNT_SUFFIX):
            return format_byte_count(value)

        return value if value is None or isinstance(value, JSON_SAFE_VALUE_TYPES) else str(value)
