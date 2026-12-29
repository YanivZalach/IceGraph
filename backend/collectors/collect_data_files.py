from typing import Any, Dict, List, Optional, Union

from backends.ports.data_files_port import DataFileRow, ManifestToRead, PointingManifest
from base_classes.base_file import BaseFile, HiddenFile
from base_classes.model import IceGraphModel, ModelDataError
from collectors.collect_manifests import ManifestRecord
from collectors.collector import Collector, FilesCollection
from collectors.row_lineage import RowIdAssignment, build_row_id_fields
from constants import DATA_FILES_CUTOFF_UNKNOWN_WARNING, DATA_FILES_CUTOFF_WARNING, FileType
from env import Env
from collectors.utils import FormattedPartitionValue, format_partition, report_skipped_record
from base_classes.utils import format_byte_count, timed
from iceberg_ports.readable_metrics import RawFileMetrics

MISSING_RECORD_COUNT_ROW_ID_ERROR = "Inherited row ids are unavailable because a data file in this manifest has no record count."


class HiddenDataFileMetadata(HiddenFile):
    pointing_manifests: list[PointingManifest]
    raw_metrics: RawFileMetrics


class DataFileRecord(BaseFile):
    format: Optional[str]
    file_size_in_bytes: str
    row_count: int
    first_row_id: Optional[int]
    first_row_id_by_snapshot: Optional[Dict[str, int]]
    referenced_data_file: Optional[str]
    content_offset: Optional[int]
    content_size_in_bytes: Optional[str]
    partition: List[FormattedPartitionValue]
    earliest_appearing_snapshot_id: Optional[int]
    earliest_appearing_snapshot_timestamp: Optional[str]
    sort_order_id: Optional[int]
    split_offsets: List[int]
    key_metadata: Union[str, bytearray, None]
    equality_ids: Union[str, List[int], None]
    readable_metrics: Dict[str, Any]
    hidden_data_file_metadata: HiddenDataFileMetadata


class DataFilesCutoff(IceGraphModel):
    snapshot_id: Optional[int]
    snapshot_timestamp: Optional[str]


class CollectDataFiles(Collector):
    def __init__(
        self,
        full_table_name: str,
        manifests: List[ManifestRecord],
    ):
        super().__init__(full_table_name)
        self._manifests = manifests
        self._row_id_assignments_by_manifest = {manifest.file_path: manifest.hidden_manifest_data.row_id_assignments for manifest in manifests}

        self._data_files: List[DataFileRecord] = []
        self._errors: Dict[str, List[str]] = {}
        self._manifests_missing_record_count: set[str] = set()

    @timed
    def collect(self) -> FilesCollection:
        result = self._backend.read_data_files(
            self._table_name,
            [
                ManifestToRead(
                    path=manifest.file_path,
                    added_snapshot_id=manifest.added_snapshot_id,
                    added_snapshot_timestamp=manifest.added_snapshot_timestamp,
                    has_row_id_assignments=bool(manifest.hidden_manifest_data.row_id_assignments),
                )
                for manifest in self._manifests
            ],
            Env.MAX_DATA_FILES_TO_COLLECT + 1,
        )
        for manifest in self._manifests:
            manifest.errors.extend(result.manifest_errors.get(manifest.file_path, []))

        if result.batch_error is not None:
            raise result.batch_error

        newest_data_files_rows = result.rows
        self._manifests_missing_record_count = {
            entry["path"]
            for row in newest_data_files_rows
            if row["record_count"] is None
            for entry in row["row_id_entries"]
            if entry["row_id_offset"] is not None
        }
        for manifest in self._manifests:
            if manifest.file_path in self._manifests_missing_record_count:
                manifest.errors.append(MISSING_RECORD_COUNT_ROW_ID_ERROR)

        cutoff = self._find_cutoff(newest_data_files_rows)
        if cutoff is None:
            self._data_files = self._process_data_file_rows(newest_data_files_rows)

            return FilesCollection(files=self._data_files, errors=self._errors)

        included_rows = [data_file_row for data_file_row in newest_data_files_rows if self._is_newer_than_cutoff(data_file_row, cutoff)]
        self._data_files = self._process_data_file_rows(included_rows)

        warnings = {"data_files_cutoff": [self._build_cutoff_warning(cutoff)]}
        return FilesCollection(files=self._data_files, errors=self._errors, warnings=warnings, data_files_cutoff_reached=True)

    def _process_data_file_rows(self, data_file_rows: List[DataFileRow]) -> List[DataFileRecord]:
        data_files = []
        for data_file_row in data_file_rows:
            try:
                data_files.append(self._process_data_file_row(data_file_row))

            except ModelDataError as error:
                paths = {entry["path"] for entry in data_file_row["pointing_manifests"]}
                pointing_manifests = [manifest for manifest in self._manifests if manifest.file_path in paths]
                report_skipped_record(pointing_manifests, self._errors, f"data file {data_file_row['node_id']}", error)

        return data_files

    def _process_data_file_row(self, data_file_dict: DataFileRow) -> DataFileRecord:
        row_id_fields = build_row_id_fields(self._build_row_id_assignments(data_file_dict["row_id_entries"]))

        return DataFileRecord(
            type=self._detect_file_type(data_file_dict["content"], data_file_dict["content_offset"]),
            node_id=data_file_dict["node_id"],
            virtual_read=True,
            file_path=data_file_dict["file_path"],
            format=data_file_dict["file_format"],
            file_size_in_bytes=str(data_file_dict["file_size_in_bytes"]),
            row_count=data_file_dict["record_count"],
            first_row_id=row_id_fields.first_row_id,
            first_row_id_by_snapshot=row_id_fields.first_row_id_by_snapshot,
            referenced_data_file=data_file_dict["referenced_data_file"],
            content_offset=data_file_dict["content_offset"],
            content_size_in_bytes=format_byte_count(data_file_dict["content_size_in_bytes"]),
            partition=format_partition(data_file_dict["partition"]),
            earliest_appearing_snapshot_id=data_file_dict["earliest_snapshot_id"],
            earliest_appearing_snapshot_timestamp=data_file_dict["earliest_snapshot_timestamp"],
            sort_order_id=data_file_dict["sort_order_id"],
            split_offsets=data_file_dict["split_offsets"] or [],
            key_metadata=data_file_dict["key_metadata"],
            equality_ids=data_file_dict["equality_ids"],
            readable_metrics={},
            child_files=[],
            hidden_data_file_metadata=HiddenDataFileMetadata(
                pointing_manifests=data_file_dict["pointing_manifests"],
                raw_metrics=RawFileMetrics(
                    column_sizes=data_file_dict["column_sizes"],
                    value_counts=data_file_dict["value_counts"],
                    null_value_counts=data_file_dict["null_value_counts"],
                    nan_value_counts=data_file_dict["nan_value_counts"],
                    lower_bounds=data_file_dict["lower_bounds"],
                    upper_bounds=data_file_dict["upper_bounds"],
                ),
            ),
        )

    def _build_row_id_assignments(self, row_id_entries: List[Dict[str, Any]]) -> List[RowIdAssignment]:
        assignments = []
        for entry in row_id_entries:
            if entry["stored_first_row_id"] is None and entry["path"] in self._manifests_missing_record_count:
                continue

            for manifest_assignment in self._row_id_assignments_by_manifest.get(entry["path"], []):
                first_row_id = entry["stored_first_row_id"]
                if first_row_id is None and entry["row_id_offset"] is not None:
                    first_row_id = manifest_assignment.first_row_id + entry["row_id_offset"]

                if first_row_id is not None:
                    assignments.append(
                        RowIdAssignment(
                            snapshot_id=manifest_assignment.snapshot_id,
                            snapshot_timestamp=manifest_assignment.snapshot_timestamp,
                            first_row_id=first_row_id,
                        )
                    )

        return assignments

    @staticmethod
    def _detect_file_type(content: int, content_offset: Optional[int]) -> FileType:
        if content == 0:
            return FileType.DATA

        if content == 1:
            return FileType.POSITION_DELETE if content_offset is None else FileType.DELETION_VECTOR

        return FileType.EQUALITY_DELETE

    @staticmethod
    def _find_cutoff(newest_data_files_rows: list[DataFileRow]) -> Optional[DataFilesCutoff]:
        if len(newest_data_files_rows) <= Env.MAX_DATA_FILES_TO_COLLECT:
            return None

        first_excluded_row = newest_data_files_rows[Env.MAX_DATA_FILES_TO_COLLECT]

        return DataFilesCutoff(
            snapshot_id=first_excluded_row["latest_snapshot_id"], snapshot_timestamp=first_excluded_row["latest_snapshot_timestamp"]
        )

    @staticmethod
    def _is_newer_than_cutoff(data_file_row: DataFileRow, cutoff: DataFilesCutoff) -> bool:
        if data_file_row["latest_snapshot_timestamp"] is None:
            return False

        if cutoff.snapshot_timestamp is None:
            return True

        return data_file_row["latest_snapshot_timestamp"] > cutoff.snapshot_timestamp

    @staticmethod
    def _build_cutoff_warning(cutoff: DataFilesCutoff) -> str:
        if cutoff.snapshot_timestamp is None:
            return DATA_FILES_CUTOFF_UNKNOWN_WARNING.format(max_data_files_to_collect=Env.MAX_DATA_FILES_TO_COLLECT)

        return DATA_FILES_CUTOFF_WARNING.format(
            max_data_files_to_collect=Env.MAX_DATA_FILES_TO_COLLECT,
            added_snapshot_id=cutoff.snapshot_id,
            added_snapshot_timestamp=cutoff.snapshot_timestamp,
        )
