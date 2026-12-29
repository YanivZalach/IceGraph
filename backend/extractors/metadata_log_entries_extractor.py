from functools import cached_property
from typing import List, Optional, Set, Tuple

import polars as pl

from backends.ports.metadata_port import CurrentMetadataFields
from base_classes.model import IceGraphModel, ModelDataError
from base_classes.table_action import TableAction
from constants import SNAPSHOT_NOT_IN_METADATA_LOG_REASON
from extractors.snapshot_ranges import SnapshotCommit, SnapshotLog, SnapshotLogEntry, SnapshotRange, SnapshotRangesBuilder
from icegraph_logger import logger

METADATA_LOG_ENTRIES_SCHEMA = pl.Schema({"file": pl.String(), "timestamp_ms": pl.Int64(), "snapshot_id": pl.Int64()})
BRANCH_REF_TYPE = "branch"
MAIN_BRANCH_NAME = "main"


class MetadataFile(IceGraphModel):
    path: Optional[str]
    timestamp_ms: int


class CurrentMetadata(IceGraphModel):
    metadata_files: List[MetadataFile]
    snapshots: List[SnapshotCommit]
    snapshot_log: SnapshotLog
    side_branch_head_ids: Set[Optional[int]]


class MetadataLogEntriesExtractor(TableAction):
    def __init__(self, table_name: str):
        super().__init__(table_name)
        self.missing_snapshot_reason = SNAPSHOT_NOT_IN_METADATA_LOG_REASON

    def extract_entries(self) -> pl.DataFrame:
        return self._metadata_log_entries

    @cached_property
    def _metadata_log_entries(self) -> pl.DataFrame:
        current_metadata_entry = self._backend.find_current_metadata_log_entry(self._table_name)
        if current_metadata_entry is None:
            return pl.DataFrame(schema=METADATA_LOG_ENTRIES_SCHEMA)

        metadata_row = self._read_current_metadata_fields(current_metadata_entry.file)
        if metadata_row is None:
            current_metadata_entries = [(current_metadata_entry.file, current_metadata_entry.timestamp_ms, current_metadata_entry.snapshot_id)]

            return pl.DataFrame(current_metadata_entries, schema=METADATA_LOG_ENTRIES_SCHEMA, orient="row")

        return self._build_metadata_log_entries(self._to_current_metadata(metadata_row))

    def _read_current_metadata_fields(self, current_metadata_file: str) -> Optional[CurrentMetadataFields]:
        try:
            return self._backend.read_current_metadata_fields(self._table_name, current_metadata_file)

        except ModelDataError:
            raise

        except Exception as e:
            logger.warning(f"[{self._table_name}] Failed to read the snapshots from the current metadata file", exc_info=True)
            self.missing_snapshot_reason = str(e)

            return None

    def _to_current_metadata(self, metadata_row: CurrentMetadataFields) -> CurrentMetadata:
        return CurrentMetadata(
            metadata_files=self._list_metadata_files(metadata_row),
            snapshots=self._list_snapshots(metadata_row),
            snapshot_log=self._read_snapshot_log(metadata_row),
            side_branch_head_ids=self._find_side_branch_head_ids(metadata_row),
        )

    @staticmethod
    def _list_metadata_files(metadata_row: CurrentMetadataFields) -> List[MetadataFile]:
        metadata_files = [MetadataFile(path=entry["metadata-file"], timestamp_ms=entry["timestamp-ms"]) for entry in metadata_row.metadata_log or []]
        metadata_files.append(MetadataFile(path=metadata_row.file, timestamp_ms=metadata_row.last_updated_ms))

        return metadata_files

    @staticmethod
    def _list_snapshots(metadata_row: CurrentMetadataFields) -> List[SnapshotCommit]:
        return [
            SnapshotCommit(snapshot_id=snapshot["snapshot-id"], parent_id=snapshot["parent-snapshot-id"], timestamp_ms=snapshot["timestamp-ms"])
            for snapshot in metadata_row.snapshots or []
        ]

    @staticmethod
    def _read_snapshot_log(metadata_row: CurrentMetadataFields) -> SnapshotLog:
        return SnapshotLog(
            [SnapshotLogEntry(snapshot_id=entry["snapshot-id"], timestamp_ms=entry["timestamp-ms"]) for entry in metadata_row.snapshot_log or []]
        )

    @staticmethod
    def _find_side_branch_head_ids(metadata_row: CurrentMetadataFields) -> Set[int]:
        return {
            ref["snapshot-id"]
            for ref_name, ref in (metadata_row.refs or {}).items()
            if ref["type"] == BRANCH_REF_TYPE and ref_name != MAIN_BRANCH_NAME
        }

    def _build_metadata_log_entries(self, current_metadata: CurrentMetadata) -> pl.DataFrame:
        snapshot_log = current_metadata.snapshot_log
        branch_ranges = SnapshotRangesBuilder(current_metadata.snapshots, snapshot_log.snapshot_ids, current_metadata.side_branch_head_ids).build()

        metadata_log_entries = []
        for metadata_file in current_metadata.metadata_files:
            metadata_log_entries.extend(self._metadata_log_entries_of(metadata_file, snapshot_log, branch_ranges))

        return pl.DataFrame(metadata_log_entries, schema=METADATA_LOG_ENTRIES_SCHEMA, orient="row")

    @staticmethod
    def _metadata_log_entries_of(
        metadata_file: MetadataFile, snapshot_log: SnapshotLog, branch_ranges: List[SnapshotRange]
    ) -> List[Tuple[str, int, Optional[int]]]:
        snapshot_ids = {snapshot_log.snapshot_id_at(metadata_file.timestamp_ms)}
        snapshot_ids.update(branch_range.snapshot_id for branch_range in branch_ranges if branch_range.covers(metadata_file.timestamp_ms))
        snapshot_ids.discard(None)
        if not snapshot_ids:
            return [(metadata_file.path, metadata_file.timestamp_ms, None)]

        return [(metadata_file.path, metadata_file.timestamp_ms, snapshot_id) for snapshot_id in snapshot_ids]
