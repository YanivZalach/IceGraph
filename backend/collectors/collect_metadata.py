import json
from functools import cached_property
from typing import Any, Dict, List, Optional

from arrow import Arrow

from base_classes.base_file import BaseFile
from collectors.collect_snapshots import SnapshotRecord
from collectors.collector import Collector, FilesCollection
from collectors.utils import format_statistics_entry_sizes
from constants import METADATA_FILES_CUTOFF_WARNING, FileType, MAIN_BRANCH_ICEBERG_TABLE_NAME
from env import Env
from icegraph_logger import logger
from base_classes.model import ModelDataError
from base_classes.utils import timed


class MetadataFileRecord(BaseFile):
    timestamp: Optional[str]
    snapshot_id: Optional[int]
    previous_file: Optional[str]
    last_sequence_number: Optional[int]
    format_version: Optional[int]
    partition_spec_id: Optional[int]
    current_schema_id: Optional[int]
    sort_order_id: Optional[int]
    refs: Dict[str, Any]
    properties: Dict[str, Any]
    pointed_snapshots_files: Optional[List[Dict[str, Optional[str]]]]
    pointed_table_statistics_files: Optional[List[Dict[str, Any]]]
    pointed_partition_statistics_files: Optional[List[Dict[str, Any]]]
    pointed_metadata_log_count: Optional[int]


class CollectMetadata(Collector):
    def __init__(
        self,
        full_table_name: str,
        start_metadata_cutoff: Arrow,
        end_metadata_cutoff: Arrow,
        snapshots: List[SnapshotRecord],
    ):
        super().__init__(full_table_name)
        self._snapshots = snapshots

        self._start_metadata_cutoff = start_metadata_cutoff
        self._end_metadata_cutoff = end_metadata_cutoff

        self._ordered_metadata_to_timestamp: Dict[str, str] = {}

        self._metadata_files: List[MetadataFileRecord] = []
        self._bad_metadata_files: List[MetadataFileRecord] = []
        self._errors: Dict[str, List[str]] = {}
        self._warnings: Dict[str, List[str]] = {}

    @timed
    def collect(self) -> FilesCollection:
        try:
            self._ordered_metadata_to_timestamp = self._query_metadata_files()
            self._apply_metadata_files_cutoff()

            metadata_files_read = self._backend.read_metadata_files(self._table_name, self._ordered_metadata_to_timestamp)
            snap_id_to_path = self._get_snap_id_to_path()

            for row in metadata_files_read.rows:
                try:
                    self._metadata_files.append(self._parse_metadata_row(row, snap_id_to_path))

                except ModelDataError as error:
                    logger.error(f"[{self._table_name}] Failed to parse metadata file {row['file']}: {error}")
                    self._bad_metadata_files.append(self._build_bad_metadata_file(row["file"], str(error)))

            for file, error in metadata_files_read.errors.items():
                self._bad_metadata_files.append(self._build_bad_metadata_file(file, error))

            self._metadata_files.extend(self._bad_metadata_files)
            self._apply_metadata_order()

        except Exception as e:
            logger.error(f"[{self._table_name}] metadata collection failed", exc_info=True)
            self._errors["metadata_collection"] = [str(e)]

        return FilesCollection(files=self._metadata_files, errors=self._errors, warnings=self._warnings)

    @cached_property
    def _ordered_metadata_paths(self) -> list[str]:
        return list(self._ordered_metadata_to_timestamp.keys())

    def _query_metadata_files(self) -> dict:
        listings = self._backend.list_metadata_log_files(
            self._table_name, self._start_metadata_cutoff, self._end_metadata_cutoff, Env.MAX_METADATA_FILES_TO_COLLECT + 1
        )

        return {listing.file: listing.timestamp for listing in listings}

    def _apply_metadata_files_cutoff(self) -> None:
        if len(self._ordered_metadata_to_timestamp) <= Env.MAX_METADATA_FILES_TO_COLLECT:
            return

        self._ordered_metadata_to_timestamp = dict(list(self._ordered_metadata_to_timestamp.items())[: Env.MAX_METADATA_FILES_TO_COLLECT])

        self._warnings["metadata_files_cutoff"] = [
            METADATA_FILES_CUTOFF_WARNING.format(max_metadata_files_to_collect=Env.MAX_METADATA_FILES_TO_COLLECT)
        ]

    def _build_bad_metadata_file(self, file: str, error: str) -> MetadataFileRecord:
        return MetadataFileRecord(
            type=FileType.METADATA,
            file_path=file,
            child_files=[],
            errors=[error],
            timestamp=self._ordered_metadata_to_timestamp[file],
            snapshot_id=None,
            previous_file=self._get_previous_metadata_file(file),
            last_sequence_number=None,
            format_version=None,
            partition_spec_id=None,
            current_schema_id=None,
            sort_order_id=None,
            refs={},
            properties={},
            pointed_snapshots_files=None,
            pointed_table_statistics_files=None,
            pointed_partition_statistics_files=None,
            pointed_metadata_log_count=None,
        )

    def _apply_metadata_order(self) -> None:
        if not self._metadata_files:
            return

        metadata_file_by_path = {metadata_file.file_path: metadata_file for metadata_file in self._metadata_files}

        self._metadata_files = [metadata_file_by_path[file_path] for file_path in self._ordered_metadata_paths]
        self._metadata_files[0].type = FileType.MAIN_METADATA

    def _get_snap_id_to_path(self) -> Dict[int, str]:
        return {s.snapshot_id: s.file_path for s in (self._snapshots or [])}

    def _get_previous_metadata_file(self, file_path: str) -> Optional[str]:
        older_index = self._ordered_metadata_paths.index(file_path) + 1

        return self._ordered_metadata_paths[older_index] if older_index < len(self._ordered_metadata_paths) else None

    @staticmethod
    def _parse_refs(row: dict) -> dict:
        return json.loads(row["refs"]) if row.get("refs") else {}

    @staticmethod
    def _build_branches_child_files(refs: dict, snap_id_to_path: dict) -> List[str]:
        branches_child_files = []
        for branch_name in sorted(refs, key=lambda name: name.encode("utf-16-be")):
            attrs = refs[branch_name]
            if attrs.get("type") != "branch" or branch_name == MAIN_BRANCH_ICEBERG_TABLE_NAME:
                continue

            snap_path = snap_id_to_path.get(attrs["snapshot-id"])
            if snap_path and snap_path not in branches_child_files:
                branches_child_files.append(snap_path)

        return branches_child_files

    @staticmethod
    def _parse_pointed_statistics(entries: Optional[List[dict]]) -> List[dict]:
        pointed_statistics = [format_statistics_entry_sizes(entry) for entry in entries or [] if entry["statistics-path"] is not None]
        return sorted(pointed_statistics, key=lambda entry: entry["statistics-path"])

    def _parse_metadata_row(self, row: dict, snap_id_to_path: dict) -> MetadataFileRecord:
        refs = self._parse_refs(row)
        branches_child_files = self._build_branches_child_files(refs, snap_id_to_path)

        current_snap_path = snap_id_to_path.get(row.get("current-snapshot-id"))
        child_files = ([current_snap_path] if current_snap_path else []) + branches_child_files

        return MetadataFileRecord(
            type=FileType.METADATA,
            file_path=row["file"],
            timestamp=str(row["metadata_timestamp"]),
            snapshot_id=row.get("current-snapshot-id"),
            previous_file=self._get_previous_metadata_file(row["file"]),
            last_sequence_number=(row["last-sequence-number"] if "last-sequence-number" in row else None),
            format_version=row.get("format-version"),
            partition_spec_id=row.get("default-spec-id"),
            current_schema_id=row.get("current-schema-id"),
            sort_order_id=row.get("default-sort-order-id"),
            refs=refs,
            properties=json.loads(row.get("properties") or "{}"),
            pointed_snapshots_files=json.loads(row["pointed_snapshots_files"]) if row.get("pointed_snapshots_files") else None,
            pointed_table_statistics_files=self._parse_pointed_statistics(row["statistics"]),
            pointed_partition_statistics_files=self._parse_pointed_statistics(row["partition-statistics"]),
            pointed_metadata_log_count=row["pointed_metadata_log_count"],
            child_files=child_files,
        )
