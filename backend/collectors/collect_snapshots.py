from typing import Any, Dict, List, Optional

from arrow import Arrow

from backends.ports.snapshots_port import SnapshotRow
from base_classes.base_file import BaseFile
from base_classes.model import ModelDataError
from base_classes.utils import format_snapshot_summary, timed
from collectors.collector import Collector, FilesCollection
from constants import FileType
from env import Env
from icegraph_logger import logger


class SnapshotRecord(BaseFile):
    timestamp: Optional[str]
    snapshot_id: int
    action_link: Optional[str]
    parent_id: Optional[int]
    operation: Optional[str]
    operation_description: Optional[str]
    summary: Dict[str, Any]
    first_row_id: Optional[int]
    added_rows: Optional[int]


class CollectSnapshots(Collector):
    def __init__(
        self,
        full_table_name: str,
        start_snapshot_cutoff: Arrow,
        end_snapshot_cutoff: Arrow,
    ):
        super().__init__(full_table_name)

        self._start_snapshot_cutoff = start_snapshot_cutoff
        self._end_snapshot_cutoff = end_snapshot_cutoff

        self._snapshots: List[SnapshotRecord] = []
        self._errors: Dict[str, List[str]] = {}

    @timed
    def collect(self) -> FilesCollection:
        warnings = {}
        try:
            rows = self._backend.list_snapshots(
                self._table_name,
                self._start_snapshot_cutoff,
                self._end_snapshot_cutoff,
                Env.MAX_SNAPSHOTS_TO_COMPUTE + 1,
            )
            self._validate_snapshot_count(rows)
            self._snapshots = []
            inline_manifest_warnings = []
            for row in rows:
                if not row["manifest_list"]:
                    inline_manifest_warnings.append(
                        f"Snapshot {row['snapshot_id']} has inline v1 manifests, which are not supported by this version of IceGraph."
                    )
                    continue

                try:
                    self._snapshots.append(self._parse_snapshot_row(row))

                except ModelDataError as error:
                    message = f"Skipped snapshot {row['snapshot_id']}: {error}"
                    logger.error(f"[{self._table_name}] {message}")
                    self._errors.setdefault("snapshot_collection", []).append(message)
            if inline_manifest_warnings:
                warnings["inline_manifests"] = inline_manifest_warnings

        except Exception as e:
            logger.error(f"[{self._table_name}] snapshots collection failed", exc_info=True)
            self._errors["snapshot_collection"] = [str(e)]

        return FilesCollection(files=self._snapshots, errors=self._errors, warnings=warnings)

    @staticmethod
    def _validate_snapshot_count(rows: List[SnapshotRow]) -> None:
        if len(rows) > Env.MAX_SNAPSHOTS_TO_COMPUTE:
            raise ValueError(f"Too many snapshots to compute. Maximum is {Env.MAX_SNAPSHOTS_TO_COMPUTE}.")

    def _parse_snapshot_row(self, snapshot: SnapshotRow) -> SnapshotRecord:
        return SnapshotRecord(
            type=FileType.SNAPSHOT,
            file_path=snapshot["manifest_list"],
            timestamp=str(snapshot["committed_at"]),
            snapshot_id=snapshot["snapshot_id"],
            parent_id=snapshot["parent_id"],
            operation=snapshot["operation"],
            operation_description=snapshot["operation"],
            action_link=None,
            summary=format_snapshot_summary(snapshot["summary"] or {}),
            first_row_id=None,
            added_rows=None,
            child_files=[],
        )
