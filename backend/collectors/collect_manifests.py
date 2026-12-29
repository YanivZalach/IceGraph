from typing import Dict, List, Optional

from backends.ports.manifests_port import ManifestRow, SnapshotManifestList
from base_classes.base_file import BaseFile, HiddenFile
from base_classes.model import ModelDataError
from base_classes.utils import timed
from collectors.collect_snapshots import SnapshotRecord
from collectors.collector import Collector, FilesCollection
from collectors.row_lineage import RowIdAssignment, build_row_id_fields, earliest_assignment_per_value
from collectors.utils import FormattedPartitionValue, report_skipped_record
from constants import MANIFESTS_LIMIT_ERROR, FileType
from env import Env


class HiddenManifestMetadata(HiddenFile):
    pointing_snapshots: list[int]
    row_id_assignments: list[RowIdAssignment]


class ManifestRecord(BaseFile):
    added_snapshot_id: Optional[int]
    added_snapshot_timestamp: Optional[str]
    first_row_id: Optional[int]
    first_row_id_by_snapshot: Optional[Dict[str, int]]
    partitions: list[list[FormattedPartitionValue]]
    total_rows_in_downstream_files: int
    existing_child_files: list[str]
    deleted_child_files: list[str]
    hidden_manifest_data: HiddenManifestMetadata


class CollectManifests(Collector):
    def __init__(
        self,
        full_table_name: str,
        snapshots: list[SnapshotRecord],
        ignore_manifests_from: Optional[str],
    ):
        super().__init__(full_table_name)
        self._snapshots = snapshots
        self._ignore_manifests_from = ignore_manifests_from

        self._manifests: List[ManifestRecord] = []

    @timed
    def collect(self) -> FilesCollection:
        result = self._backend.read_manifests(
            self._table_name,
            [
                SnapshotManifestList(snapshot_id=snapshot.snapshot_id, timestamp=snapshot.timestamp, manifest_list_path=snapshot.file_path)
                for snapshot in self._snapshots
            ],
            self._ignore_manifests_from,
            Env.MAX_MANIFESTS_TO_COLLECT + 1,
        )
        for snapshot in self._snapshots:
            snapshot.errors.extend(result.snapshot_errors.get(snapshot.snapshot_id, []))

        if result.batch_error is not None:
            raise result.batch_error

        manifests_rows = result.rows

        if len(manifests_rows) > Env.MAX_MANIFESTS_TO_COLLECT:
            raise ValueError(MANIFESTS_LIMIT_ERROR.format(max_manifests_to_collect=Env.MAX_MANIFESTS_TO_COLLECT))

        snapshot_timestamps = {snapshot.snapshot_id: snapshot.timestamp for snapshot in self._snapshots}
        errors: Dict[str, List[str]] = {}
        for manifest_dict in manifests_rows:
            try:
                self._manifests.append(self._process_manifest_row(manifest_dict, snapshot_timestamps))

            except ModelDataError as error:
                pointing_snapshots = [snapshot for snapshot in self._snapshots if snapshot.snapshot_id in manifest_dict["snapshot_ids"]]
                report_skipped_record(pointing_snapshots, errors, f"manifest {manifest_dict['path']}", error)

        return FilesCollection(files=self._manifests, errors=errors)

    @staticmethod
    def _process_manifest_row(manifest_dict: ManifestRow, snapshot_timestamps: Dict[int, str]) -> ManifestRecord:
        row_id_assignments = earliest_assignment_per_value(
            [
                RowIdAssignment(
                    snapshot_id=entry["snapshot_id"],
                    snapshot_timestamp=snapshot_timestamps[entry["snapshot_id"]],
                    first_row_id=entry["first_row_id"],
                )
                for entry in manifest_dict["snapshot_first_row_ids"]
                if entry["first_row_id"] is not None
            ]
        )
        row_id_fields = build_row_id_fields(row_id_assignments)

        return ManifestRecord(
            type=FileType.MANIFEST,
            file_path=manifest_dict["path"],
            added_snapshot_id=manifest_dict["added_snapshot_id"],
            added_snapshot_timestamp=manifest_dict["added_snapshot_timestamp"],
            first_row_id=row_id_fields.first_row_id,
            first_row_id_by_snapshot=row_id_fields.first_row_id_by_snapshot,
            partitions=[],
            total_rows_in_downstream_files=0,
            existing_child_files=[],
            deleted_child_files=[],
            child_files=[],
            hidden_manifest_data=HiddenManifestMetadata(pointing_snapshots=manifest_dict["snapshot_ids"], row_id_assignments=row_id_assignments),
        )
