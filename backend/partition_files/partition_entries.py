from dataclasses import dataclass

from backends.ports.partition_files_port import PartitionEntryRow, PartitionFieldValue, PartitionManifestRead
from base_classes.table_action import TableAction
from base_classes.utils import timed
from partition_files.constants import PARTITION_MATCH_MATCHED, PARTITION_MATCH_UNDECIDED
from partition_files.manifest_pruning import ManifestCandidate


@dataclass(frozen=True)
class PartitionEntries:
    rows: list[PartitionEntryRow]
    manifest_errors: dict[str, list[str]]


class PartitionEntriesCollector(TableAction):
    def __init__(self, table_name: str, manifests: list[ManifestCandidate], limit: int):
        super().__init__(table_name)
        self._manifests = manifests
        self._limit = limit

    @timed
    def collect(self) -> PartitionEntries:
        manifest_reads = [self._manifest_read(manifest) for manifest in self._manifests]
        entries = self._backend.read_partition_entries(self._table_name, manifest_reads, self._limit)

        return PartitionEntries(rows=entries.rows, manifest_errors=entries.manifest_errors)

    @staticmethod
    def _manifest_read(manifest: ManifestCandidate) -> PartitionManifestRead:
        return PartitionManifestRead(
            manifest_path=manifest.manifest_path,
            spec_id=manifest.spec_filter.spec_id,
            content=manifest.content,
            added_snapshot_id=manifest.added_snapshot_id,
            first_row_id=manifest.first_row_id,
            partition_match=PARTITION_MATCH_MATCHED if manifest.spec_filter.is_complete else PARTITION_MATCH_UNDECIDED,
            predicates=[
                PartitionFieldValue(spec_field_name=predicate.spec_field_name, value=predicate.filter_field.value)
                for predicate in manifest.spec_filter.predicates
            ],
        )
