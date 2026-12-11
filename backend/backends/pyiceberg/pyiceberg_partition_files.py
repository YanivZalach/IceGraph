from typing import TYPE_CHECKING, Any, Optional

from backends.ports.partition_files_port import (
    ManifestListEntry,
    PartitionEntriesRead,
    PartitionEntryRow,
    PartitionFilesPort,
    PartitionManifestRead,
    PartitionMetadataFile,
)
from backends.pyiceberg.pyiceberg_backend_base import PyIcebergBackendBase
from backends.pyiceberg.pyiceberg_partition_files_utils import manifest_entry_rows, manifest_list_entry, partition_metadata_file
from backends.pyiceberg.pyiceberg_values import read_avro_records

if TYPE_CHECKING:
    from partition_files.partition_filter import PartitionFilter


class PyIcebergPartitionFiles(PyIcebergBackendBase, PartitionFilesPort):
    def read_partition_table_metadata(self, metadata_path: str, snapshot_id: Optional[int]) -> PartitionMetadataFile:
        document = self._read_json_document(metadata_path)
        if not isinstance(document, dict):
            return PartitionMetadataFile(metadata={}, snapshot=None, snapshot_timestamps=[])

        return partition_metadata_file(document, snapshot_id)

    def read_manifest_list(self, manifest_list_path: str) -> list[ManifestListEntry]:
        records = read_avro_records(self._io(manifest_list_path).new_input(manifest_list_path)).records

        return [manifest_list_entry(record) for record in records]

    def read_partition_entries(self, table_name: str, manifests: list[PartitionManifestRead], limit: int) -> PartitionEntriesRead:
        paths = list(dict.fromkeys(manifest.manifest_path for manifest in manifests))
        reads = self._read_each_file(table_name, paths, self._read_manifest_records)
        rows: list[PartitionEntryRow] = []
        for manifest in manifests:
            if manifest.manifest_path in reads.values_by_path:
                rows.extend(manifest_entry_rows(manifest, reads.values_by_path[manifest.manifest_path]))

            if len(rows) > limit:
                break

        return PartitionEntriesRead(rows=rows[: limit + 1], manifest_errors={path: [error] for path, error in reads.errors.items()})

    def build_partition_files_query(self, table_name: str, snapshot_id: int, partition_filter: "PartitionFilter") -> Optional[str]:
        return None

    def _read_manifest_records(self, path: str) -> list[dict[str, Any]]:
        return read_avro_records(self._io(path).new_input(path)).records
