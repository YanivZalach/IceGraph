from typing import TYPE_CHECKING, Optional

from backends.duckdb.duckdb_backend_base import DuckDbBackendBase
from backends.duckdb.duckdb_partition_entries import read_partition_entries
from backends.duckdb.duckdb_partition_metadata import partition_metadata_from_row, partition_metadata_sql
from backends.duckdb.sql import sql_string, to_spark_binary
from backends.ports.partition_files_port import (
    ManifestListEntry,
    PartitionEntriesRead,
    PartitionFilesPort,
    PartitionManifestRead,
    PartitionMetadataFile,
)

if TYPE_CHECKING:
    from partition_files.partition_filter import PartitionFilter

MANIFEST_LIST_FIELDS = [
    "manifest_path",
    "partition_spec_id",
    "content",
    "sequence_number",
    "added_snapshot_id",
    "first_row_id",
    "added_files_count",
    "existing_files_count",
    "added_data_files_count",
    "existing_data_files_count",
]
FIELD_SUMMARY_FIELDS = ["contains_null", "contains_nan", "lower_bound", "upper_bound"]


class DuckDbPartitionFiles(DuckDbBackendBase, PartitionFilesPort):
    def read_partition_table_metadata(self, metadata_path: str, snapshot_id: Optional[int]) -> PartitionMetadataFile:
        return partition_metadata_from_row(self._query_one(partition_metadata_sql(metadata_path, snapshot_id)))

    def read_manifest_list(self, manifest_list_path: str) -> list[ManifestListEntry]:
        rows = self._query(f"SELECT * FROM read_avro({sql_string(manifest_list_path)})")

        return [self._manifest_list_entry(row) for row in rows]

    def read_partition_entries(self, table_name: str, manifests: list[PartitionManifestRead], limit: int) -> PartitionEntriesRead:
        return read_partition_entries(self, table_name, manifests, limit)

    def build_partition_files_query(self, table_name: str, snapshot_id: int, partition_filter: "PartitionFilter") -> Optional[str]:
        return None

    @staticmethod
    def _manifest_list_entry(row: dict) -> ManifestListEntry:
        entry = {field: row.get(field) for field in MANIFEST_LIST_FIELDS}
        summaries = row.get("partitions")
        entry["partitions"] = (
            None if summaries is None else [{field: to_spark_binary(summary.get(field)) for field in FIELD_SUMMARY_FIELDS} for summary in summaries]
        )

        return entry
