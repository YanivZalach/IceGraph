from typing import TYPE_CHECKING, Optional

from pyspark.sql.types import ArrayType, BinaryType, BooleanType, IntegerType, LongType, StringType, StructField, StructType

from backends.ports.partition_files_port import (
    ManifestListEntry,
    PartitionEntriesRead,
    PartitionFilesPort,
    PartitionManifestRead,
    PartitionMetadataFile,
)
from backends.spark.spark_backend_base import SparkBackendBase
from backends.spark.spark_partition_entries import read_partition_entries
from backends.spark.spark_partition_metadata import read_partition_metadata
from partition_files.partition_files_sql import PartitionFilesSqlBuilder

if TYPE_CHECKING:
    from partition_files.partition_filter import PartitionFilter

FIELD_SUMMARY_SCHEMA = StructType(
    [
        StructField("contains_null", BooleanType(), True),
        StructField("contains_nan", BooleanType(), True),
        StructField("lower_bound", BinaryType(), True),
        StructField("upper_bound", BinaryType(), True),
    ]
)

MANIFEST_LIST_SCHEMA = StructType(
    [
        StructField("manifest_path", StringType(), True),
        StructField("partition_spec_id", IntegerType(), True),
        StructField("content", IntegerType(), True),
        StructField("sequence_number", LongType(), True),
        StructField("added_snapshot_id", LongType(), True),
        StructField("first_row_id", LongType(), True),
        StructField("added_files_count", IntegerType(), True),
        StructField("existing_files_count", IntegerType(), True),
        StructField("added_data_files_count", IntegerType(), True),
        StructField("existing_data_files_count", IntegerType(), True),
        StructField("partitions", ArrayType(FIELD_SUMMARY_SCHEMA), True),
    ]
)


class SparkPartitionFiles(SparkBackendBase, PartitionFilesPort):
    def read_partition_table_metadata(self, metadata_path: str, snapshot_id: Optional[int]) -> PartitionMetadataFile:
        return read_partition_metadata(self._spark(), metadata_path, snapshot_id)

    def read_manifest_list(self, manifest_list_path: str) -> list[ManifestListEntry]:
        rows = self._spark().read.format("avro").schema(MANIFEST_LIST_SCHEMA).load(manifest_list_path).collect()

        return [row.asDict(recursive=True) for row in rows]

    def read_partition_entries(self, table_name: str, manifests: list[PartitionManifestRead], limit: int) -> PartitionEntriesRead:
        return read_partition_entries(self._spark(), table_name, manifests, limit)

    def build_partition_files_query(self, table_name: str, snapshot_id: int, partition_filter: "PartitionFilter") -> Optional[str]:
        return PartitionFilesSqlBuilder(table_name, snapshot_id, partition_filter).build()
