from typing import TYPE_CHECKING, Optional

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, BinaryType, BooleanType, IntegerType, LongType, MapType, StringType, StructField, StructType

from backends.ports.partition_files_port import (
    ManifestListEntry,
    PartitionEntriesRead,
    PartitionFilesPort,
    PartitionManifestRead,
    PartitionMetadataFile,
    SnapshotTimestamp,
)
from backends.spark.spark_utils import MANIFEST_ENTRY_STATUS_DELETED, with_row_id_inheritance
from backends.spark.spark_backend_base import SparkBackendBase
from icegraph_logger import logger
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


def _metric_map_type(value_type) -> ArrayType:
    return ArrayType(StructType([StructField("key", IntegerType(), True), StructField("value", value_type, True)]))


DATA_FILE_COLUMNS = [
    ("content", IntegerType()),
    ("file_path", StringType()),
    ("file_format", StringType()),
    ("record_count", LongType()),
    ("file_size_in_bytes", LongType()),
    ("sort_order_id", IntegerType()),
    ("split_offsets", ArrayType(LongType())),
    ("equality_ids", ArrayType(IntegerType())),
    ("referenced_data_file", StringType()),
    ("content_offset", LongType()),
    ("content_size_in_bytes", LongType()),
    ("column_sizes", _metric_map_type(LongType())),
    ("value_counts", _metric_map_type(LongType())),
    ("null_value_counts", _metric_map_type(LongType())),
    ("nan_value_counts", _metric_map_type(LongType())),
    ("lower_bounds", _metric_map_type(BinaryType())),
    ("upper_bounds", _metric_map_type(BinaryType())),
]

ENTRY_COLUMNS = [
    ("status", IntegerType()),
    ("snapshot_id", LongType()),
]

OUTPUT_COLUMNS = (
    [name for name, _ in ENTRY_COLUMNS]
    + [name for name, _ in DATA_FILE_COLUMNS]
    + [
        "key_metadata",
        "partition_json",
        "manifest_path",
        "partition_spec_id",
        "manifest_content",
        "manifest_added_snapshot_id",
        "stored_first_row_id",
        "row_id_offset",
        "manifest_first_row_id",
        "partition_match",
    ]
)


METADATA_SPEC_KEYS = ["format-version", "partition-specs", "partition-spec", "default-spec-id", "schemas", "schema", "current-schema-id"]
SNAPSHOT_TIMESTAMPS_SCHEMA = ArrayType(StructType([StructField("snapshot-id", LongType()), StructField("timestamp-ms", LongType())]))


class SparkPartitionFiles(SparkBackendBase, PartitionFilesPort):
    def read_partition_table_metadata(self, metadata_path: str, snapshot_id: Optional[int]) -> PartitionMetadataFile:
        metadata_row = self._metadata_row_df(metadata_path, snapshot_id).first()
        snapshot_timestamps = [
            SnapshotTimestamp(snapshot_id=entry["snapshot-id"], timestamp_ms=entry["timestamp-ms"])
            for entry in metadata_row.snapshot_timestamps or []
        ]

        return PartitionMetadataFile(metadata=metadata_row.metadata or {}, snapshot=metadata_row.snapshot, snapshot_timestamps=snapshot_timestamps)

    def read_manifest_list(self, manifest_list_path: str) -> list[ManifestListEntry]:
        rows = self._spark().read.format("avro").schema(MANIFEST_LIST_SCHEMA).load(manifest_list_path).collect()

        return [row.asDict(recursive=True) for row in rows]

    def read_partition_entries(self, table_name: str, manifests: list[PartitionManifestRead], limit: int) -> PartitionEntriesRead:
        entries_df: Optional[DataFrame] = None
        manifest_errors: dict[str, list[str]] = {}
        for manifest in manifests:
            try:
                manifest_entries_df = self._read_manifest_entries(manifest)

            except Exception as e:
                logger.error(f"[{table_name}] Failed to read manifest {manifest.manifest_path}", exc_info=True)
                manifest_errors[manifest.manifest_path] = [str(e)]
                continue

            entries_df = manifest_entries_df if entries_df is None else entries_df.unionByName(manifest_entries_df)

        if entries_df is None:
            return PartitionEntriesRead(rows=[], manifest_errors=manifest_errors)

        rows = [row.asDict(recursive=True) for row in entries_df.limit(limit + 1).collect()]

        return PartitionEntriesRead(rows=rows, manifest_errors=manifest_errors)

    def build_partition_files_query(self, table_name: str, snapshot_id: int, partition_filter: "PartitionFilter") -> Optional[str]:
        return PartitionFilesSqlBuilder(table_name, snapshot_id, partition_filter).build()

    def _metadata_row_df(self, metadata_path: str, snapshot_id: Optional[int]) -> DataFrame:
        metadata = F.col("metadata")
        snapshots = F.from_json(metadata.getItem("snapshots"), ArrayType(StringType()))
        selected_snapshot_id = F.col("current_snapshot_id") if snapshot_id is None else F.lit(str(snapshot_id))

        return (
            self._spark()
            .read.text(metadata_path, wholetext=True)
            .select(F.from_json("value", MapType(StringType(), StringType())).alias("metadata"))
            .withColumn("current_snapshot_id", metadata.getItem("current-snapshot-id"))
            .select(
                F.map_filter(metadata, lambda key, _value: key.isin(METADATA_SPEC_KEYS)).alias("metadata"),
                F.get(F.filter(snapshots, lambda snapshot: self._snapshot_id_of(snapshot) == selected_snapshot_id), 0).alias("snapshot"),
                F.from_json(metadata.getItem("snapshots"), SNAPSHOT_TIMESTAMPS_SCHEMA).alias("snapshot_timestamps"),
            )
        )

    @staticmethod
    def _snapshot_id_of(snapshot: Column) -> Column:
        return F.get_json_object(snapshot, "$['snapshot-id']")

    def _read_manifest_entries(self, manifest: PartitionManifestRead) -> DataFrame:
        manifest_df = self._spark().read.format("avro").load(manifest.manifest_path)
        entry_fields = set(manifest_df.schema.fieldNames())
        data_file_fields = set(manifest_df.schema["data_file"].dataType.fieldNames())
        manifest_df = with_row_id_inheritance(manifest_df, data_file_fields, manifest.first_row_id is not None)

        entry_columns = [self._optional_column(F.col(name), name in entry_fields, data_type).alias(name) for name, data_type in ENTRY_COLUMNS]
        data_file = F.col("data_file")
        data_file_columns = [
            self._optional_column(data_file.getField(name), name in data_file_fields, data_type).alias(name) for name, data_type in DATA_FILE_COLUMNS
        ]
        key_metadata = self._optional_column(F.base64(data_file.getField("key_metadata")), "key_metadata" in data_file_fields, StringType())
        partition_json = F.to_json(data_file.getField("partition"), {"ignoreNullFields": "false"})

        return (
            manifest_df.filter(self._entry_filter(manifest))
            .select(
                *entry_columns,
                *data_file_columns,
                key_metadata.alias("key_metadata"),
                partition_json.alias("partition_json"),
                F.lit(manifest.manifest_path).alias("manifest_path"),
                F.lit(manifest.spec_id).cast(IntegerType()).alias("partition_spec_id"),
                F.lit(manifest.content).cast(IntegerType()).alias("manifest_content"),
                F.lit(manifest.added_snapshot_id).cast(LongType()).alias("manifest_added_snapshot_id"),
                F.col("stored_first_row_id"),
                F.col("row_id_offset"),
                F.lit(manifest.first_row_id).cast(LongType()).alias("manifest_first_row_id"),
                F.lit(manifest.partition_match).alias("partition_match"),
            )
            .select(*OUTPUT_COLUMNS)
        )

    @staticmethod
    def _optional_column(column: Column, is_present: bool, data_type) -> Column:
        return column.cast(data_type) if is_present else F.lit(None).cast(data_type)

    @staticmethod
    def _entry_filter(manifest: PartitionManifestRead) -> Column:
        condition = F.col("status") != MANIFEST_ENTRY_STATUS_DELETED
        partition = F.col("data_file").getField("partition")
        for predicate in manifest.predicates:
            condition = condition & (partition.getField(predicate.spec_field_name) == F.lit(predicate.value))

        return condition
