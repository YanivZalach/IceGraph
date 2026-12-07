from typing import Optional

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, LongType, MapType, StringType, StructField, StructType

from backends.ports.partition_files_port import PartitionMetadataFile, SnapshotTimestamp

METADATA_SPEC_KEYS = ["format-version", "partition-specs", "partition-spec", "default-spec-id", "schemas", "schema", "current-schema-id"]
SNAPSHOT_TIMESTAMPS_SCHEMA = ArrayType(StructType([StructField("snapshot-id", LongType()), StructField("timestamp-ms", LongType())]))


def _snapshot_id_of(snapshot: Column) -> Column:
    return F.get_json_object(snapshot, "$['snapshot-id']")


def read_partition_metadata(spark: SparkSession, metadata_path: str, snapshot_id: Optional[int]) -> PartitionMetadataFile:
    metadata = F.col("metadata")
    snapshots = F.from_json(metadata.getItem("snapshots"), ArrayType(StringType()))
    selected_snapshot_id = F.col("current_snapshot_id") if snapshot_id is None else F.lit(str(snapshot_id))

    metadata_row = (
        spark.read.text(metadata_path, wholetext=True)
        .select(F.from_json("value", MapType(StringType(), StringType())).alias("metadata"))
        .withColumn("current_snapshot_id", metadata.getItem("current-snapshot-id"))
        .select(
            F.map_filter(metadata, lambda key, _value: key.isin(METADATA_SPEC_KEYS)).alias("metadata"),
            F.get(F.filter(snapshots, lambda snapshot: _snapshot_id_of(snapshot) == selected_snapshot_id), 0).alias("snapshot"),
            F.from_json(metadata.getItem("snapshots"), SNAPSHOT_TIMESTAMPS_SCHEMA).alias("snapshot_timestamps"),
        )
        .first()
    )
    snapshot_timestamps = [
        SnapshotTimestamp(snapshot_id=entry["snapshot-id"], timestamp_ms=entry["timestamp-ms"]) for entry in metadata_row.snapshot_timestamps or []
    ]

    return PartitionMetadataFile(metadata=metadata_row.metadata or {}, snapshot=metadata_row.snapshot, snapshot_timestamps=snapshot_timestamps)
