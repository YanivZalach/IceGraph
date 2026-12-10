from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, LongType, MapType, StringType, StructField, StructType

METADATA_SNAPSHOTS_SCHEMA = ArrayType(
    StructType(
        [
            StructField("snapshot-id", LongType()),
            StructField("manifest-list", StringType()),
        ]
    )
)

POINTED_STATISTICS_SCHEMAS = {
    "statistics": ArrayType(
        StructType(
            [
                StructField("snapshot-id", LongType()),
                StructField("statistics-path", StringType()),
                StructField("file-size-in-bytes", LongType()),
                StructField("file-footer-size-in-bytes", LongType()),
                StructField("key-metadata", StringType()),
            ]
        )
    ),
    "partition-statistics": ArrayType(
        StructType(
            [
                StructField("snapshot-id", LongType()),
                StructField("statistics-path", StringType()),
                StructField("file-size-in-bytes", LongType()),
            ]
        )
    ),
}


def get_metadata_row_slim_df_from_path(spark: SparkSession, metadata_path: str) -> DataFrame:
    df = _read_metadata_map(spark, metadata_path)
    metadata = F.col("metadata")
    integer_values = _legacy_aware_integer_values(metadata)

    integer_cols = [
        "current-schema-id",
        "current-snapshot-id",
        "default-sort-order-id",
        "default-spec-id",
        "format-version",
        "last-column-id",
        "last-partition-id",
        "last-sequence-number",
        "last-updated-ms",
    ]
    string_cols = ["location", "table-uuid"]
    json_cols = ["properties", "refs", "statistics", "partition-statistics"]

    return df.select(
        *[integer_values.get(column, metadata.getItem(column)).cast(LongType()).alias(column) for column in integer_cols],
        *[metadata.getItem(column).alias(column) for column in string_cols + json_cols],
        _metadata_log_count(metadata).alias("pointed_metadata_log_count"),
        _pointed_snapshots_files(metadata).alias("pointed_snapshots_files"),
    )


def with_pointed_statistics(metadata_files_df: DataFrame) -> DataFrame:
    for column, schema in POINTED_STATISTICS_SCHEMAS.items():
        metadata_files_df = metadata_files_df.withColumn(column, F.from_json(column, schema))

    return metadata_files_df


def _read_metadata_map(spark: SparkSession, metadata_path: str) -> DataFrame:
    return (
        spark.read.option("ignoreCorruptFiles", False)
        .option("ignoreMissingFiles", False)
        .text(metadata_path, wholetext=True)
        .select(F.from_json("value", MapType(StringType(), StringType())).alias("metadata"))
    )


def _legacy_aware_integer_values(metadata: Column) -> dict[str, Column]:
    has_legacy_schema = F.map_contains_key(metadata, "schema") & ~F.map_contains_key(metadata, "schemas")
    has_legacy_partition_spec = F.map_contains_key(metadata, "partition-spec") & ~F.map_contains_key(metadata, "partition-specs")

    current_schema_id = F.when(
        ~F.map_contains_key(metadata, "current-schema-id") & has_legacy_schema,
        F.coalesce(F.get_json_object(metadata.getItem("schema"), "$['schema-id']"), F.lit("0")),
    ).otherwise(metadata.getItem("current-schema-id"))

    default_spec_id = F.when(~F.map_contains_key(metadata, "default-spec-id") & has_legacy_partition_spec, F.lit("0")).otherwise(
        metadata.getItem("default-spec-id")
    )

    return {"current-schema-id": current_schema_id, "default-spec-id": default_spec_id}


def _metadata_log_count(metadata: Column) -> Column:
    return F.when(
        F.map_contains_key(metadata, "metadata-log"), F.size(F.from_json(metadata.getItem("metadata-log"), ArrayType(StringType())))
    ).otherwise(F.lit(0))


def _pointed_snapshots_files(metadata: Column) -> Column:
    snapshots = F.from_json(metadata.getItem("snapshots"), METADATA_SNAPSHOTS_SCHEMA)
    pointed_snapshots = F.transform(
        snapshots,
        lambda snapshot: F.create_map(
            F.lit("snapshot-id"),
            snapshot.getField("snapshot-id").cast(StringType()),
            F.lit("manifest-list"),
            snapshot.getField("manifest-list"),
        ),
    )

    return F.when(F.size(snapshots) > 0, F.to_json(pointed_snapshots))
