import re
from concurrent.futures import ThreadPoolExecutor
from itertools import repeat
from typing import Optional

from arrow import Arrow
from pyspark.errors import PySparkException
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, LongType, MapType, StringType, StructField, StructType

from backends.errors import TableAnalysisError
from backends.ports.metadata_port import (
    CurrentMetadataFields,
    CurrentMetadataLogEntry,
    MetadataFilesRead,
    MetadataLogListing,
    MetadataPort,
    SnapshotRowLineageEntry,
    TableMetadataRead,
)
from backends.spark.spark_backend_base import SparkBackendBase
from backends.spark.spark_metadata_utils import get_metadata_row_slim_df_from_path, with_pointed_statistics
from backends.spark.spark_utils import IsolatedRead, column_to_string_utc, read_isolated
from constants import UNREACHABLE_METADATA_FILE_PATTERN

METADATA_READ_WORKERS = 8
METADATA_LOG_FIELDS = ["snapshots", "metadata-log", "snapshot-log"]
ICEBERG_PROVIDER = "iceberg"

METADATA_SNAPSHOTS_LINEAGE_SCHEMA = ArrayType(
    StructType(
        [
            StructField("snapshot-id", LongType()),
            StructField("parent-snapshot-id", LongType()),
            StructField("timestamp-ms", LongType()),
        ]
    )
)
METADATA_REFS_SCHEMA = MapType(StringType(), StructType([StructField("snapshot-id", LongType()), StructField("type", StringType())]))
METADATA_LOG_SCHEMA = ArrayType(StructType([StructField("timestamp-ms", LongType()), StructField("metadata-file", StringType())]))
METADATA_SNAPSHOT_LOG_SCHEMA = ArrayType(StructType([StructField("timestamp-ms", LongType()), StructField("snapshot-id", LongType())]))


class SparkMetadata(SparkBackendBase, MetadataPort):
    def verify_iceberg_table(self, table_name: str) -> None:
        spark = self._spark()

        try:
            provider_row = spark.sql(f"DESCRIBE FORMATTED {table_name}").filter(F.col("col_name") == "Provider").first()

        except PySparkException as error:
            metadata_file_match = re.search(UNREACHABLE_METADATA_FILE_PATTERN, str(error))
            if metadata_file_match:
                raise TableAnalysisError(
                    f"Table '{table_name}' is unreachable: its current metadata file can't be read: {metadata_file_match.group(1)}"
                ) from error
            raise

        if provider_row and (provider_row.data_type or "").lower().strip() == ICEBERG_PROVIDER:
            return

        raise TableAnalysisError(f"Table '{table_name}' is not an Iceberg table.")

    def find_current_metadata_log_entry(self, table_name: str) -> Optional[CurrentMetadataLogEntry]:
        row = (
            self._spark()
            .sql(f"SELECT file, unix_millis(timestamp) AS timestamp_ms, latest_snapshot_id AS snapshot_id FROM {table_name}.metadata_log_entries")
            .orderBy(F.desc("timestamp_ms"), F.desc(F.length("file")), F.desc("file"))
            .first()
        )
        if row is None:
            return None

        return CurrentMetadataLogEntry(file=row.file, timestamp_ms=row.timestamp_ms, snapshot_id=row.snapshot_id)

    def read_current_metadata_fields(self, table_name: str, metadata_file: str) -> CurrentMetadataFields:
        metadata_row = self._current_metadata_fields_df(metadata_file).first()
        if metadata_row is None or not metadata_row.is_parsed:
            raise ValueError(f"The current metadata file could not be parsed: {metadata_file}")

        fields = metadata_row.asDict(recursive=True)

        return CurrentMetadataFields(
            file=fields["file"],
            last_updated_ms=fields["last_updated_ms"],
            metadata_log=fields["metadata_log"],
            snapshots=fields["snapshots"],
            snapshot_log=fields["snapshot_log"],
            refs=fields["refs"],
        )

    def list_metadata_log_files(self, table_name: str, start_cutoff: Arrow, end_cutoff: Arrow, limit: int) -> list[MetadataLogListing]:
        spark = self._spark()
        metadata_df = (
            spark.sql(f"SELECT * FROM {table_name}.metadata_log_entries")
            .withColumnRenamed("timestamp", "metadata_timestamp")
            .select("file", "metadata_timestamp")
            .filter(F.col("metadata_timestamp") >= F.lit(str(start_cutoff)))
            .filter(F.col("metadata_timestamp") <= F.lit(str(end_cutoff)))
            .orderBy(F.desc("metadata_timestamp"), F.desc(F.length("file")), F.desc("file"))
            .limit(limit)
            .withColumn("metadata_timestamp", column_to_string_utc(spark, "metadata_timestamp"))
        )

        return [MetadataLogListing(file=row.file, timestamp=row.metadata_timestamp) for row in metadata_df.collect()]

    def read_metadata_files(self, table_name: str, timestamp_by_file: dict[str, str]) -> MetadataFilesRead:
        files = list(timestamp_by_file.keys())
        timestamps = list(timestamp_by_file.values())

        with ThreadPoolExecutor(max_workers=METADATA_READ_WORKERS) as executor:
            reads = list(executor.map(self._read_metadata_file, repeat(table_name), files, timestamps))

        errors = {file: read.error or "" for file, read in zip(files, reads) if read.data is None}
        metadata_files_df = self._build_metadata_files_df([read.data for read in reads if read.data is not None])
        if metadata_files_df is None:
            return MetadataFilesRead(rows=[], errors=errors)

        rows = [row.asDict(recursive=True) for row in with_pointed_statistics(metadata_files_df).collect()]

        return MetadataFilesRead(rows=rows, errors=errors)

    def _read_metadata_file(self, table_name: str, file: str, timestamp: str) -> IsolatedRead:
        return read_isolated(table_name, file, lambda: self._metadata_file_df(file, timestamp))

    def _metadata_file_df(self, file: str, timestamp: str) -> DataFrame:
        return (
            get_metadata_row_slim_df_from_path(self._spark(), file).withColumn("metadata_timestamp", F.lit(timestamp)).withColumn("file", F.lit(file))
        )

    @staticmethod
    def _build_metadata_files_df(metadata_dfs: list[DataFrame]) -> Optional[DataFrame]:
        metadata_files_df = None
        for df in metadata_dfs:
            metadata_files_df = df if metadata_files_df is None else metadata_files_df.unionByName(df, allowMissingColumns=True)

        return metadata_files_df

    def read_table_metadata(self, table_name: str, metadata_path: str) -> TableMetadataRead:
        metadata_without_logs = F.map_filter("metadata", lambda key, value: ~key.isin(METADATA_LOG_FIELDS))
        current_snapshot = F.get(F.filter("snapshots", self._is_current_snapshot), 0)
        snapshot_row_lineage = F.transform("snapshots", self._snapshot_row_lineage_column)

        metadata_row = (
            self._table_metadata_df(metadata_path)
            .select(
                metadata_without_logs.alias("metadata"),
                current_snapshot.alias("current_snapshot"),
                snapshot_row_lineage.alias("snapshot_row_lineage"),
            )
            .first()
        )

        return TableMetadataRead(
            metadata=metadata_row.metadata,
            current_snapshot=metadata_row.current_snapshot,
            snapshot_row_lineage=[
                SnapshotRowLineageEntry(snapshot_id=entry.snapshot_id, first_row_id=entry.first_row_id, added_rows=entry.added_rows)
                for entry in metadata_row.snapshot_row_lineage or []
            ],
        )

    def _current_metadata_fields_df(self, metadata_file: str) -> DataFrame:
        metadata_text_df = self._spark().read.text(metadata_file, wholetext=True)
        parsed_metadata_df = metadata_text_df.select(F.from_json("value", MapType(StringType(), StringType())).alias("metadata"))

        return parsed_metadata_df.select(
            F.col("metadata").isNotNull().alias("is_parsed"),
            F.lit(metadata_file).alias("file"),
            F.col("metadata")["last-updated-ms"].cast(LongType()).alias("last_updated_ms"),
            F.from_json(F.col("metadata")["metadata-log"], METADATA_LOG_SCHEMA).alias("metadata_log"),
            F.from_json(F.col("metadata")["snapshots"], METADATA_SNAPSHOTS_LINEAGE_SCHEMA).alias("snapshots"),
            F.from_json(F.col("metadata")["snapshot-log"], METADATA_SNAPSHOT_LOG_SCHEMA).alias("snapshot_log"),
            F.from_json(F.col("metadata")["refs"], METADATA_REFS_SCHEMA).alias("refs"),
        )

    def _table_metadata_df(self, metadata_path: str) -> DataFrame:
        metadata_text_df = self._spark().read.text(metadata_path, wholetext=True)
        parsed_metadata_df = metadata_text_df.select(F.from_json("value", MapType(StringType(), StringType())).alias("metadata"))

        return parsed_metadata_df.select(
            "metadata",
            F.from_json(F.col("metadata")["snapshots"], ArrayType(StringType())).alias("snapshots"),
        )

    @staticmethod
    def _is_current_snapshot(snapshot: Column) -> Column:
        return F.get_json_object(snapshot, "$['snapshot-id']") == F.col("metadata")["current-snapshot-id"]

    @staticmethod
    def _snapshot_row_lineage_column(snapshot: Column) -> Column:
        return F.struct(
            F.get_json_object(snapshot, "$['snapshot-id']").cast(LongType()).alias("snapshot_id"),
            F.get_json_object(snapshot, "$['first-row-id']").cast(LongType()).alias("first_row_id"),
            F.get_json_object(snapshot, "$['added-rows']").cast(LongType()).alias("added_rows"),
        )
