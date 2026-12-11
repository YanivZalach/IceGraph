from typing import Any, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, IntegerType, LongType, MapType, StringType, StructField, StructType

from backends.ports.statistics_port import (
    PartitionStatisticsReadResult,
    PartitionStatisticsSource,
    StatisticsPort,
)
from backends.spark.spark_backend_base import SparkBackendBase
from backends.spark.spark_statistics_utils import join_statistics, sample_partitions, summarize_partition_statistics
from backends.spark.spark_utils import read_isolated
from icegraph_logger import logger

TABLE_STATISTICS_COLUMN = "statistics"

TABLE_STATISTICS_SCHEMA = ArrayType(
    StructType(
        [
            StructField("snapshot-id", LongType()),
            StructField("statistics-path", StringType()),
            StructField("file-size-in-bytes", LongType()),
            StructField("file-footer-size-in-bytes", LongType()),
            StructField("key-metadata", StringType()),
            StructField(
                "blob-metadata",
                ArrayType(
                    StructType(
                        [
                            StructField("type", StringType()),
                            StructField("snapshot-id", LongType()),
                            StructField("sequence-number", LongType()),
                            StructField("fields", ArrayType(IntegerType())),
                            StructField("properties", MapType(StringType(), StringType())),
                        ]
                    )
                ),
            ),
        ]
    )
)

METADATA_FILE_STATISTICS_SCHEMA = StructType([StructField(TABLE_STATISTICS_COLUMN, TABLE_STATISTICS_SCHEMA)])


class SparkStatistics(SparkBackendBase, StatisticsPort):
    def find_metadata_file_before_range(self, table_name: str, oldest_collected_file: str) -> Optional[str]:
        log_df = self._spark().sql(f"SELECT file, timestamp FROM {table_name}.metadata_log_entries")
        oldest_collected_df = log_df.filter(F.col("file") == F.lit(oldest_collected_file)).select(
            F.col("timestamp").alias("oldest_collected_timestamp")
        )
        row = (
            log_df.crossJoin(oldest_collected_df)
            .filter(F.col("timestamp") < F.col("oldest_collected_timestamp"))
            .orderBy(F.desc("timestamp"))
            .select("file")
            .first()
        )

        return row.file if row else None

    def read_statistics_paths(self, metadata_file: str, statistics_column: str) -> list[dict[str, Any]]:
        statistics_paths_schema = StructType([StructField(statistics_column, ArrayType(StructType([StructField("statistics-path", StringType())])))])
        rows = self._read_metadata_statistics([metadata_file], statistics_column, statistics_paths_schema).collect()

        return [row.asDict(recursive=True) for row in rows]

    def read_table_statistics_entries(self, metadata_file_to_added_paths: dict[str, set[str]]) -> dict[str, list[dict[str, Any]]]:
        rows = self._read_metadata_statistics(
            list(metadata_file_to_added_paths.keys()),
            TABLE_STATISTICS_COLUMN,
            METADATA_FILE_STATISTICS_SCHEMA,
            metadata_file_to_added_paths,
        ).collect()

        return {row.file: row.asDict(recursive=True)[TABLE_STATISTICS_COLUMN] or [] for row in rows}

    def read_partition_statistics(
        self,
        table_name: str,
        sources: list[PartitionStatisticsSource],
        include_samples: bool,
        max_sample_rows: int,
    ) -> PartitionStatisticsReadResult:
        file_errors: dict[str, str] = {}
        try:
            statistics_df = self._build_partition_statistics_df(table_name, sources, include_samples, max_sample_rows, file_errors)
            rows = [row.asDict(recursive=True) for row in statistics_df.collect()]

        except Exception as e:
            logger.error(f"[{table_name}] Partition statistics batch read error", exc_info=True)

            return PartitionStatisticsReadResult(rows=[], file_errors=file_errors, batch_error=str(e))

        return PartitionStatisticsReadResult(rows=rows, file_errors=file_errors)

    def _build_partition_statistics_df(
        self,
        table_name: str,
        sources: list[PartitionStatisticsSource],
        include_samples: bool,
        max_sample_rows: int,
        file_errors: dict[str, str],
    ) -> DataFrame:
        summaries_df = None
        samples_df = None
        for source in sources:
            isolated = read_isolated(table_name, source.file_path, lambda: self._read_partition_statistics_file(source))
            if isolated.data is None:
                file_errors[source.file_path] = isolated.error
                continue

            source_df = isolated.data
            columns = source_df.columns
            summary_df = summarize_partition_statistics(source_df, columns).withColumn("file_path", F.lit(source.file_path))
            summaries_df = summary_df if summaries_df is None else summaries_df.unionByName(summary_df, allowMissingColumns=True)
            if include_samples:
                sample_df = sample_partitions(source_df, columns, max_sample_rows).withColumn("file_path", F.lit(source.file_path))
                samples_df = sample_df if samples_df is None else samples_df.unionByName(sample_df, allowMissingColumns=True)

        return join_statistics(self._spark(), summaries_df, samples_df, include_samples)

    def _read_partition_statistics_file(self, source: PartitionStatisticsSource) -> DataFrame:
        return self._spark().read.format(source.file_format).load(source.file_path)

    def _read_metadata_statistics(
        self,
        metadata_files: list[str],
        statistics_column: str,
        schema: StructType,
        metadata_file_to_added_paths: Optional[dict[str, set[str]]] = None,
    ) -> DataFrame:
        statistics_df = None
        for metadata_file in metadata_files:
            df = self._read_metadata_file_statistics(metadata_file, statistics_column, schema)
            if metadata_file_to_added_paths is not None:
                df = self._keep_added_paths(df, statistics_column, sorted(metadata_file_to_added_paths[metadata_file]))

            statistics_df = df if statistics_df is None else statistics_df.unionByName(df)

        return statistics_df

    def _read_metadata_file_statistics(self, metadata_file: str, statistics_column: str, schema: StructType) -> DataFrame:
        return (
            self._spark()
            .read.schema(schema)
            .option("multiLine", True)
            .json(metadata_file)
            .select(F.lit(metadata_file).alias("file"), statistics_column)
        )

    @staticmethod
    def _keep_added_paths(df: DataFrame, statistics_column: str, added_paths: list[str]) -> DataFrame:
        return df.withColumn(statistics_column, F.filter(statistics_column, lambda entry: entry["statistics-path"].isin(added_paths)))
