from typing import List

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


def summarize_partition_statistics(partition_statistics_df: DataFrame, columns: List[str]) -> DataFrame:
    partition_statistics_df = _add_missing_delete_columns(partition_statistics_df, columns)

    return partition_statistics_df.agg(
        F.struct(
            F.count("*").alias("partitions_count"),
            _partitions_with_deletes().alias("partitions_with_deletes"),
            _partition_distribution().alias("partition_distribution"),
        ).alias("summary")
    )


def _add_missing_delete_columns(partition_statistics_df: DataFrame, columns: List[str]) -> DataFrame:
    for column in ["position_delete_file_count", "equality_delete_file_count", "dv_count"]:
        if column not in columns:
            partition_statistics_df = partition_statistics_df.withColumn(column, F.lit(0))

    return partition_statistics_df


def _partitions_with_deletes() -> Column:
    return F.count(
        F.when(
            (F.coalesce(F.col("position_delete_file_count"), F.lit(0)) > 0)
            | (F.coalesce(F.col("equality_delete_file_count"), F.lit(0)) > 0)
            | (F.coalesce(F.col("dv_count"), F.lit(0)) > 0),
            1,
        )
    )


def sample_partitions(partition_statistics_df: DataFrame, columns: List[str], max_sample_rows: int) -> DataFrame:
    sample_df = partition_statistics_df
    if "last_updated_at" in columns:
        sample_df = sample_df.orderBy(F.desc_nulls_last("last_updated_at"))

    sample_df = sample_df.limit(max_sample_rows).select(F.struct("*").alias("partition_row"))

    return sample_df.agg(F.collect_list("partition_row").alias("sampled_partitions"))


def join_statistics(spark: SparkSession, summaries_df: DataFrame | None, samples_df: DataFrame | None, include_samples: bool) -> DataFrame:
    if summaries_df is None:
        return spark.createDataFrame([], StructType([]))

    return summaries_df.join(samples_df, on="file_path", how="left") if include_samples else summaries_df


def _partition_distribution() -> Column:
    distribution = [_min_avg_max(F.col(column)).alias(column) for column in ["data_record_count", "total_data_file_size_in_bytes", "data_file_count"]]

    average_data_file_size = F.when(F.col("data_file_count") > 0, F.col("total_data_file_size_in_bytes") / F.col("data_file_count"))
    distribution.append(_min_avg_max(average_data_file_size).alias("average_data_file_size_in_bytes"))

    return F.struct(*distribution)


def _min_avg_max(value: Column) -> Column:
    return F.struct(F.min(value).alias("min"), F.avg(value).alias("avg"), F.max(value).alias("max"))
