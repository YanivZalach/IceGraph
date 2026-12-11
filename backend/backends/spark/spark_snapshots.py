from typing import Optional

import arrow
from pyspark.sql import DataFrame, functions as F

from backends.ports.snapshots_port import SnapshotLookup, SnapshotMapRow, SnapshotRow, SnapshotsPort
from backends.spark.spark_backend_base import SparkBackendBase
from backends.spark.spark_utils import column_to_string_utc


class SparkSnapshots(SparkBackendBase, SnapshotsPort):
    def list_snapshots(self, table_name: str, start_cutoff: arrow.Arrow, end_cutoff: arrow.Arrow, max_rows: int) -> list[SnapshotRow]:
        snapshots_df = self._query_snapshots_df(table_name, start_cutoff, end_cutoff).limit(max_rows)

        return [row.asDict(recursive=True) for row in snapshots_df.collect()]

    def _query_snapshots_df(self, table_name: str, start_cutoff: arrow.Arrow, end_cutoff: arrow.Arrow) -> DataFrame:
        spark = self._spark()

        return (
            spark.sql(f"SELECT * FROM {table_name}.snapshots ORDER BY committed_at DESC")
            .filter(F.col("committed_at") >= F.lit(str(start_cutoff)))
            .filter(F.col("committed_at") <= F.lit(str(end_cutoff)))
            .withColumn("committed_at", column_to_string_utc(spark, "committed_at"))
            .select("manifest_list", "snapshot_id", "committed_at", "parent_id", "operation", "summary")
        )

    def find_snapshot(self, table_name: str, snapshot_id: int) -> Optional[SnapshotLookup]:
        spark = self._spark()

        row = (
            spark.sql(f"""
        SELECT committed_at, parent_id
        FROM {table_name}.snapshots
        WHERE snapshot_id = {snapshot_id}
    """)
            .withColumn("committed_at", column_to_string_utc(spark, "committed_at"))
            .first()
        )

        if not row:
            return None

        return SnapshotLookup(committed_at=row.committed_at, parent_id=row.parent_id)

    def find_manifest_list(self, table_name: str, snapshot_id: int) -> Optional[str]:
        row = (
            self._spark()
            .sql(f"""
            SELECT manifest_list
            FROM {table_name}.snapshots
            WHERE snapshot_id = {snapshot_id}
        """)
            .first()
        )

        if not row:
            return None

        return row["manifest_list"]

    def snapshot_exists(self, table_name: str, snapshot_id: int) -> bool:
        return self._snapshot_map_df(table_name).filter(F.col("snapshot_id") == snapshot_id).count() > 0

    def list_snapshot_map(self, table_name: str, before_snapshot_id: Optional[int], max_rows: int) -> list[SnapshotMapRow]:
        spark = self._spark()
        snapshots_df = self._snapshot_map_df(table_name)

        if before_snapshot_id is not None:
            snapshots_df = _filter_older_than_snapshot(snapshots_df, before_snapshot_id)

        df = (
            snapshots_df.orderBy(F.col("snapshot_timestamp").desc(), F.col("snapshot_id").desc())
            .withColumn("snapshot_timestamp", column_to_string_utc(spark, "snapshot_timestamp"))
            .limit(max_rows)
        )

        return [row.asDict(recursive=True) for row in df.collect()]

    def _snapshot_map_df(self, table_name: str) -> DataFrame:
        return self._spark().sql(f"""
        SELECT
            committed_at AS snapshot_timestamp,
            snapshot_id,
            operation
        FROM {table_name}.snapshots
    """)


def _filter_older_than_snapshot(snapshots_df: DataFrame, before_snapshot_id: int) -> DataFrame:
    before_snapshot_df = snapshots_df.filter(F.col("snapshot_id") == before_snapshot_id).select(
        F.col("snapshot_timestamp").alias("before_snapshot_timestamp")
    )

    return (
        snapshots_df.crossJoin(before_snapshot_df)
        .filter(
            (F.col("snapshot_timestamp") < F.col("before_snapshot_timestamp"))
            | ((F.col("snapshot_timestamp") == F.col("before_snapshot_timestamp")) & (F.col("snapshot_id") < before_snapshot_id))
        )
        .drop("before_snapshot_timestamp")
    )
