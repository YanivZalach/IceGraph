from typing import Optional

from pydantic import SkipValidation
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from backends.ports.manifests_port import ManifestRow, ManifestsPort, ManifestsResult, SnapshotManifestList
from backends.spark.spark_backend_base import SparkBackendBase
from backends.spark.spark_utils import read_isolated
from base_classes.model import FrozenIceGraphModel

SNAPSHOT_TO_TIMESTAMP_SCHEMA = StructType(
    [
        StructField("lookup_snap_id", LongType(), False),
        StructField("added_snapshot_timestamp", StringType(), True),
    ]
)

MANIFEST_BASE_SCHEMA = StructType(
    [
        StructField("path", StringType(), False),
        StructField("added_snapshot_id", LongType(), False),
        StructField("snapshot_id", LongType(), False),
        StructField("first_row_id", LongType(), True),
    ]
)

MANIFEST_LIST_READ_SCHEMA = StructType(
    [
        StructField("manifest_path", StringType(), True),
        StructField("added_snapshot_id", LongType(), True),
        StructField("first_row_id", LongType(), True),
    ]
)


class _UnionedManifests(FrozenIceGraphModel):
    manifests_df: SkipValidation[DataFrame]
    snapshot_errors: dict[int, list[str]]


class SparkManifests(SparkBackendBase, ManifestsPort):
    def read_manifests(
        self,
        table_name: str,
        snapshots: list[SnapshotManifestList],
        ignore_manifests_from: Optional[str],
        limit: int,
    ) -> ManifestsResult:
        unioned = self._union_manifests_for_snapshots(table_name, snapshots)
        try:
            manifests_with_timestamps_df = self._enrich_manifests_with_timestamps(unioned.manifests_df, snapshots)
            valid_manifests_df = self._filter_ignored_manifests(manifests_with_timestamps_df, ignore_manifests_from)
            aggregated_manifests_df = self._aggregate_snapshots_by_manifests_sorted(valid_manifests_df)

            rows = aggregated_manifests_df.limit(limit).collect()

        except Exception as error:
            return ManifestsResult(rows=[], snapshot_errors=unioned.snapshot_errors, batch_error=error)

        manifest_rows: list[ManifestRow] = [row.asDict(recursive=True) for row in rows]

        return ManifestsResult(rows=manifest_rows, snapshot_errors=unioned.snapshot_errors)

    def _union_manifests_for_snapshots(self, table_name: str, snapshots: list[SnapshotManifestList]) -> _UnionedManifests:
        result = None
        snapshot_errors: dict[int, list[str]] = {}
        for snapshot in snapshots:
            isolated = read_isolated(
                table_name,
                snapshot.manifest_list_path,
                lambda: self._read_manifests_for_snapshot(snapshot.manifest_list_path, snapshot.snapshot_id),
            )
            if isolated.error is not None:
                snapshot_errors.setdefault(snapshot.snapshot_id, []).append(isolated.error)
                continue

            if result is None:
                result = isolated.data
            else:
                result = result.unionByName(isolated.data, allowMissingColumns=True)

        if result is None:
            result = self._spark().createDataFrame([], MANIFEST_BASE_SCHEMA)

        return _UnionedManifests(manifests_df=result.select(*(MANIFEST_BASE_SCHEMA.fieldNames())), snapshot_errors=snapshot_errors)

    def _read_manifests_for_snapshot(self, manifest_list_path: str, snapshot_id: int) -> DataFrame:
        return (
            self._spark()
            .read.format("avro")
            .schema(MANIFEST_LIST_READ_SCHEMA)
            .load(manifest_list_path)
            .select(
                F.col("manifest_path").alias("path"),
                F.col("added_snapshot_id"),
                F.lit(snapshot_id).alias("snapshot_id"),
                F.col("first_row_id"),
            )
        )

    def _enrich_manifests_with_timestamps(self, manifests_df: DataFrame, snapshots: list[SnapshotManifestList]) -> DataFrame:
        return manifests_df.join(
            self._snapshot_to_timestamp_df(snapshots),
            F.col("added_snapshot_id") == F.col("lookup_snap_id"),
            "left",
        )

    def _snapshot_to_timestamp_df(self, snapshots: list[SnapshotManifestList]) -> DataFrame:
        return self._spark().createDataFrame(
            [(snapshot.snapshot_id, snapshot.timestamp) for snapshot in snapshots],
            SNAPSHOT_TO_TIMESTAMP_SCHEMA,
        )

    def _filter_ignored_manifests(self, manifests_df: DataFrame, ignore_manifests_from: Optional[str]) -> DataFrame:
        if ignore_manifests_from is not None:
            manifests_to_ignore_df = self._spark().read.format("avro").load(ignore_manifests_from).select(F.col("manifest_path").alias("path"))
            manifests_df = manifests_df.join(manifests_to_ignore_df, on="path", how="left_anti")

        return manifests_df.select("path", "added_snapshot_id", "added_snapshot_timestamp", "snapshot_id", "first_row_id")

    @staticmethod
    def _aggregate_snapshots_by_manifests_sorted(manifests_df: DataFrame) -> DataFrame:
        return (
            manifests_df.groupBy("path", "added_snapshot_id", "added_snapshot_timestamp")
            .agg(
                F.collect_list("snapshot_id").alias("snapshot_ids"),
                F.collect_list(F.when(F.col("first_row_id").isNotNull(), F.struct("snapshot_id", "first_row_id"))).alias("snapshot_first_row_ids"),
            )
            .orderBy(F.desc("added_snapshot_timestamp"), F.asc("path"))
        )
