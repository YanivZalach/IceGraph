from typing import Optional

from backends.ports.manifests_port import DataFilesResult, ManifestsPort, ManifestsResult, ManifestToRead, SnapshotManifestList
from backends.spark import spark_data_files_read, spark_manifests_read
from backends.spark.spark_backend_base import SparkBackendBase


class SparkManifests(SparkBackendBase, ManifestsPort):
    def read_manifests(
        self,
        table_name: str,
        snapshots: list[SnapshotManifestList],
        ignore_manifests_from: Optional[str],
        limit: int,
    ) -> ManifestsResult:
        return spark_manifests_read.read_manifests(self._spark(), table_name, snapshots, ignore_manifests_from, limit)

    def read_data_files(self, table_name: str, manifests: list[ManifestToRead], limit: int) -> DataFilesResult:
        return spark_data_files_read.read_data_files(self._spark(), table_name, manifests, limit)
