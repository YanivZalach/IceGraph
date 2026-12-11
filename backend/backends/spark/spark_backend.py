from pyspark.errors import AnalysisException

from backends.backend import IcebergBackend
from backends.errors import TableAnalysisError
from backends.spark.spark_catalog import SparkCatalog
from backends.spark.spark_data_files import SparkDataFiles
from backends.spark.spark_manifests import SparkManifests
from backends.spark.spark_metadata import SparkMetadata
from backends.spark.spark_partition_files import SparkPartitionFiles
from backends.spark.spark_snapshots import SparkSnapshots
from backends.spark.spark_statistics import SparkStatistics


class SparkBackend(SparkMetadata, SparkSnapshots, SparkManifests, SparkDataFiles, SparkStatistics, SparkPartitionFiles, SparkCatalog, IcebergBackend):
    @property
    def name(self) -> str:
        return "Spark"

    @property
    def analysis_errors(self) -> tuple[type[Exception], ...]:
        return (AnalysisException, TableAnalysisError)

    def close(self) -> None:
        self._sessions.close()
