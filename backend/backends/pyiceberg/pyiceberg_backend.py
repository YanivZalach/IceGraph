from pyiceberg.exceptions import NoSuchIdentifierError, NoSuchNamespaceError, NoSuchTableError

from backends.backend import IcebergBackend
from backends.errors import TableAnalysisError
from backends.pyiceberg.pyiceberg_catalog import PyIcebergCatalog
from backends.pyiceberg.pyiceberg_data_files import PyIcebergDataFiles
from backends.pyiceberg.pyiceberg_manifests import PyIcebergManifests
from backends.pyiceberg.pyiceberg_metadata import PyIcebergMetadata
from backends.pyiceberg.pyiceberg_partition_files import PyIcebergPartitionFiles
from backends.pyiceberg.pyiceberg_snapshots import PyIcebergSnapshots
from backends.pyiceberg.pyiceberg_statistics import PyIcebergStatistics


class PyIcebergBackend(
    PyIcebergMetadata,
    PyIcebergSnapshots,
    PyIcebergManifests,
    PyIcebergDataFiles,
    PyIcebergStatistics,
    PyIcebergPartitionFiles,
    PyIcebergCatalog,
    IcebergBackend,
):
    @property
    def name(self) -> str:
        return "PyIceberg"

    @property
    def analysis_errors(self) -> tuple[type[Exception], ...]:
        return (NoSuchTableError, NoSuchNamespaceError, NoSuchIdentifierError, TableAnalysisError)

    def close(self) -> None:
        pass
