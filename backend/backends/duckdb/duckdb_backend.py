import duckdb

from backends.backend import IcebergBackend
from backends.duckdb.duckdb_catalog import DuckDbCatalog
from backends.duckdb.duckdb_data_files import DuckDbDataFiles
from backends.duckdb.duckdb_manifests import DuckDbManifests
from backends.duckdb.duckdb_metadata import DuckDbMetadata
from backends.duckdb.duckdb_partition_files import DuckDbPartitionFiles
from backends.duckdb.duckdb_snapshots import DuckDbSnapshots
from backends.duckdb.duckdb_statistics import DuckDbStatistics
from backends.errors import TableAnalysisError


class DuckDbBackend(
    DuckDbMetadata, DuckDbSnapshots, DuckDbManifests, DuckDbDataFiles, DuckDbStatistics, DuckDbPartitionFiles, DuckDbCatalog, IcebergBackend
):
    @property
    def name(self) -> str:
        return "DuckDB"

    @property
    def analysis_errors(self) -> tuple[type[Exception], ...]:
        return (duckdb.CatalogException, duckdb.BinderException, TableAnalysisError)

    def close(self) -> None:
        self._connections.close()
