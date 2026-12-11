from abc import abstractmethod

from backends.ports.catalog_port import CatalogPort
from backends.ports.data_files_port import DataFilesPort
from backends.ports.manifests_port import ManifestsPort
from backends.ports.metadata_port import MetadataPort
from backends.ports.partition_files_port import PartitionFilesPort
from backends.ports.snapshots_port import SnapshotsPort
from backends.ports.statistics_port import StatisticsPort


class IcebergBackend(MetadataPort, SnapshotsPort, ManifestsPort, DataFilesPort, StatisticsPort, PartitionFilesPort, CatalogPort):
    @property
    @abstractmethod
    def name(self) -> str:
        pass

    @property
    @abstractmethod
    def analysis_errors(self) -> tuple[type[Exception], ...]:
        pass

    @abstractmethod
    def close(self) -> None:
        pass
