from backends.ports.data_files_port import DataFilesPort, DataFilesResult, ManifestToRead
from backends.pyiceberg.pyiceberg_backend_base import PyIcebergBackendBase
from backends.pyiceberg.pyiceberg_data_files_utils import data_file_rows
from backends.pyiceberg.pyiceberg_values import AvroRecords, read_avro_records


class PyIcebergDataFiles(PyIcebergBackendBase, DataFilesPort):
    def read_data_files(self, table_name: str, manifests: list[ManifestToRead], limit: int) -> DataFilesResult:
        unique_manifests = list({manifest.path: manifest for manifest in manifests}.values())
        reads = self._read_each_file(table_name, [manifest.path for manifest in unique_manifests], self._read_manifest)
        manifest_errors = {path: [error] for path, error in reads.errors.items()}
        try:
            rows = data_file_rows(unique_manifests, reads.values_by_path, manifest_errors)

        except Exception as error:
            return DataFilesResult(rows=[], manifest_errors=manifest_errors, batch_error=error)

        return DataFilesResult(rows=rows[:limit], manifest_errors=manifest_errors)

    def _read_manifest(self, path: str) -> AvroRecords:
        return read_avro_records(self._io(path).new_input(path))
