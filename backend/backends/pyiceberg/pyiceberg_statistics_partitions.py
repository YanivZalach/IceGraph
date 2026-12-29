import io

import pyarrow.orc as orc
import pyarrow.parquet as pq

from backends.ports.statistics_port import PartitionStatisticsReadResult, PartitionStatisticsSource
from backends.pyiceberg.pyiceberg_backend_base import PyIcebergBackendBase
from backends.pyiceberg.pyiceberg_statistics_utils import (
    AVRO_FORMAT,
    FORMAT_ORDER,
    PARQUET_FORMAT,
    UNSUPPORTED_FORMAT_ERROR,
    SampleOptions,
    StatisticsFile,
    partition_statistics_rows,
)
from backends.pyiceberg.pyiceberg_values import read_avro_records
from icegraph_logger import logger


class PyIcebergPartitionStatistics(PyIcebergBackendBase):
    def read_partition_statistics(
        self,
        table_name: str,
        sources: list[PartitionStatisticsSource],
        include_samples: bool,
        max_sample_rows: int,
    ) -> PartitionStatisticsReadResult:
        try:
            return self._read_statistics(table_name, sources, SampleOptions(include_samples=include_samples, max_sample_rows=max_sample_rows))

        except Exception as error:
            logger.error(f"[{table_name}] Partition statistics batch read error", exc_info=True)

            return PartitionStatisticsReadResult(rows=[], batch_error=str(error))

    def _read_statistics(self, table_name: str, sources: list[PartitionStatisticsSource], samples: SampleOptions) -> PartitionStatisticsReadResult:
        format_by_path = {source.file_path: source.file_format for source in sources}
        file_errors = {
            path: UNSUPPORTED_FORMAT_ERROR.format(file_format=file_format)
            for path, file_format in format_by_path.items()
            if file_format not in FORMAT_ORDER
        }
        paths = [path for path in format_by_path if path not in file_errors]
        reads = self._read_each_file(table_name, paths, lambda path: self._read_statistics_file(path, format_by_path[path]))
        file_errors.update(reads.errors)
        rows = partition_statistics_rows(format_by_path, reads.values_by_path, samples)

        return PartitionStatisticsReadResult(rows=rows, file_errors=file_errors)

    def _read_statistics_file(self, path: str, file_format: str) -> StatisticsFile:
        if file_format == AVRO_FORMAT:
            records = read_avro_records(self._io(path).new_input(path))

            return StatisticsFile(columns=[field.name for field in records.avro_schema.fields], rows=records.records)

        source = io.BytesIO(self._read_bytes(path))
        table = pq.read_table(source) if file_format == PARQUET_FORMAT else orc.ORCFile(source).read()

        return StatisticsFile(columns=table.column_names, rows=table.to_pylist())
