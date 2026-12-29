import functools
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Optional

from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import ServerError
from pyiceberg.io import FileIO, load_file_io
from pyiceberg.table import Table

from backends.errors import TableAnalysisError
from base_classes.model import FrozenIceGraphModel
from icegraph_logger import logger

FILE_READ_WORKERS = 8
CACHED_DOCUMENTS = 16
UNREADABLE_METADATA_ERROR = "Table '{table_name}' is unreachable: its current metadata file can't be read: {metadata_file}"
NO_METADATA_ERROR = "Table '{table_name}' has no current metadata file."
UNLOADABLE_TABLE_ERROR = "Table '{table_name}' is unreachable: the catalog can't load its current metadata file."
TABLE_PATH_PROPERTIES = ["write.metadata.path", "write.data.path", "write.folder-storage.path", "write.object-storage.path"]
PATH_SEPARATOR = "/"


class CurrentDocument(FrozenIceGraphModel):
    file: str
    document: dict[str, Any]


class FileRead(FrozenIceGraphModel):
    value: Any
    error: Optional[str]


class FileReads(FrozenIceGraphModel):
    values_by_path: dict[str, Any]
    errors: dict[str, str]


class PyIcebergBackendBase:
    def __init__(self, catalog_name: str):
        self._catalog_name = catalog_name
        self._catalog_instance: Optional[Catalog] = None
        self._catalog_lock = threading.Lock()
        self._ios_by_location: dict[str, FileIO] = {}
        self._read_cached_document = functools.lru_cache(maxsize=CACHED_DOCUMENTS)(self._read_document)

    def _catalog(self) -> Catalog:
        with self._catalog_lock:
            if self._catalog_instance is None:
                self._catalog_instance = load_catalog(self._catalog_name)

            return self._catalog_instance

    def _current_metadata_file(self, table_name: str) -> str:
        table = self._load_table(table_name)
        self._remember_table_io(table)
        if not table.metadata_location:
            raise TableAnalysisError(NO_METADATA_ERROR.format(table_name=table_name))

        return table.metadata_location

    def _load_table(self, table_name: str) -> Table:
        try:
            return self._catalog().load_table(table_name)

        except (OSError, ValueError, ServerError) as error:
            raise TableAnalysisError(UNLOADABLE_TABLE_ERROR.format(table_name=table_name)) from error

    def _remember_table_io(self, table: Table) -> None:
        locations = [table.metadata.location] + [table.metadata.properties.get(name) for name in TABLE_PATH_PROPERTIES]
        if table.metadata_location:
            locations.append(table.metadata_location.rsplit(PATH_SEPARATOR, 1)[0])

        for location in locations:
            if location:
                self._ios_by_location[location.rstrip(PATH_SEPARATOR) + PATH_SEPARATOR] = table.io

    def _current_document(self, table_name: str) -> CurrentDocument:
        metadata_file = self._current_metadata_file(table_name)
        try:
            document = self._read_json_document(metadata_file)

        except Exception as error:
            raise TableAnalysisError(UNREADABLE_METADATA_ERROR.format(table_name=table_name, metadata_file=metadata_file)) from error

        if not isinstance(document, dict):
            raise TableAnalysisError(UNREADABLE_METADATA_ERROR.format(table_name=table_name, metadata_file=metadata_file))

        return CurrentDocument(file=metadata_file, document=document)

    def _io(self, path: str) -> FileIO:
        matched_location = ""
        for location in list(self._ios_by_location):
            if path.startswith(location) and len(location) > len(matched_location):
                matched_location = location

        if matched_location:
            return self._ios_by_location[matched_location]

        return load_file_io(self._catalog().properties, path)

    def _read_bytes(self, path: str) -> bytes:
        with self._io(path).new_input(path).open() as stream:
            return stream.read()

    def _read_json_document(self, path: str) -> Any:
        return self._read_cached_document(path)

    def _read_document(self, path: str) -> Any:
        return json.loads(self._read_bytes(path))

    def _optional_json_document(self, path: str) -> Optional[dict[str, Any]]:
        try:
            document = self._read_json_document(path)

        except json.JSONDecodeError:
            return None

        return document if isinstance(document, dict) else None

    def _read_each_file(self, table_name: str, paths: list[str], read_file: Callable[[str], Any]) -> FileReads:
        def read(path: str) -> FileRead:
            try:
                return FileRead(value=read_file(path), error=None)

            except Exception as error:
                logger.error(f"[{table_name}] Failed to read file {path}", exc_info=True)

                return FileRead(value=None, error=str(error))

        with ThreadPoolExecutor(max_workers=FILE_READ_WORKERS) as executor:
            reads = list(executor.map(read, paths))

        values_by_path = {}
        errors = {}
        for path, read in zip(paths, reads):
            if read.error is None:
                values_by_path[path] = read.value
            else:
                errors[path] = read.error

        return FileReads(values_by_path=values_by_path, errors=errors)
