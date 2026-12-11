import copy
from typing import Any

from pyiceberg.typedef import Identifier

from backends.duckdb.duckdb_catalog_utils import CatalogTableMetadata, catalog_table_metadata, describe_table_metadata
from backends.ports.catalog_port import CatalogPort, TableDescription
from backends.pyiceberg.pyiceberg_backend_base import PyIcebergBackendBase

IDENTIFIER_SEPARATOR = "."


class PyIcebergCatalog(PyIcebergBackendBase, CatalogPort):
    def list_table_names(self) -> list[str]:
        catalog = self._catalog()
        table_names: set[str] = set()
        visited: set[Identifier] = set()
        pending_namespaces = list(catalog.list_namespaces())
        while pending_namespaces:
            namespace = tuple(pending_namespaces.pop())
            if namespace in visited:
                continue

            visited.add(namespace)
            table_names.update(IDENTIFIER_SEPARATOR.join(identifier) for identifier in catalog.list_tables(namespace))
            pending_namespaces.extend(_child_namespaces(catalog.list_namespaces(namespace), namespace))

        return sorted(table_names)

    def read_table_schema(self, table_name: str) -> dict[str, Any]:
        return self._load_catalog_metadata(table_name).schema

    def read_table_properties(self, table_name: str) -> dict[str, str]:
        return self._load_catalog_metadata(table_name).properties

    def describe_table(self, table_name: str, include_properties: bool) -> TableDescription:
        return describe_table_metadata(table_name, self._load_catalog_metadata(table_name), include_properties)

    def _load_catalog_metadata(self, table_name: str) -> CatalogTableMetadata:
        return catalog_table_metadata(copy.deepcopy(self._current_document(table_name).document))


def _child_namespaces(namespaces: list[Identifier], parent: Identifier) -> list[Identifier]:
    return [namespace for namespace in namespaces if len(namespace) > len(parent) and namespace[: len(parent)] == parent]
