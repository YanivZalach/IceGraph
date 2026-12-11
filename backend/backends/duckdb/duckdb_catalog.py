import json
from typing import Any

from backends.duckdb.duckdb_backend_base import DuckDbBackendBase
from backends.duckdb.duckdb_catalog_utils import CatalogTableMetadata, catalog_table_metadata, describe_table_metadata
from backends.ports.catalog_port import CatalogPort, TableDescription
from env import Env

ICEBERG_DATABASE_TYPE = "iceberg"


class DuckDbCatalog(DuckDbBackendBase, CatalogPort):
    def list_table_names(self) -> list[str]:
        type_filter = "" if Env.INCLUDE_NONE_ICEBERG_CATALOGS else f"AND databases.type = '{ICEBERG_DATABASE_TYPE}'"
        rows = self._query(f"""
            SELECT tables.database_name || '.' || tables.schema_name || '.' || tables.table_name AS table_name
            FROM duckdb_tables() AS tables
            JOIN duckdb_databases() AS databases ON databases.database_name = tables.database_name
            WHERE NOT databases.internal
              AND NOT (databases.type = 'duckdb' AND databases.path IS NULL)
              {type_filter}
              AND NOT tables.internal AND NOT tables.temporary
        """)
        current_database = self._query_one("SELECT current_database() AS name")
        prefix = f"{current_database['name']}." if current_database else ""

        return sorted(row["table_name"].removeprefix(prefix) for row in rows)

    def read_table_schema(self, table_name: str) -> dict[str, Any]:
        return self._load_catalog_metadata(table_name).schema

    def read_table_properties(self, table_name: str) -> dict[str, str]:
        return self._load_catalog_metadata(table_name).properties

    def describe_table(self, table_name: str, include_properties: bool) -> TableDescription:
        return describe_table_metadata(table_name, self._load_catalog_metadata(table_name), include_properties)

    def _load_catalog_metadata(self, table_name: str) -> CatalogTableMetadata:
        row = self._query_table_response(table_name, "metadata::JSON::VARCHAR AS document")

        return catalog_table_metadata(json.loads(row["document"]) if row else {})
