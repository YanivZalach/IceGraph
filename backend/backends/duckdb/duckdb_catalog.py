import json
from dataclasses import dataclass
from typing import Any

from backends.duckdb.duckdb_backend_base import DuckDbBackendBase
from backends.duckdb.duckdb_catalog_utils import ColumnInfo, columns_by_id, describe_partitioning, description_row
from backends.ports.catalog_port import CatalogPort, DescriptionRow, DescriptionSection, TableDescription
from collectors.utils import normalize_legacy_v1_metadata_dict
from env import Env

ICEBERG_DATABASE_TYPE = "iceberg"
DETAILS_SECTION_TITLE = "Detailed Table Information"


@dataclass(frozen=True)
class CatalogTableMetadata:
    location: str
    properties: dict[str, str]
    schema: dict[str, Any]
    partition_spec: dict[str, Any] | None
    columns: dict[int, ColumnInfo]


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
        metadata = self._load_catalog_metadata(table_name)
        details: DescriptionSection = {"title": DETAILS_SECTION_TITLE, "rows": _detail_rows(table_name, metadata, include_properties)}

        return TableDescription(
            column_rows=_column_rows(metadata),
            partition_rows=describe_partitioning(metadata.partition_spec, metadata.columns),
            sections=[details],
        )

    def _load_catalog_metadata(self, table_name: str) -> CatalogTableMetadata:
        row = self._query_table_response(table_name, "metadata::JSON::VARCHAR AS document")
        document = json.loads(row["document"]) if row else {}
        normalize_legacy_v1_metadata_dict(document)
        schema = _find_by_id(document.get("schemas", []), "schema-id", document.get("current-schema-id")) or {"type": "struct", "fields": []}

        return CatalogTableMetadata(
            location=document["location"],
            properties={key: str(value) for key, value in document.get("properties", {}).items()},
            schema=schema,
            partition_spec=_find_by_id(document.get("partition-specs", []), "spec-id", document.get("default-spec-id")),
            columns=columns_by_id(schema["fields"]),
        )


def _find_by_id(candidates: list[dict[str, Any]], id_key: str, wanted_id: Any) -> dict[str, Any] | None:
    found = None
    for candidate in candidates:
        if candidate[id_key] == wanted_id:
            found = candidate
            break

    return found


def _column_rows(metadata: CatalogTableMetadata) -> list[DescriptionRow]:
    return [description_row(field["name"], metadata.columns[field["id"]].type_name, field.get("doc") or "") for field in metadata.schema["fields"]]


def _detail_rows(table_name: str, metadata: CatalogTableMetadata, include_properties: bool) -> list[DescriptionRow]:
    rows = [description_row("Name", table_name)]
    comment = metadata.properties.get("comment")
    if comment:
        rows.append(description_row("Comment", comment))
    rows.append(description_row("Location", metadata.location))
    rows.append(description_row("Provider", "iceberg"))
    owner = metadata.properties.get("owner")
    if owner:
        rows.append(description_row("Owner", owner))
    if include_properties:
        joined = ",".join(f"{key}={value}" for key, value in metadata.properties.items())
        rows.append(description_row("Table Properties", f"[{joined}]"))

    return rows
