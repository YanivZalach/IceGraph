import json
from dataclasses import dataclass
from typing import Any

from backends.duckdb.duckdb_backend_base import DuckDbBackendBase
from backends.duckdb.duckdb_catalog_partitioning import ColumnInfo, columns_by_id, describe_partitioning, describe_sort_order
from backends.duckdb.duckdb_catalog_types import convert_iceberg_type
from backends.duckdb.sql import sql_table_name
from backends.ports.catalog_port import CatalogPort, DescriptionRow, DescriptionSection, TableDescription
from collectors.utils import normalize_legacy_v1_metadata_dict
from env import Env

ICEBERG_DATABASE_TYPE = "iceberg"
RESERVED_PROPERTIES = {"owner", "comment"}
NO_SNAPSHOT_ID = -1


@dataclass(frozen=True)
class TableMetadata:
    location: str
    format_version: int
    properties: dict[str, str]
    schema: dict[str, Any]
    partition_spec: dict[str, Any] | None
    sort_order: dict[str, Any] | None
    current_snapshot_id: int | None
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
        return convert_iceberg_type(self._read_table_metadata(table_name).schema)

    def read_table_properties(self, table_name: str) -> dict[str, str]:
        return self._spark_style_properties(self._read_table_metadata(table_name))

    def describe_table(self, table_name: str, include_properties: bool) -> TableDescription:
        metadata = self._read_table_metadata(table_name)
        column_rows: list[DescriptionRow] = []
        for field in metadata.schema["fields"]:
            column_rows.append({"name": field["name"], "value": metadata.columns[field["id"]].type_name, "comment": field.get("doc") or ""})

        information: list[DescriptionRow] = [{"name": "Name", "value": table_name, "comment": ""}]
        comment = metadata.properties.get("comment")
        if comment:
            information.append({"name": "Comment", "value": comment, "comment": ""})
        information.append({"name": "Location", "value": metadata.location, "comment": ""})
        information.append({"name": "Provider", "value": "iceberg", "comment": ""})
        owner = metadata.properties.get("owner")
        if owner:
            information.append({"name": "Owner", "value": owner, "comment": ""})
        if include_properties:
            properties = self._spark_style_properties(metadata)
            joined = ",".join(f"{key}={value}" for key, value in properties.items())
            information.append({"name": "Table Properties", "value": f"[{joined}]", "comment": ""})

        sections: list[DescriptionSection] = [{"title": "Detailed Table Information", "rows": information}]

        return TableDescription(
            column_rows=column_rows,
            partition_rows=describe_partitioning(metadata.partition_spec, metadata.columns),
            sections=sections,
        )

    def _spark_style_properties(self, metadata: TableMetadata) -> dict[str, str]:
        properties = {key: value for key, value in metadata.properties.items() if key not in RESERVED_PROPERTIES}
        file_format = properties.get("write.format.default", "parquet").lower()
        properties["current-snapshot-id"] = "none" if metadata.current_snapshot_id is None else str(metadata.current_snapshot_id)
        properties["format"] = f"iceberg/{file_format}"
        properties["format-version"] = str(metadata.format_version)
        sort_order = describe_sort_order(metadata.sort_order, metadata.columns)
        if sort_order is not None:
            properties["sort-order"] = sort_order

        return dict(sorted(properties.items()))

    def _read_table_metadata(self, table_name: str) -> TableMetadata:
        row = self._query_one(f"SELECT metadata::JSON::VARCHAR AS document FROM iceberg_load_table_response({sql_table_name(table_name)})")
        document = json.loads(row["document"]) if row else {}
        normalize_legacy_v1_metadata_dict(document)
        schema = {"type": "struct", "fields": []}
        for candidate in document.get("schemas", []):
            if candidate["schema-id"] == document.get("current-schema-id"):
                schema = candidate
                break

        partition_spec = None
        for candidate in document.get("partition-specs", []):
            if candidate["spec-id"] == document.get("default-spec-id"):
                partition_spec = candidate
                break

        sort_order = None
        for candidate in document.get("sort-orders", []):
            if candidate["order-id"] == document.get("default-sort-order-id"):
                sort_order = candidate
                break

        snapshot_id = document.get("current-snapshot-id")

        return TableMetadata(
            location=document["location"],
            format_version=document["format-version"],
            properties={key: str(value) for key, value in document.get("properties", {}).items()},
            schema=schema,
            partition_spec=partition_spec,
            sort_order=sort_order,
            current_snapshot_id=None if snapshot_id is None or snapshot_id == NO_SNAPSHOT_ID else snapshot_id,
            columns=columns_by_id(schema["fields"]),
        )
