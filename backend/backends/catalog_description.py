from typing import Any

from backends.ports.catalog_port import DescriptionRow, DescriptionSection, TableDescription
from base_classes.model import FrozenIceGraphModel
from collectors.utils import normalize_legacy_v1_metadata_dict

DETAILS_SECTION_TITLE = "Detailed Table Information"


class ColumnInfo(FrozenIceGraphModel):
    path: str
    type_name: str


class CatalogTableMetadata(FrozenIceGraphModel):
    location: str
    properties: dict[str, str]
    table_schema: dict[str, Any]
    partition_spec: dict[str, Any] | None
    columns: dict[int, ColumnInfo]


def type_string(iceberg_type: Any) -> str:
    if isinstance(iceberg_type, str):
        return iceberg_type

    kind = iceberg_type["type"]
    if kind == "struct":
        return "struct<" + ", ".join(f"{field['name']}: {type_string(field['type'])}" for field in iceberg_type["fields"]) + ">"

    if kind == "list":
        return f"list<{type_string(iceberg_type['element'])}>"

    if kind == "map":
        return f"map<{type_string(iceberg_type['key'])}, {type_string(iceberg_type['value'])}>"

    return str(kind)


def columns_by_id(fields: list[dict[str, Any]], prefix: str = "") -> dict[int, ColumnInfo]:
    columns: dict[int, ColumnInfo] = {}
    for field in fields:
        path = prefix + field["name"]
        columns[field["id"]] = ColumnInfo(path=path, type_name=type_string(field["type"]))
        columns.update(nested_columns(field["type"], path + "."))

    return columns


def nested_columns(iceberg_type: Any, prefix: str) -> dict[int, ColumnInfo]:
    if not isinstance(iceberg_type, dict):
        return {}

    kind = iceberg_type["type"]
    if kind == "struct":
        return columns_by_id(iceberg_type["fields"], prefix)

    if kind == "list":
        return nested_columns(iceberg_type["element"], prefix)

    if kind == "map":
        return {**nested_columns(iceberg_type["key"], prefix), **nested_columns(iceberg_type["value"], prefix)}

    return {}


def description_row(name: str, value: str, comment: str = "") -> DescriptionRow:
    return {"name": name, "value": value, "comment": comment}


def describe_partitioning(spec: dict[str, Any] | None, columns: dict[int, ColumnInfo]) -> list[DescriptionRow]:
    fields = [] if spec is None else spec["fields"]

    return [description_row(field["name"], f"{field['transform']}({columns[field['source-id']].path})") for field in fields]


def catalog_table_metadata(document: dict[str, Any]) -> CatalogTableMetadata:
    normalize_legacy_v1_metadata_dict(document)
    schema = _find_by_id(document.get("schemas", []), "schema-id", document.get("current-schema-id")) or {"type": "struct", "fields": []}

    return CatalogTableMetadata(
        location=document["location"],
        properties={key: str(value) for key, value in document.get("properties", {}).items()},
        table_schema=schema,
        partition_spec=_find_by_id(document.get("partition-specs", []), "spec-id", document.get("default-spec-id")),
        columns=columns_by_id(schema["fields"]),
    )


def describe_table_metadata(table_name: str, metadata: CatalogTableMetadata, include_properties: bool) -> TableDescription:
    details: DescriptionSection = {"title": DETAILS_SECTION_TITLE, "rows": _detail_rows(table_name, metadata, include_properties)}

    return TableDescription(
        column_rows=_column_rows(metadata),
        partition_rows=describe_partitioning(metadata.partition_spec, metadata.columns),
        sections=[details],
    )


def _find_by_id(candidates: list[dict[str, Any]], id_key: str, wanted_id: Any) -> dict[str, Any] | None:
    found = None
    for candidate in candidates:
        if candidate[id_key] == wanted_id:
            found = candidate
            break

    return found


def _column_rows(metadata: CatalogTableMetadata) -> list[DescriptionRow]:
    return [
        description_row(field["name"], metadata.columns[field["id"]].type_name, field.get("doc") or "") for field in metadata.table_schema["fields"]
    ]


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
