from dataclasses import dataclass
from typing import Any

from backends.ports.catalog_port import DescriptionRow


@dataclass(frozen=True)
class ColumnInfo:
    path: str
    type_name: str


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
        columns[field["id"]] = ColumnInfo(path, type_string(field["type"]))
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
