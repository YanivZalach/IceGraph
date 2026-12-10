import re
from dataclasses import dataclass
from typing import Any

from backends.ports.catalog_port import DescriptionRow

DECIMAL_PATTERN = re.compile(r"^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$")
FIXED_PATTERN = re.compile(r"^fixed\[\d+\]$")
SIMPLE_TYPE_NAMES = {
    "long": "bigint",
    "timestamp": "timestamp_ntz",
    "timestamptz": "timestamp",
    "uuid": "string",
    "fixed": "binary",
}
PARAMETERIZED_TRANSFORM = re.compile(r"^(bucket|truncate)\[(\d+)\]$")
YEAR_MONTH_DAY_HOUR_NAMES = {"year": "years", "month": "months", "day": "days", "hour": "hours", "void": "alwaysNull"}


@dataclass(frozen=True)
class ColumnInfo:
    path: str
    type_name: str


def convert_iceberg_type(iceberg_type: Any) -> dict[str, Any] | str:
    if isinstance(iceberg_type, str):
        return simple_type_name(iceberg_type)

    kind = iceberg_type["type"]
    if kind == "struct":
        return {"type": "struct", "fields": [convert_iceberg_field(field) for field in iceberg_type["fields"]]}

    if kind == "list":
        return {
            "type": "list",
            "element-required": bool(iceberg_type["element-required"]),
            "element": convert_iceberg_type(iceberg_type["element"]),
        }

    if kind == "map":
        return {
            "type": "map",
            "key": convert_iceberg_type(iceberg_type["key"]),
            "value-required": bool(iceberg_type["value-required"]),
            "value": convert_iceberg_type(iceberg_type["value"]),
        }

    return str(kind)


def convert_iceberg_field(field: dict[str, Any]) -> dict[str, Any]:
    converted_field = {"name": field["name"], "required": bool(field["required"]), "type": convert_iceberg_type(field["type"])}

    doc = field.get("doc")
    if doc:
        converted_field["doc"] = doc

    return converted_field


def simple_type_name(iceberg_type: str) -> str:
    decimal = DECIMAL_PATTERN.match(iceberg_type)
    if decimal:
        return f"decimal({decimal.group(1)},{decimal.group(2)})"

    if FIXED_PATTERN.match(iceberg_type):
        return "binary"

    return SIMPLE_TYPE_NAMES.get(iceberg_type, iceberg_type)


def simple_string(converted_type: dict[str, Any] | str) -> str:
    if isinstance(converted_type, str):
        return converted_type

    kind = converted_type["type"]
    if kind == "struct":
        return "struct<" + ",".join(f"{field['name']}:{simple_string(field['type'])}" for field in converted_type["fields"]) + ">"

    if kind == "list":
        return f"array<{simple_string(converted_type['element'])}>"

    return f"map<{simple_string(converted_type['key'])},{simple_string(converted_type['value'])}>"


def columns_by_id(fields: list[dict[str, Any]], prefix: str = "") -> dict[int, ColumnInfo]:
    columns: dict[int, ColumnInfo] = {}
    for field in fields:
        path = prefix + field["name"]
        columns[field["id"]] = ColumnInfo(path, simple_string(convert_iceberg_type(field["type"])))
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


def describe_transform(transform: str, column: str) -> str:
    if transform == "identity":
        return column

    parameterized = PARAMETERIZED_TRANSFORM.match(transform)
    if parameterized:
        name, width = parameterized.groups()

        return f"bucket({width}, {column})" if name == "bucket" else f"truncate({column}, {width})"

    return f"{YEAR_MONTH_DAY_HOUR_NAMES.get(transform, transform)}({column})"


def describe_partitioning(spec: dict[str, Any] | None, columns: dict[int, ColumnInfo]) -> list[DescriptionRow]:
    fields = [] if spec is None else spec["fields"]
    if not fields:
        return []

    if all(field["transform"] == "identity" for field in fields):
        rows: list[DescriptionRow] = []
        for field in fields:
            column = columns[field["source-id"]]
            rows.append({"name": column.path, "value": column.type_name, "comment": ""})

        return rows

    return [
        {"name": f"Part {index}", "value": describe_transform(field["transform"], columns[field["source-id"]].path), "comment": ""}
        for index, field in enumerate(fields)
    ]


def describe_sort_order(sort_order: dict[str, Any] | None, columns: dict[int, ColumnInfo]) -> str | None:
    fields = [] if sort_order is None else sort_order["fields"]
    if not fields:
        return None

    terms = []
    for field in fields:
        term = describe_transform(field["transform"], columns[field["source-id"]].path)
        terms.append(f"{term} {field['direction'].upper()} NULLS {field['null-order'].replace('nulls-', '').upper()}")

    return ", ".join(terms)
