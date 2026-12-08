import re
from dataclasses import dataclass
from typing import Any

from backends.duckdb.duckdb_catalog_types import convert_iceberg_type, simple_string
from backends.ports.catalog_port import DescriptionRow

PARAMETERIZED_TRANSFORM = re.compile(r"^(bucket|truncate)\[(\d+)\]$")
YEAR_MONTH_DAY_HOUR_NAMES = {"year": "years", "month": "months", "day": "days", "hour": "hours", "void": "alwaysNull"}


@dataclass(frozen=True)
class ColumnInfo:
    path: str
    type_name: str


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
