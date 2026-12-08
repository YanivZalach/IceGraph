import re
from typing import Any

DECIMAL_PATTERN = re.compile(r"^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$")
FIXED_PATTERN = re.compile(r"^fixed\[\d+\]$")
SIMPLE_TYPE_NAMES = {
    "long": "bigint",
    "timestamp": "timestamp_ntz",
    "timestamptz": "timestamp",
    "uuid": "string",
    "fixed": "binary",
}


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
