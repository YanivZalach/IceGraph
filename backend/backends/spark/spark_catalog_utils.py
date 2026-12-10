from typing import Any

from pyspark.sql.types import ArrayType, DataType, MapType, StructField, StructType


def convert_type(data_type: DataType) -> dict[str, Any] | str:
    if isinstance(data_type, StructType):
        return {"type": "struct", "fields": [convert_field(field) for field in data_type.fields]}

    if isinstance(data_type, ArrayType):
        return {"type": "list", "element-required": not data_type.containsNull, "element": convert_type(data_type.elementType)}

    if isinstance(data_type, MapType):
        return {
            "type": "map",
            "key": convert_type(data_type.keyType),
            "value-required": not data_type.valueContainsNull,
            "value": convert_type(data_type.valueType),
        }

    return data_type.simpleString()


def convert_field(field: StructField) -> dict[str, Any]:
    converted_field = {"name": field.name, "required": not field.nullable, "type": convert_type(field.dataType)}

    comment = field.metadata.get("comment")
    if comment:
        converted_field["doc"] = comment

    return converted_field
