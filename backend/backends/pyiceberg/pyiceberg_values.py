import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any, Optional
from uuid import UUID

from pydantic import SkipValidation
from pyiceberg.avro.file import AvroFile
from pyiceberg.io import InputFile
from pyiceberg.schema import Schema
from pyiceberg.types import (
    BinaryType,
    DateType,
    FixedType,
    IcebergType,
    ListType,
    MapType,
    StructType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
    TimestamptzType,
    UUIDType,
)

from backends.port_values import to_spark_binary
from base_classes.model import FrozenIceGraphModel

EPOCH_DATE = date(1970, 1, 1)
EPOCH_DATETIME = datetime(1970, 1, 1)
NANOS_PER_MICRO = 1000
TIMESTAMP_SECONDS_FORMAT = "%Y-%m-%d %H:%M:%S"
UTC_OFFSET_SUFFIX = "+00"
PRINTABLE_FIRST_BYTE = 0x20
PRINTABLE_LAST_BYTE = 0x7E
ESCAPED_PRINTABLE_BYTES = {0x22, 0x27, 0x5C}
COMPACT_SEPARATORS = (",", ":")
INT_FIELD = "int"
STRING_FIELD = "string"


class NanosecondDatetime(datetime):
    nanosecond: int = 0


class AvroRecords(FrozenIceGraphModel):
    avro_schema: Schema
    records: SkipValidation[list[dict[str, Any]]]


def read_avro_records(input_file: InputFile) -> AvroRecords:
    with AvroFile(input_file) as avro_file:
        schema = avro_file.schema
        records = [struct_to_dict(record, schema.as_struct()) for record in avro_file]

    return AvroRecords(avro_schema=schema, records=records)


def struct_to_dict(record: Any, struct_type: StructType) -> dict[str, Any]:
    return {field.name: convert_value(record[position], field.field_type) for position, field in enumerate(struct_type.fields)}


def convert_value(value: Any, iceberg_type: IcebergType) -> Any:
    if value is None:
        return None

    if isinstance(iceberg_type, StructType):
        return struct_to_dict(value, iceberg_type)

    if isinstance(iceberg_type, ListType):
        return [convert_value(item, iceberg_type.element_type) for item in value]

    if isinstance(iceberg_type, MapType):
        return {convert_value(key, iceberg_type.key_type): convert_value(item, iceberg_type.value_type) for key, item in value.items()}

    return _convert_primitive(value, iceberg_type)


def _convert_primitive(value: Any, iceberg_type: IcebergType) -> Any:
    if isinstance(iceberg_type, DateType):
        return EPOCH_DATE + timedelta(days=value)

    if isinstance(iceberg_type, TimestampType):
        return EPOCH_DATETIME + timedelta(microseconds=value)

    if isinstance(iceberg_type, TimestamptzType):
        return (EPOCH_DATETIME + timedelta(microseconds=value)).replace(tzinfo=UTC)

    if isinstance(iceberg_type, (TimestampNanoType, TimestamptzNanoType)):
        return _nanosecond_datetime(value, isinstance(iceberg_type, TimestamptzNanoType))

    if isinstance(iceberg_type, UUIDType):
        return str(value) if isinstance(value, UUID) else str(UUID(bytes=bytes(value)))

    if isinstance(iceberg_type, (BinaryType, FixedType)):
        return to_spark_binary(value)

    return value


def _nanosecond_datetime(nanos: int, with_utc: bool) -> NanosecondDatetime:
    micros = EPOCH_DATETIME + timedelta(microseconds=nanos // NANOS_PER_MICRO)
    timestamp = NanosecondDatetime(
        micros.year,
        micros.month,
        micros.day,
        micros.hour,
        micros.minute,
        micros.second,
        micros.microsecond,
        tzinfo=UTC if with_utc else None,
    )
    timestamp.nanosecond = nanos % NANOS_PER_MICRO

    return timestamp


def json_text(value: Any) -> str:
    return json.dumps(value, separators=COMPACT_SEPARATORS, ensure_ascii=False)


def json_field_text(value: Any) -> Optional[str]:
    if value is None:
        return None

    if isinstance(value, str):
        return value

    return json_text(value)


def partition_json(partition: Optional[dict[str, Any]]) -> str:
    if partition is None:
        return "{}"

    return _partition_json_value(partition)


def _partition_json_value(value: Any) -> str:
    if isinstance(value, dict):
        return "{" + ",".join(f"{json_text(str(key))}:{_partition_json_value(item)}" for key, item in value.items()) + "}"

    if isinstance(value, list):
        return "[" + ",".join(_partition_json_value(item) for item in value) + "]"

    if isinstance(value, Decimal):
        return json_text(float(value))

    if isinstance(value, datetime):
        return json_text(_timestamp_text(value))

    if isinstance(value, date):
        return json_text(value.isoformat())

    if isinstance(value, (bytes, bytearray)):
        return json_text(_blob_text(value))

    return json_text(value)


def _timestamp_text(value: datetime) -> str:
    fraction = f"{value.microsecond:06d}"
    if isinstance(value, NanosecondDatetime):
        fraction += f"{value.nanosecond:03d}"

    fraction = fraction.rstrip("0")
    text = value.strftime(TIMESTAMP_SECONDS_FORMAT) + (f".{fraction}" if fraction else "")

    return text + UTC_OFFSET_SUFFIX if value.tzinfo is not None else text


def _blob_text(value: bytes | bytearray) -> str:
    return "".join(
        chr(byte) if PRINTABLE_FIRST_BYTE <= byte <= PRINTABLE_LAST_BYTE and byte not in ESCAPED_PRINTABLE_BYTES else f"\\x{byte:02X}"
        for byte in value
    )


def optional_int(value: Any) -> Optional[int]:
    if isinstance(value, bool):
        return None

    if isinstance(value, int):
        return value

    if isinstance(value, str):
        try:
            return int(value.strip())

        except ValueError:
            return None

    return None


def optional_string(value: Any) -> Optional[str]:
    return json_field_text(value)


def project_entries(entries: Any, fields: dict[str, str]) -> Optional[list[dict[str, Any]]]:
    if not isinstance(entries, list):
        return None

    return [project_entry(entry, fields) for entry in entries]


def project_entry(entry: Any, fields: dict[str, str]) -> dict[str, Any]:
    entry = entry if isinstance(entry, dict) else {}

    return {name: _project_value(entry.get(name), kind) for name, kind in fields.items()}


def _project_value(value: Any, kind: str) -> Any:
    if kind == INT_FIELD:
        return optional_int(value)

    return optional_string(value)
