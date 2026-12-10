from typing import Any, Iterable, Optional

UTC_TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S.%f"


def sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def sql_optional_string(value: Optional[str]) -> str:
    return "NULL" if value is None else sql_string(value)


def sql_int(value: int) -> str:
    return str(int(value))


def sql_string_list(values: Iterable[str]) -> str:
    return "[" + ", ".join(sql_string(value) for value in values) + "]"


def sql_table_name(table_name: str) -> str:
    return sql_string(table_name)


def utc_timestamp_string(naive_utc_timestamp: str) -> str:
    return f"strftime(({naive_utc_timestamp})::TIMESTAMP, '{UTC_TIMESTAMP_FORMAT}')"


def epoch_millis_utc_string(epoch_millis: str) -> str:
    return f"strftime(make_timestamp(({epoch_millis})::BIGINT * 1000), '{UTC_TIMESTAMP_FORMAT}')"


def map_to_key_value_list(value: Optional[dict[Any, Any]]) -> Optional[list[dict[str, Any]]]:
    if value is None:
        return None

    return [{"key": key, "value": to_spark_binary(item)} for key, item in value.items()]


def to_spark_binary(value: Any) -> Any:
    if isinstance(value, bytes):
        return bytearray(value)

    return value
