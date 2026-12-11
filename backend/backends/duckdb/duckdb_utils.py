from datetime import UTC, datetime, timedelta
from typing import Any, Iterable, Optional

from arrow import Arrow

UTC_TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
MANIFEST_ENTRY_STATUS_DELETED = 2
DATA_FILE_CONTENT_DATA = 0
QUERY_POSITION_MARKER = "\n\nLINE "
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MICROSECOND = timedelta(microseconds=1)


def sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def sql_optional_string(value: Optional[str]) -> str:
    return "NULL" if value is None else sql_string(value)


def sql_int(value: int) -> str:
    return str(int(value))


def sql_optional_int(value: Optional[int]) -> str:
    return "NULL" if value is None else sql_int(value)


def sql_string_list(values: Iterable[str]) -> str:
    return "[" + ", ".join(sql_string(value) for value in values) + "]"


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def avro_probe_sql(path: str) -> str:
    return f"SELECT 1 FROM read_avro({sql_string_list([path])}) LIMIT 0"


def parquet_probe_sql(path: str) -> str:
    return f"SELECT 1 FROM read_parquet({sql_string_list([path])}) LIMIT 0"


def text_probe_sql(path: str) -> str:
    return f"SELECT length(content) FROM read_text({sql_string(path)})"


def without_query_position(message: str) -> str:
    return message.split(QUERY_POSITION_MARKER, 1)[0]


def utc_timestamp_string(naive_utc_timestamp: str) -> str:
    return f"strftime(({naive_utc_timestamp})::TIMESTAMP, '{UTC_TIMESTAMP_FORMAT}')"


def epoch_millis_utc_string(epoch_millis: str) -> str:
    return f"strftime(make_timestamp(({epoch_millis})::BIGINT * 1000), '{UTC_TIMESTAMP_FORMAT}')"


def utc_cutoff_string(cutoff: Arrow) -> str:
    return cutoff.to("utc").datetime.strftime(UTC_TIMESTAMP_FORMAT)


def cutoff_micros(cutoff: Arrow) -> int:
    return (cutoff.datetime - EPOCH) // MICROSECOND


def format_epoch_millis(timestamp_ms: int) -> str:
    return (EPOCH + timedelta(milliseconds=timestamp_ms)).strftime(UTC_TIMESTAMP_FORMAT)


def map_to_key_value_list(value: Optional[dict[Any, Any]]) -> Optional[list[dict[str, Any]]]:
    if value is None:
        return None

    return [{"key": key, "value": to_spark_binary(item)} for key, item in value.items()]


def to_spark_binary(value: Any) -> Any:
    if isinstance(value, bytes):
        return bytearray(value)

    return value


def to_spark_value(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: to_spark_value(item) for key, item in value.items()}

    if isinstance(value, list):
        return [to_spark_value(item) for item in value]

    return to_spark_binary(value)
