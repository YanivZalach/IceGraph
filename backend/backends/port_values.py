from datetime import UTC, datetime, timedelta
from typing import Any, Optional

from arrow import Arrow

UTC_TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
MANIFEST_ENTRY_STATUS_DELETED = 2
DATA_FILE_CONTENT_DATA = 0
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MICROSECOND = timedelta(microseconds=1)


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
