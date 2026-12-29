from contextlib import suppress
from typing import TypedDict, Union

import arrow

from base_classes.base_file import BaseFile
from base_classes.model import ModelDataError
from base_classes.utils import format_byte_count
from icegraph_logger import logger


class FormattedPartitionValue(TypedDict):
    name: str
    value: Union[bool, int, str, None]
    formatted_value: str


def format_partition(partition_dict: dict) -> list[FormattedPartitionValue]:
    partition = []
    for key, value in (partition_dict or {}).items():
        if value is not None and not isinstance(value, (bool, int, str)):
            value = str(value)

        formatted_value = "null" if value is None else str(value)
        if key.endswith("_hour") and isinstance(value, int) and not isinstance(value, bool):
            with suppress(Exception):
                formatted_value = arrow.Arrow.utcfromtimestamp(value * 3600).format("YYYY-MM-DD HH:00 UTC")

        partition.append({"name": key, "value": value, "formatted_value": formatted_value})

    return partition


def report_skipped_record(pointing_files: list[BaseFile], errors: dict[str, list[str]], record_name: str, error: ModelDataError) -> None:
    message = f"Skipped {record_name}: {error}"
    logger.error(message)
    for pointing_file in pointing_files:
        pointing_file.errors.append(message)

    if not pointing_files:
        errors.setdefault(record_name, []).append(message)


def format_statistics_entry_sizes(entry: dict) -> dict:
    return {key: format_byte_count(value) if key.endswith("-in-bytes") else value for key, value in entry.items()}


def normalize_legacy_v1_metadata_dict(metadata: dict) -> None:
    if "schema" in metadata and "schemas" not in metadata:
        metadata["schemas"] = [{"schema-id": 0, **metadata["schema"]}]
        metadata.setdefault("current-schema-id", metadata["schemas"][0]["schema-id"])

    if "partition-spec" in metadata and "partition-specs" not in metadata:
        metadata["partition-specs"] = [{"spec-id": 0, "fields": metadata["partition-spec"]}]
        metadata.setdefault("default-spec-id", 0)
