from backends.backend_provider import get_backend
import functools
import inspect
import time

import arrow
import polars as pl

from icegraph_logger import logger
from extractors.metadata_log_entries_extractor import MetadataLogEntriesExtractor
from extractors.utils import find_newest_file
from metrics import operation_duration_seconds


def timed(fn):
    signature = inspect.signature(fn)

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        start = time.time()

        bound = signature.bind_partial(*args, **kwargs)
        table_name = bound.arguments.get("table_name")
        if not table_name and (obj := bound.arguments.get("self")):
            table_name = getattr(
                obj,
                "_table_name",
                None,
            ) or getattr(obj, "table_name", None)

        result = fn(*args, **kwargs)

        duration = time.time() - start
        operation_duration_seconds.labels(operation=fn.__qualname__).observe(duration)

        prefix = f"[{table_name}] " if table_name else ""
        logger.info(f"{prefix}{fn.__qualname__} took {duration:.2f}s")

        return result

    return wrapper


def verify_iceberg_table(table_name: str) -> bool:
    get_backend().verify_iceberg_table(table_name)

    return True


def to_arrow_utc(timestamp):
    return arrow.get(timestamp).replace(tzinfo="UTC")


def epoch_millis_to_arrow_utc(timestamp_ms: int) -> arrow.Arrow:
    return arrow.get(0, tzinfo="UTC").shift(microseconds=timestamp_ms * 1000)


@timed
def collect_graph_metadata_file(table_name: str, end_snapshot_id: int | None) -> str:
    metadata_entries = MetadataLogEntriesExtractor(table_name).extract_entries()

    if end_snapshot_id is not None:
        metadata_entries = metadata_entries.filter(pl.col("snapshot_id") == end_snapshot_id)

    selected_file = find_newest_file(metadata_entries)

    if selected_file is None:
        if end_snapshot_id is None:
            raise ValueError(f"No metadata files found for table {table_name}")
        raise ValueError(f"No metadata file found for table {table_name} at snapshot {end_snapshot_id}")

    return selected_file


def format_byte_count(byte_count: int | float | None) -> str | None:
    return None if byte_count is None else str(byte_count)


def format_snapshot_summary(summary: dict[str, str]) -> dict[str, str]:
    formatted = {}
    for key, value in summary.items():
        if key.endswith("files-size"):
            formatted[f"{key}-bytes"] = str(value)
        else:
            formatted[key] = value

    return formatted
