from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Optional

from backends.duckdb.duckdb_partition_entries_sql import (
    ENTRY_METRIC_COLUMNS,
    EntryFields,
    build_entries_sql,
    build_fields_sql,
)
from backends.duckdb.sql import sql_string, sql_string_list, to_spark_binary
from backends.ports.partition_files_port import PartitionEntriesRead, PartitionEntryRow, PartitionManifestRead
from icegraph_logger import logger

if TYPE_CHECKING:
    from backends.duckdb.duckdb_partition_files import DuckDbPartitionFiles

BOUND_COLUMNS = {"lower_bounds", "upper_bounds"}


@dataclass(frozen=True)
class SpecGroupRead:
    rows: list[dict[str, Any]]
    manifest_errors: dict[str, list[str]]


def read_partition_entries(
    backend: "DuckDbPartitionFiles", table_name: str, manifests: list[PartitionManifestRead], limit: int
) -> PartitionEntriesRead:
    groups: dict[int, list[tuple[int, PartitionManifestRead]]] = {}
    for position, manifest in enumerate(manifests):
        groups.setdefault(manifest.spec_id, []).append((position, manifest))

    rows: list[dict[str, Any]] = []
    manifest_errors: dict[str, list[str]] = {}
    for group in groups.values():
        group_read = _read_group(backend, table_name, group, limit)
        rows.extend(group_read.rows)
        manifest_errors.update(group_read.manifest_errors)

    rows.sort(key=lambda row: (row["manifest_position"], row["entry_position"]))
    entry_rows = [_entry_row(row) for row in rows[: limit + 1]]

    return PartitionEntriesRead(rows=entry_rows, manifest_errors=manifest_errors)


def _read_group(backend: "DuckDbPartitionFiles", table_name: str, group: list[tuple[int, PartitionManifestRead]], limit: int) -> SpecGroupRead:
    manifest_errors: dict[str, list[str]] = {}
    try:
        return SpecGroupRead(rows=_query_group(backend, group, limit), manifest_errors=manifest_errors)

    except Exception:
        logger.error(f"[{table_name}] Failed to read manifests as one batch, probing each manifest", exc_info=True)

    paths = [manifest.manifest_path for _, manifest in group]
    probe = backend._probe_files(table_name, paths, lambda path: f"SELECT 1 FROM read_avro([{sql_string(path)}]) LIMIT 0")
    for path, error in probe.errors.items():
        manifest_errors[path] = [error]
    readable_group = [(position, manifest) for position, manifest in group if manifest.manifest_path in probe.readable_paths]
    if not readable_group:
        return SpecGroupRead(rows=[], manifest_errors=manifest_errors)

    return SpecGroupRead(rows=_query_group(backend, readable_group, limit), manifest_errors=manifest_errors)


def _query_group(backend: "DuckDbPartitionFiles", group: list[tuple[int, PartitionManifestRead]], limit: int) -> list[dict[str, Any]]:
    paths = sql_string_list(manifest.manifest_path for _, manifest in group)
    field_rows = backend._query(build_fields_sql(paths))
    fields = EntryFields(
        entry={row["name"] for row in field_rows if row["scope"] == "entry"},
        data_file={row["name"] for row in field_rows if row["scope"] == "data_file"},
    )

    return backend._query(build_entries_sql(group, paths, fields, limit))


def _entry_row(row: dict[str, Any]) -> PartitionEntryRow:
    entry = {name: value for name, value in row.items() if name not in {"manifest_position", "entry_position"}}
    for column in ENTRY_METRIC_COLUMNS:
        entry[column] = _metric_entries(entry[column], column in BOUND_COLUMNS)
    entry["partition_json"] = "{}" if entry["partition_json"] is None else entry["partition_json"]

    return entry


def _metric_entries(value: Optional[list[dict[str, Any]]], is_binary: bool) -> Optional[list[dict[str, Any]]]:
    if value is None:
        return None

    items = [{"key": key, "value": item} for key, item in value.items()] if isinstance(value, dict) else value

    return [{"key": item["key"], "value": to_spark_binary(item["value"]) if is_binary else item["value"]} for item in items]
