from typing import Dict, List, NamedTuple, Optional

import arrow
import polars as pl
from pydantic import Field

from backends.backend_provider import get_backend
from constants import SNAPSHOT_METADATA_WINDOW_WARNING
from icegraph_logger import logger
from extractors.metadata_log_entries_extractor import MetadataLogEntriesExtractor
from base_classes.model import IceGraphModel, ModelDataError
from base_classes.utils import epoch_millis_to_arrow_utc, timed, to_arrow_utc

PARENT_MANIFEST_LIST_WARNING = "Failed to load parent manifest list for snapshot {parent_id} . Likely already cleaned up, which is expected"


class SearchCutoff(IceGraphModel):
    start_snapshot_cutoff: arrow.Arrow = arrow.Arrow.min
    end_snapshot_cutoff: arrow.Arrow = arrow.Arrow.max
    start_metadata_cutoff: arrow.Arrow = arrow.Arrow.min
    end_metadata_cutoff: arrow.Arrow = arrow.Arrow.max
    ignore_manifests_from: Optional[str] = None
    warnings: Dict[str, List[str]] = Field(default_factory=dict)


class StartCutoffs(NamedTuple):
    snapshot_cutoff: arrow.Arrow
    metadata_cutoff: arrow.Arrow
    ignore_manifests_from: Optional[str]


class EndCutoffs(NamedTuple):
    snapshot_cutoff: arrow.Arrow
    metadata_cutoff: arrow.Arrow


@timed
def find_search_cutoff(
    table_name: str,
    start_snapshot_id: Optional[int],
    end_snapshot_id: Optional[int],
) -> SearchCutoff:
    cutoff = SearchCutoff()
    metadata_log_entries_extractor = MetadataLogEntriesExtractor(table_name)

    if start_snapshot_id:
        start = _get_start_cutoffs(table_name, start_snapshot_id, metadata_log_entries_extractor, cutoff.warnings)
        cutoff.start_snapshot_cutoff = start.snapshot_cutoff
        cutoff.start_metadata_cutoff = start.metadata_cutoff
        cutoff.ignore_manifests_from = start.ignore_manifests_from

    if end_snapshot_id:
        end = _get_end_cutoffs(table_name, end_snapshot_id, metadata_log_entries_extractor, cutoff.warnings)
        cutoff.end_snapshot_cutoff = end.snapshot_cutoff
        cutoff.end_metadata_cutoff = end.metadata_cutoff

    if cutoff.start_snapshot_cutoff > cutoff.end_snapshot_cutoff:
        raise ValueError("Start snapshot is after end snapshot")

    return cutoff


def _get_start_cutoffs(
    table_name: str,
    start_snapshot_id: int,
    metadata_log_entries_extractor: MetadataLogEntriesExtractor,
    warnings: Dict[str, List[str]],
) -> StartCutoffs:
    snapshot = get_backend().find_snapshot(table_name, start_snapshot_id)

    if not snapshot:
        raise ValueError(f"Start snapshot {start_snapshot_id} does not exist in table {table_name}")

    snapshot_cutoff = to_arrow_utc(snapshot.committed_at)

    metadata_timestamp_ms = metadata_log_entries_extractor.extract_entries().filter(pl.col("snapshot_id") == start_snapshot_id)["timestamp_ms"].min()

    if metadata_timestamp_ms is not None:
        metadata_cutoff = epoch_millis_to_arrow_utc(metadata_timestamp_ms)
    else:
        _warn_commit_time_boundary(warnings, "start", start_snapshot_id, metadata_log_entries_extractor.missing_snapshot_reason)
        metadata_cutoff = snapshot_cutoff

    ignore_manifests_from = _get_ignore_manifests_from(table_name, snapshot.parent_id)

    return StartCutoffs(
        snapshot_cutoff=snapshot_cutoff,
        metadata_cutoff=metadata_cutoff,
        ignore_manifests_from=ignore_manifests_from,
    )


def _get_end_cutoffs(
    table_name: str,
    end_snapshot_id: int,
    metadata_log_entries_extractor: MetadataLogEntriesExtractor,
    warnings: Dict[str, List[str]],
) -> EndCutoffs:
    snapshot = get_backend().find_snapshot(table_name, end_snapshot_id)

    if not snapshot:
        raise ValueError(f"End snapshot {end_snapshot_id} does not exist in table {table_name}")

    snapshot_cutoff = to_arrow_utc(snapshot.committed_at)

    metadata_timestamp_ms = metadata_log_entries_extractor.extract_entries().filter(pl.col("snapshot_id") == end_snapshot_id)["timestamp_ms"].max()

    if metadata_timestamp_ms is not None:
        metadata_cutoff = epoch_millis_to_arrow_utc(metadata_timestamp_ms)
    else:
        _warn_commit_time_boundary(warnings, "end", end_snapshot_id, metadata_log_entries_extractor.missing_snapshot_reason)
        metadata_cutoff = snapshot_cutoff

    return EndCutoffs(
        snapshot_cutoff=snapshot_cutoff,
        metadata_cutoff=metadata_cutoff,
    )


def _warn_commit_time_boundary(warnings: Dict[str, List[str]], label: str, snapshot_id: int, reason: str) -> None:
    warnings[f"{label}_snapshot_metadata_window"] = [SNAPSHOT_METADATA_WINDOW_WARNING.format(label=label, snapshot_id=snapshot_id, reason=reason)]


def _get_ignore_manifests_from(table_name: str, parent_id: Optional[int]) -> Optional[str]:
    if parent_id is None:
        return None

    try:
        parent_manifest_list = get_backend().find_manifest_list(table_name, parent_id)

    except ModelDataError:
        raise

    except Exception:
        logger.warning(f"[{table_name}] {PARENT_MANIFEST_LIST_WARNING.format(parent_id=parent_id)}", exc_info=True)

        return None

    if not parent_manifest_list:
        logger.warning(f"[{table_name}] {PARENT_MANIFEST_LIST_WARNING.format(parent_id=parent_id)}")

    return parent_manifest_list or None
