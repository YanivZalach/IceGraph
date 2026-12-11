from typing import Any, Dict, Optional

from backends.backend import IcebergBackend
from backends.backend_provider import get_backend
from base_classes.utils import timed, to_arrow_utc


@timed
def collect_snapshot_map(table_name: str, max_snapshots_to_show: int, before_snapshot_id: Optional[int] = None) -> Dict[str, Any]:
    backend = get_backend()

    if before_snapshot_id is not None:
        _validate_snapshot_exists(backend, table_name, before_snapshot_id)

    rows = backend.list_snapshot_map(table_name, before_snapshot_id, max_snapshots_to_show + 1)
    page_rows = rows[:max_snapshots_to_show]

    next_before_snapshot_id = None
    if len(rows) > max_snapshots_to_show and page_rows:
        next_before_snapshot_id = str(page_rows[-1]["snapshot_id"])

    return {
        "snapshots": {
            to_arrow_utc(row["snapshot_timestamp"]).isoformat(): {"snapshot_id": str(row["snapshot_id"]), "operation": row["operation"]}
            for row in page_rows
        },
        "next_before_snapshot_id": next_before_snapshot_id,
    }


def _validate_snapshot_exists(backend: IcebergBackend, table_name: str, snapshot_id: int) -> None:
    if not backend.snapshot_exists(table_name, snapshot_id):
        raise ValueError(f"Snapshot {snapshot_id} was not found in the table history. It may have expired.")
