import json
from typing import Optional

import arrow

from backends.duckdb.duckdb_metadata_log import DuckDbMetadataLog
from backends.duckdb.duckdb_utils import UTC_TIMESTAMP_FORMAT, epoch_millis_utc_string, sql_int, sql_string
from backends.ports.snapshots_port import SnapshotLookup, SnapshotMapRow, SnapshotRow, SnapshotsPort


class DuckDbSnapshots(DuckDbMetadataLog, SnapshotsPort):
    def list_snapshots(self, table_name: str, start_cutoff: arrow.Arrow, end_cutoff: arrow.Arrow, max_rows: int) -> list[SnapshotRow]:
        rows = self._query(f"""
            {self._snapshots_cte(table_name)}
            SELECT
                manifest_list,
                snapshot_id,
                {epoch_millis_utc_string("timestamp_ms")} AS committed_at,
                parent_id,
                operation,
                summary
            FROM snapshots
            WHERE make_timestamp(timestamp_ms * 1000) >= TIMESTAMP {sql_string(_utc_cutoff(start_cutoff))}
                AND make_timestamp(timestamp_ms * 1000) <= TIMESTAMP {sql_string(_utc_cutoff(end_cutoff))}
            ORDER BY timestamp_ms DESC
            LIMIT {sql_int(max_rows)}
        """)

        return [
            SnapshotRow(
                manifest_list=row["manifest_list"],
                snapshot_id=row["snapshot_id"],
                committed_at=row["committed_at"],
                parent_id=row["parent_id"],
                operation=row["operation"],
                summary=_summary_map(row["summary"]),
            )
            for row in rows
        ]

    def find_snapshot(self, table_name: str, snapshot_id: int) -> Optional[SnapshotLookup]:
        row = self._query_one(f"""
            {self._snapshots_cte(table_name)}
            SELECT {epoch_millis_utc_string("timestamp_ms")} AS committed_at, parent_id
            FROM snapshots
            WHERE snapshot_id = {sql_int(snapshot_id)}
            LIMIT 1
        """)

        if not row:
            return None

        return SnapshotLookup(committed_at=row["committed_at"], parent_id=row["parent_id"])

    def find_manifest_list(self, table_name: str, snapshot_id: int) -> Optional[str]:
        row = self._query_one(f"""
            {self._snapshots_cte(table_name)}
            SELECT manifest_list
            FROM snapshots
            WHERE snapshot_id = {sql_int(snapshot_id)}
            LIMIT 1
        """)

        if not row:
            return None

        return row["manifest_list"]

    def snapshot_exists(self, table_name: str, snapshot_id: int) -> bool:
        row = self._query_one(f"""
            {self._snapshots_cte(table_name)}
            SELECT count(*) AS matches FROM snapshots WHERE snapshot_id = {sql_int(snapshot_id)}
        """)

        return row is not None and row["matches"] > 0

    def list_snapshot_map(self, table_name: str, before_snapshot_id: Optional[int], max_rows: int) -> list[SnapshotMapRow]:
        before_filter = ""
        if before_snapshot_id is not None:
            before_filter = f"""
            , before AS (SELECT timestamp_ms FROM snapshots WHERE snapshot_id = {sql_int(before_snapshot_id)})
            """

        where = ""
        if before_snapshot_id is not None:
            where = f"""
            WHERE snapshots.timestamp_ms < before.timestamp_ms
                OR (snapshots.timestamp_ms = before.timestamp_ms AND snapshots.snapshot_id < {sql_int(before_snapshot_id)})
            """

        source = "snapshots, before" if before_snapshot_id is not None else "snapshots"
        rows = self._query(f"""
            {self._snapshots_cte(table_name)}
            {before_filter}
            SELECT
                {epoch_millis_utc_string("snapshots.timestamp_ms")} AS snapshot_timestamp,
                snapshots.snapshot_id AS snapshot_id,
                snapshots.operation AS operation
            FROM {source}
            {where}
            ORDER BY snapshots.timestamp_ms DESC, snapshots.snapshot_id DESC
            LIMIT {sql_int(max_rows)}
        """)

        return [
            SnapshotMapRow(snapshot_timestamp=row["snapshot_timestamp"], snapshot_id=row["snapshot_id"], operation=row["operation"]) for row in rows
        ]

    def _snapshots_cte(self, table_name: str) -> str:
        current_file = self._current_metadata_location(table_name)

        return f"""
            WITH snapshots AS (
                SELECT
                    (entry ->> 'snapshot-id')::BIGINT AS snapshot_id,
                    (entry ->> 'parent-snapshot-id')::BIGINT AS parent_id,
                    (entry ->> 'timestamp-ms')::BIGINT AS timestamp_ms,
                    entry ->> 'manifest-list' AS manifest_list,
                    entry -> 'summary' ->> 'operation' AS operation,
                    (entry -> 'summary')::VARCHAR AS summary
                FROM (SELECT content::JSON AS document FROM read_text({sql_string(current_file)})),
                    unnest(coalesce(from_json(document -> 'snapshots', '["JSON"]'), [])) AS snapshot(entry)
            )
        """


def _utc_cutoff(cutoff: arrow.Arrow) -> str:
    return cutoff.to("utc").datetime.strftime(UTC_TIMESTAMP_FORMAT)


def _summary_map(summary_json: Optional[str]) -> Optional[dict[str, str]]:
    if summary_json is None:
        return None

    summary = json.loads(summary_json)

    return {key: value for key, value in summary.items() if key != "operation"}
