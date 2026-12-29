import re
import struct
from datetime import date
from decimal import Decimal
from typing import Any, Optional

from backends.ports.partition_files_port import FieldSummary, ManifestListEntry
from base_classes.model import FrozenIceGraphModel, ModelDataError
from base_classes.table_action import TableAction
from base_classes.utils import timed
from icegraph_logger import logger
from partition_files.constants import UNKNOWN_PARTITION_SPEC_ERROR
from partition_files.partition_filter import PartitionFilter, SpecFilter, SpecPredicate

EPOCH_DATE = date(1970, 1, 1)


class ManifestCandidate(FrozenIceGraphModel):
    manifest_path: str
    spec_filter: SpecFilter
    content: int
    sequence_number: Optional[int]
    added_snapshot_id: Optional[int]
    first_row_id: Optional[int]


class ManifestPruningResult(FrozenIceGraphModel):
    manifests: list[ManifestCandidate]
    errors: list[str]


class ManifestPruner(TableAction):
    def __init__(self, table_name: str, manifest_list_path: str, partition_filter: PartitionFilter):
        super().__init__(table_name)
        self._manifest_list_path = manifest_list_path
        self._partition_filter = partition_filter

    @timed
    def prune(self) -> ManifestPruningResult:
        try:
            rows = self._backend.read_manifest_list(self._manifest_list_path)

        except Exception as e:
            logger.error(f"[{self._table_name}] Failed to read manifest list {self._manifest_list_path}", exc_info=True)

            return ManifestPruningResult(manifests=[], errors=[str(e)])

        manifests = []
        errors = []
        for row in rows:
            spec_filter = self._partition_filter.spec_filters.get(row["partition_spec_id"])
            if spec_filter is None:
                raise ValueError(UNKNOWN_PARTITION_SPEC_ERROR.format(manifest_path=row["manifest_path"], spec_id=row["partition_spec_id"]))

            if self._has_no_live_files(row) or not self._can_contain_match(row, spec_filter):
                continue

            try:
                manifests.append(
                    ManifestCandidate(
                        manifest_path=row["manifest_path"],
                        spec_filter=spec_filter,
                        content=row["content"] or 0,
                        sequence_number=row["sequence_number"],
                        added_snapshot_id=row["added_snapshot_id"],
                        first_row_id=row["first_row_id"],
                    )
                )

            except ModelDataError as error:
                message = f"Skipped manifest {row['manifest_path']}: {error}"
                logger.error(f"[{self._table_name}] {message}")
                errors.append(message)

        return ManifestPruningResult(manifests=manifests, errors=errors)

    @staticmethod
    def _has_no_live_files(row: ManifestListEntry) -> bool:
        added_files_count = row["added_files_count"] if row["added_files_count"] is not None else row["added_data_files_count"]
        existing_files_count = row["existing_files_count"] if row["existing_files_count"] is not None else row["existing_data_files_count"]

        return added_files_count == 0 and existing_files_count == 0

    def _can_contain_match(self, row: ManifestListEntry, spec_filter: SpecFilter) -> bool:
        summaries = row["partitions"]
        if summaries is None:
            return True

        for predicate in spec_filter.predicates:
            if predicate.spec_field_position >= len(summaries):
                continue

            if not self._summary_can_contain(summaries[predicate.spec_field_position], predicate):
                return False

        return True

    def _summary_can_contain(self, summary: Optional[FieldSummary], predicate: SpecPredicate) -> bool:
        if summary is None:
            return True

        if summary["lower_bound"] is None:
            return False

        result_type = predicate.filter_field.result_type
        lower_bound = self._decode_comparable_bound(result_type, summary["lower_bound"])
        upper_bound = self._decode_comparable_bound(result_type, summary["upper_bound"]) if summary["upper_bound"] is not None else None
        value = self._comparable_value(result_type, predicate.filter_field.value)
        if lower_bound is None or value is None:
            return True

        if value < lower_bound:
            return False

        return upper_bound is None or value <= upper_bound

    @staticmethod
    def _comparable_value(result_type: str, value: Any) -> Any:
        if result_type == "date":
            return (value - EPOCH_DATE).days

        return value

    @staticmethod
    def _decode_comparable_bound(result_type: str, encoded_bound: bytes) -> Any:
        if result_type in {"int", "date"} and len(encoded_bound) == 4:
            return struct.unpack("<i", encoded_bound)[0]

        if result_type == "long":
            return struct.unpack("<q", encoded_bound)[0] if len(encoded_bound) == 8 else struct.unpack("<i", encoded_bound)[0]

        if result_type == "string":
            return encoded_bound.decode("utf-8")

        if result_type == "boolean" and len(encoded_bound) == 1:
            return encoded_bound[0] != 0

        decimal_match = re.fullmatch(r"decimal\(\s*\d+\s*,\s*(\d+)\s*\)", result_type)
        if decimal_match:
            unscaled_value = int.from_bytes(encoded_bound, byteorder="big", signed=True)

            return Decimal(f"{unscaled_value}E-{decimal_match.group(1)}")

        return None
