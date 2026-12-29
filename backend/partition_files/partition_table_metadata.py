import json
from typing import Any, Optional

from base_classes.model import FrozenIceGraphModel, IceGraphModel
from base_classes.table_action import TableAction
from base_classes.utils import collect_graph_metadata_file, timed
from collectors.utils import normalize_legacy_v1_metadata_dict
from partition_files.constants import (
    INLINE_MANIFESTS_ERROR,
    LEGACY_PARTITION_FIELD_ID_START,
    MISSING_CURRENT_SNAPSHOT_ERROR,
    MISSING_SNAPSHOT_ERROR,
)
from partition_files.utils import format_epoch_millis


class PartitionSpecField(FrozenIceGraphModel):
    field_id: int
    name: str
    transform: str
    source_id: Optional[int]


class PartitionSpec(FrozenIceGraphModel):
    spec_id: int
    fields: list[PartitionSpecField]


class PartitionTableMetadata(IceGraphModel):
    format_version: int
    specs_by_id: dict[int, PartitionSpec]
    schemas: list[dict[str, Any]]
    current_schema_id: int
    snapshot: dict[str, Any]
    snapshot_timestamps: dict[Optional[int], Optional[str]]


class PartitionTableMetadataReader(TableAction):
    def __init__(self, table_name: str, snapshot_id: Optional[int]):
        super().__init__(table_name)
        self._snapshot_id = snapshot_id

    @timed
    def read(self) -> PartitionTableMetadata:
        metadata_path = collect_graph_metadata_file(self._table_name, None)
        metadata_row = self._backend.read_partition_table_metadata(metadata_path, self._snapshot_id)

        if metadata_row.snapshot is None:
            if self._snapshot_id is None:
                raise ValueError(MISSING_CURRENT_SNAPSHOT_ERROR.format(table_name=self._table_name))
            raise ValueError(MISSING_SNAPSHOT_ERROR.format(snapshot_id=self._snapshot_id, table_name=self._table_name))

        snapshot = json.loads(metadata_row.snapshot)
        if not snapshot.get("manifest-list"):
            raise ValueError(INLINE_MANIFESTS_ERROR.format(snapshot_id=snapshot["snapshot-id"]))

        metadata = {key: json.loads(value) for key, value in metadata_row.metadata.items() if value is not None}
        normalize_legacy_v1_metadata_dict(metadata)

        return PartitionTableMetadata(
            format_version=metadata.get("format-version", 1),
            specs_by_id=self._parse_specs(metadata.get("partition-specs") or []),
            schemas=metadata.get("schemas") or [],
            current_schema_id=metadata.get("current-schema-id", 0),
            snapshot=snapshot,
            snapshot_timestamps={entry["snapshot_id"]: format_epoch_millis(entry["timestamp_ms"]) for entry in metadata_row.snapshot_timestamps},
        )

    @staticmethod
    def _parse_specs(raw_specs: list[dict[str, Any]]) -> dict[int, PartitionSpec]:
        specs_by_id = {}
        for raw_spec in raw_specs:
            fields = [
                PartitionSpecField(
                    field_id=raw_field.get("field-id", LEGACY_PARTITION_FIELD_ID_START + index),
                    name=raw_field["name"],
                    transform=raw_field["transform"],
                    source_id=raw_field.get("source-id"),
                )
                for index, raw_field in enumerate(raw_spec.get("fields") or [])
            ]
            specs_by_id[raw_spec["spec-id"]] = PartitionSpec(spec_id=raw_spec["spec-id"], fields=fields)

        return specs_by_id
