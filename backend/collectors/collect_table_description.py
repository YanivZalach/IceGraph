from typing import Any

from base_classes.table_action import TableAction
from base_classes.utils import timed
from graph_normalizer.utils import to_json_safe
from icegraph_logger import logger

COLUMNS_SECTION_TITLE = "Columns"


class TableDescriptionCollector(TableAction):
    def __init__(self, full_table_name: str):
        super().__init__(full_table_name)
        self._warnings: dict[str, list[str]] = {}

    @timed
    def collect(self) -> dict[str, Any]:
        schema = self._collect_schema()
        properties = self._collect_properties()
        description = self._backend.describe_table(self._table_name, include_properties=properties is None)
        sections = list(description.sections)

        if schema is None:
            sections.insert(0, {"title": COLUMNS_SECTION_TITLE, "rows": description.column_rows})

        return to_json_safe(
            {
                "schema": schema,
                "partitions": description.partition_rows,
                "sections": sections,
                "properties": properties,
                "warnings": self._warnings,
            }
        )

    def _collect_schema(self) -> dict[str, Any] | None:
        try:
            return self._backend.read_table_schema(self._table_name)

        except self._backend.analysis_errors as error:
            logger.warning(f"[{self._table_name}] Could not read the schema: {error}")
            self._warnings["schema"] = [f"Could not read the schema, so the columns are shown as the backend describes them: {error}"]

            return None

    def _collect_properties(self) -> dict[str, str] | None:
        try:
            return self._backend.read_table_properties(self._table_name)

        except self._backend.analysis_errors as error:
            logger.warning(f"[{self._table_name}] Could not read the table properties: {error}")
            self._warnings["properties"] = [f"Could not read the table properties, so they are shown as one raw row: {error}"]

            return None
