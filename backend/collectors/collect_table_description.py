from typing import Any

from base_classes.table_action import TableAction
from base_classes.utils import timed
from icegraph_logger import logger

COLUMNS_SECTION_TITLE = "Columns"


class TableDescriptionCollector(TableAction):
    def __init__(self, full_table_name: str):
        super().__init__(full_table_name)
        self._warnings: dict[str, list[str]] = {}

    @timed
    def collect(self) -> dict[str, Any]:
        spark_schema = self._collect_spark_schema()
        properties = self._collect_properties()
        description = self._backend.describe_table(self._table_name, include_properties=properties is None)
        sections = list(description.sections)

        if spark_schema is None:
            sections.insert(0, {"title": COLUMNS_SECTION_TITLE, "rows": description.column_rows})

        return {
            "spark_schema": spark_schema,
            "spark_partitions": description.partition_rows,
            "sections": sections,
            "properties": properties,
            "warnings": self._warnings,
        }

    def _collect_spark_schema(self) -> dict[str, Any] | None:
        try:
            return self._backend.read_table_schema(self._table_name)

        except self._backend.analysis_errors as error:
            logger.warning(f"[{self._table_name}] Could not read the Spark schema: {error}")
            self._warnings["spark_schema"] = [f"Could not read the Spark schema, so the columns are shown as Spark describes them: {error}"]

            return None

    def _collect_properties(self) -> dict[str, str] | None:
        try:
            return self._backend.read_table_properties(self._table_name)

        except self._backend.analysis_errors as error:
            logger.warning(f"[{self._table_name}] Could not read the table properties: {error}")
            self._warnings["properties"] = [f"Could not read the table properties, so they are shown as one raw row: {error}"]

            return None
