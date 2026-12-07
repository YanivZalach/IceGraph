from typing import Any

from backends.ports.catalog_port import DescriptionRow, DescriptionSection, TableDescription

SECTION_TITLE_PREFIX = "#"
SKIPPED_DESCRIBE_ROW_NAMES = {"", "# col_name"}
TABLE_PROPERTIES_ROW_NAME = "Table Properties"
PARTITION_SECTION_TITLES = {"Partition Information", "Partitioning"}


def parse_describe_formatted(rows: list[Any], include_properties: bool) -> TableDescription:
    column_rows: list[DescriptionRow] = []
    sections: list[DescriptionSection] = []
    current_rows = column_rows

    for row in rows:
        name = row.col_name or ""
        if name in SKIPPED_DESCRIBE_ROW_NAMES or (not include_properties and name == TABLE_PROPERTIES_ROW_NAME):
            continue

        if name.startswith(SECTION_TITLE_PREFIX):
            current_rows = []
            sections.append({"title": name.removeprefix(SECTION_TITLE_PREFIX).strip(), "rows": current_rows})
        else:
            current_rows.append({"name": name, "value": row.data_type or "", "comment": row.comment or ""})

    partition_rows: list[DescriptionRow] = []
    for section in sections:
        if section["title"] in PARTITION_SECTION_TITLES:
            partition_rows = section["rows"]
            sections.remove(section)
            break

    return TableDescription(column_rows=column_rows, partition_rows=partition_rows, sections=sections)
