from abc import ABC, abstractmethod
from typing import Any, TypedDict

from base_classes.model import FrozenIceGraphModel


class DescriptionRow(TypedDict):
    name: str
    value: str
    comment: str


class DescriptionSection(TypedDict):
    title: str
    rows: list[DescriptionRow]


class TableDescription(FrozenIceGraphModel):
    column_rows: list[DescriptionRow]
    partition_rows: list[DescriptionRow]
    sections: list[DescriptionSection]


class CatalogPort(ABC):
    @abstractmethod
    def list_table_names(self) -> list[str]:
        pass

    @abstractmethod
    def read_table_schema(self, table_name: str) -> dict[str, Any]:
        pass

    @abstractmethod
    def read_table_properties(self, table_name: str) -> dict[str, str]:
        pass

    @abstractmethod
    def describe_table(self, table_name: str, include_properties: bool) -> TableDescription:
        pass
