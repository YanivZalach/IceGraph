from abc import ABC, abstractmethod
from typing import Dict, List

from pydantic import Field

from base_classes.base_file import BaseFile
from base_classes.model import FrozenIceGraphModel
from base_classes.table_action import TableAction


class FilesCollection(FrozenIceGraphModel):
    files: List[BaseFile] = Field(default_factory=list)
    errors: Dict[str, List[str]] = Field(default_factory=dict)
    warnings: Dict[str, List[str]] = Field(default_factory=dict)
    data_files_cutoff_reached: bool = False


class Collector(TableAction, ABC):
    @abstractmethod
    def collect(self) -> FilesCollection:
        pass
